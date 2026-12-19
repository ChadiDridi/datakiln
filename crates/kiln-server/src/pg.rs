//! PostgreSQL wire protocol endpoint, so BI tools (and `psql`) can query lakehouse tables.
//!
//! Sign-in is a Datakiln user (editor or admin) with their password, or with an API token
//! as the password. The protocol sends it in clear text: keep the default loopback address
//! or put TLS in front. Only reads are allowed: queries, `EXPLAIN`, `SET`/`SHOW`, cursors
//! and transaction statements; anything else is refused before planning.

use crate::AppState;
use crate::auth::{Role, token_hash, verify_password};
use async_trait::async_trait;
use datafusion::common::ParamValues;
use datafusion::logical_expr::LogicalPlan;
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast::Statement;
use datafusion_postgres::hooks::HookClient;
use datafusion_postgres::hooks::cursor::CursorStatementHook;
use datafusion_postgres::hooks::set_show::SetShowHook;
use datafusion_postgres::hooks::transactions::TransactionStatementHook;
use datafusion_postgres::pgwire;
use datafusion_postgres::{DfSessionService, QueryHook, ServerOptions};
use futures::{Sink, SinkExt};
use pgwire::api::auth::{
    DefaultServerParameterProvider, LoginInfo, StartupHandler, finish_authentication, protocol_negotiation,
    save_startup_parameters_to_metadata,
};
use pgwire::api::query::{ExtendedQueryHandler, SimpleQueryHandler};
use pgwire::api::results::Response;
use pgwire::api::{ClientInfo, PgWireConnectionState, PgWireServerHandlers};
use pgwire::error::{ErrorInfo, PgWireError, PgWireResult};
use pgwire::messages::startup::Authentication;
use pgwire::messages::{PgWireBackendMessage, PgWireFrontendMessage};
use rusqlite::OptionalExtension;
use std::fmt::Debug;
use std::net::SocketAddr;
use std::sync::Arc;

/// Refuses every statement that is not a read.
struct ReadOnly;

fn refused(statement: &Statement) -> Option<PgWireError> {
    let allowed = matches!(
        statement,
        Statement::Query(_)
            | Statement::Explain { .. }
            | Statement::ExplainTable { .. }
            | Statement::Set(_)
            | Statement::ShowVariable { .. }
            | Statement::ShowVariables { .. }
            | Statement::ShowTables { .. }
            | Statement::ShowColumns { .. }
            | Statement::StartTransaction { .. }
            | Statement::Commit { .. }
            | Statement::Rollback { .. }
            | Statement::Declare { .. }
            | Statement::Fetch { .. }
            | Statement::Close { .. }
            | Statement::Discard { .. }
            | Statement::Deallocate { .. }
    );
    if let Statement::Explain { analyze: true, statement, .. } = statement {
        return refused(statement);
    }
    (!allowed).then(|| {
        PgWireError::UserError(Box::new(ErrorInfo::new(
            "ERROR".into(),
            "25006".into(),
            "Datakiln's SQL endpoint is read-only: only queries are allowed".into(),
        )))
    })
}

#[async_trait]
impl QueryHook for ReadOnly {
    async fn handle_simple_query(
        &self,
        statement: &Statement,
        _ctx: &SessionContext,
        _client: &mut dyn HookClient,
    ) -> Option<PgWireResult<Response>> {
        refused(statement).map(Err)
    }

    async fn handle_extended_parse_query(
        &self,
        statement: &Statement,
        _ctx: &SessionContext,
        _client: &(dyn ClientInfo + Send + Sync),
    ) -> Option<PgWireResult<LogicalPlan>> {
        refused(statement).map(Err)
    }

    async fn handle_extended_query(
        &self,
        statement: &Statement,
        _plan: &LogicalPlan,
        _params: &ParamValues,
        _ctx: &SessionContext,
        _client: &mut dyn HookClient,
    ) -> Option<PgWireResult<Response>> {
        refused(statement).map(Err)
    }
}

/// Password sign-in against Datakiln users and tokens.
struct Startup {
    state: AppState,
    params: DefaultServerParameterProvider,
}

impl Startup {
    fn verify(&self, user: &str, password: &str) -> bool {
        let found: Option<(i64, String, String)> = self
            .state
            .db
            .with(|c| {
                c.query_row("SELECT id, password_hash, role FROM users WHERE name = ?1", [user], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?))
                })
                .optional()
            })
            .ok()
            .flatten();
        let Some((id, hash, role)) = found else { return false };
        if Role::parse(&role).map(|r| r < Role::Editor).unwrap_or(true) {
            return false;
        }
        if password.starts_with("dk_") {
            let now = crate::db::now();
            return self
                .state
                .db
                .with(|c| {
                    c.query_row(
                        "SELECT 1 FROM tokens WHERE hash = ?1 AND user_id = ?2 AND (expires_at IS NULL OR expires_at > ?3)",
                        (token_hash(password), id, now),
                        |_| Ok(()),
                    )
                    .optional()
                })
                .ok()
                .flatten()
                .is_some();
        }
        verify_password(password, &hash)
    }
}

#[async_trait]
impl StartupHandler for Startup {
    async fn on_startup<C>(&self, client: &mut C, message: PgWireFrontendMessage) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        match message {
            PgWireFrontendMessage::Startup(ref startup) => {
                protocol_negotiation(client, startup).await?;
                save_startup_parameters_to_metadata(client, startup);
                client.set_state(PgWireConnectionState::AuthenticationInProgress);
                client.send(PgWireBackendMessage::Authentication(Authentication::CleartextPassword)).await?;
            }
            PgWireFrontendMessage::PasswordMessageFamily(pwd) => {
                let pwd = pwd.into_password()?;
                let user = LoginInfo::from_client_info(client).user().map(str::to_owned).unwrap_or_default();
                let ok = {
                    let this = Startup { state: self.state.clone(), params: DefaultServerParameterProvider::default() };
                    let (u, p) = (user.clone(), pwd.password.clone());
                    // Argon2 is slow on purpose: keep it off the I/O threads.
                    tokio::task::spawn_blocking(move || this.verify(&u, &p)).await.unwrap_or(false)
                };
                let _ = self.state.db.audit(
                    &user,
                    if ok { "sql.login" } else { "sql.login_failed" },
                    &user,
                    "postgres wire",
                );
                if !ok {
                    return Err(PgWireError::InvalidPassword(user));
                }
                finish_authentication(client, &self.params).await?;
            }
            _ => {}
        }
        Ok(())
    }
}

struct Handlers {
    service: Arc<DfSessionService>,
    startup: Arc<Startup>,
}

impl PgWireServerHandlers for Handlers {
    fn simple_query_handler(&self) -> Arc<impl SimpleQueryHandler> {
        self.service.clone()
    }

    fn extended_query_handler(&self) -> Arc<impl ExtendedQueryHandler> {
        self.service.clone()
    }

    fn startup_handler(&self) -> Arc<impl StartupHandler> {
        self.startup.clone()
    }
}

/// Re-registers lakehouse tables so new tables and new versions become visible.
async fn refresh(state: &AppState, ctx: &SessionContext) {
    let Ok(tables) = state.warehouse.list_tables().await else { return };
    for name in tables {
        let Ok((schema, table)) = kiln_engine::Warehouse::parse_name(&name) else { continue };
        let Ok(t) = state.warehouse.open(&name, None, None).await else { continue };
        let Some(catalog) = ctx.catalog("datafusion") else { return };
        if catalog.schema(&schema).is_none() {
            let _ = catalog.register_schema(&schema, Arc::new(datafusion::catalog::MemorySchemaProvider::new()));
        }
        let Ok(provider) = kiln_engine::lakehouse::table_provider(ctx, &t).await else { continue };
        let r = datafusion::common::TableReference::partial(schema, table);
        let _ = ctx.deregister_table(r.clone());
        let _ = ctx.register_table(r, provider);
    }
}

/// Serves the endpoint until the process stops.
pub async fn serve(state: AppState, addr: SocketAddr) -> std::io::Result<()> {
    let ctx =
        Arc::new(kiln_engine::new_session(&state.engine_options()).map_err(|e| std::io::Error::other(e.to_string()))?);
    refresh(&state, &ctx).await;
    {
        let (state, ctx) = (state.clone(), ctx.clone());
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(10)).await;
                refresh(&state, &ctx).await;
            }
        });
    }
    let hooks: Vec<Arc<dyn QueryHook>> = vec![
        Arc::new(ReadOnly),
        Arc::new(CursorStatementHook),
        Arc::new(SetShowHook),
        Arc::new(TransactionStatementHook),
    ];
    let handlers = Arc::new(Handlers {
        service: Arc::new(DfSessionService::new_with_hooks(ctx, hooks)),
        startup: Arc::new(Startup { state, params: DefaultServerParameterProvider::default() }),
    });
    let opts = ServerOptions::new().with_host(addr.ip().to_string()).with_port(addr.port()).with_max_connections(64);
    eprintln!("postgres wire endpoint listening on {addr}");
    datafusion_postgres::serve_with_handlers(handlers, &opts).await
}
