//! Users, roles and bearer tokens.
//!
//! Every API call carries `Authorization: Bearer <token>`. Tokens are random 256-bit values;
//! only their SHA-256 is stored. Passwords are hashed with Argon2id. No cookies are used, so
//! cross-site requests cannot act as a signed-in user.

use crate::AppState;
use crate::db::now;
use crate::error::{ApiError, ApiResult};
use aes_gcm::aead::OsRng;
use aes_gcm::aead::rand_core::RngCore;
use argon2::Argon2;
use argon2::password_hash::{PasswordHash, PasswordHasher, PasswordVerifier, SaltString};
use axum::extract::FromRequestParts;
use axum::http::request::Parts;
use base64::Engine;
use rusqlite::OptionalExtension;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Role {
    /// Reads pipelines, runs and the catalog.
    Viewer,
    /// Also edits, validates, previews and runs pipelines, manages schedules, queries SQL.
    Editor,
    /// Also manages users, connections, secrets, and reads the audit log.
    Admin,
}

impl Role {
    pub fn as_str(self) -> &'static str {
        match self {
            Role::Viewer => "viewer",
            Role::Editor => "editor",
            Role::Admin => "admin",
        }
    }

    pub fn parse(s: &str) -> ApiResult<Self> {
        match s {
            "viewer" => Ok(Role::Viewer),
            "editor" => Ok(Role::Editor),
            "admin" => Ok(Role::Admin),
            _ => Err(ApiError::bad_request(format!("unknown role `{s}`: use viewer, editor or admin"))),
        }
    }
}

/// The caller, authenticated by token.
#[derive(Debug, Clone, Serialize)]
pub struct User {
    pub id: i64,
    pub name: String,
    pub role: Role,
    #[serde(skip)]
    pub token_id: i64,
}

impl User {
    pub fn require(&self, role: Role) -> ApiResult<()> {
        if self.role >= role { Ok(()) } else { Err(ApiError::forbidden()) }
    }
}

pub fn hash_password(password: &str) -> ApiResult<String> {
    if password.len() < 8 {
        return Err(ApiError::bad_request("password must have at least 8 characters"));
    }
    let salt = SaltString::generate(&mut OsRng);
    Argon2::default().hash_password(password.as_bytes(), &salt).map(|h| h.to_string()).map_err(ApiError::internal)
}

pub fn verify_password(password: &str, hash: &str) -> bool {
    PasswordHash::new(hash).map(|h| Argon2::default().verify_password(password.as_bytes(), &h).is_ok()).unwrap_or(false)
}

pub fn random_string(bytes: usize) -> String {
    let mut b = vec![0u8; bytes];
    OsRng.fill_bytes(&mut b);
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(b)
}

pub fn token_hash(token: &str) -> String {
    Sha256::digest(token.as_bytes()).iter().map(|b| format!("{b:02x}")).collect()
}

/// Creates a token for a user; the plain value is returned once and never stored.
pub fn issue_token(state: &AppState, user_id: i64, name: &str, ttl: Option<chrono::Duration>) -> ApiResult<String> {
    let token = format!("dk_{}", random_string(32));
    let expires = ttl.map(|d| crate::db::ts(chrono::Utc::now() + d));
    state.db.with(|c| {
        c.execute(
            "INSERT INTO tokens (user_id, name, hash, created_at, expires_at) VALUES (?1, ?2, ?3, ?4, ?5)",
            (user_id, name, token_hash(&token), now(), expires),
        )
    })?;
    Ok(token)
}

impl FromRequestParts<AppState> for User {
    type Rejection = ApiError;

    async fn from_request_parts(parts: &mut Parts, state: &AppState) -> Result<Self, Self::Rejection> {
        let header = parts.headers.get(axum::http::header::AUTHORIZATION).and_then(|v| v.to_str().ok());
        let token = header.and_then(|h| h.strip_prefix("Bearer ")).ok_or_else(ApiError::unauthorized)?;
        let hash = token_hash(token.trim());
        let now = now();
        let found = state.db.with(|c| {
            let row = c
                .query_row(
                    "SELECT u.id, u.name, u.role, t.id FROM tokens t JOIN users u ON u.id = t.user_id \
                     WHERE t.hash = ?1 AND (t.expires_at IS NULL OR t.expires_at > ?2)",
                    (&hash, &now),
                    |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?, r.get::<_, i64>(3)?)),
                )
                .optional()?;
            if let Some((_, _, _, tid)) = &row {
                c.execute("UPDATE tokens SET last_used_at = ?1 WHERE id = ?2", (&now, tid))?;
            }
            Ok(row)
        })?;
        let (id, name, role, token_id) = found.ok_or_else(ApiError::unauthorized)?;
        Ok(User { id, name, role: Role::parse(&role)?, token_id })
    }
}

/// Creates the first admin when there are no users. The password comes from
/// `DATAKILN_ADMIN_PASSWORD`, or is generated and printed once.
pub fn bootstrap_admin(state: &AppState) -> ApiResult<()> {
    let count: i64 = state.db.with(|c| c.query_row("SELECT count(*) FROM users", [], |r| r.get(0)))?;
    if count > 0 {
        return Ok(());
    }
    let (password, generated) = match std::env::var("DATAKILN_ADMIN_PASSWORD") {
        Ok(p) if !p.is_empty() => (p, false),
        _ => (random_string(15), true),
    };
    let hash = hash_password(&password)?;
    // Server and workers may start together on a new data directory: one of them creates it.
    let created = state.db.with(|c| {
        c.execute(
            "INSERT INTO users (name, password_hash, role, created_at) \
             SELECT 'admin', ?1, 'admin', ?2 WHERE NOT EXISTS (SELECT 1 FROM users)",
            (hash, now()),
        )
    })?;
    if created == 0 {
        return Ok(());
    }
    state.db.audit("system", "user.create", "admin", "first start")?;
    if generated {
        eprintln!("created user `admin` with password: {password}");
        eprintln!("(shown once; set DATAKILN_ADMIN_PASSWORD to choose it)");
    }
    Ok(())
}
