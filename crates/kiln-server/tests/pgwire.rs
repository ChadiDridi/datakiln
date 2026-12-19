//! The PostgreSQL wire endpoint, with a real client.

use kiln_server::{AppState, ServerConfig, serve_postgres};
use std::time::Duration;
use tokio_postgres::{NoTls, SimpleQueryMessage};

const ADMIN_PASSWORD: &str = "admin-password-for-tests";

async fn connect(port: u16, user: &str, password: &str) -> Result<tokio_postgres::Client, tokio_postgres::Error> {
    let (c, conn) = tokio_postgres::connect(
        &format!("host=127.0.0.1 port={port} user={user} password={password} dbname=dk"),
        NoTls,
    )
    .await?;
    tokio::spawn(conn);
    Ok(c)
}

async fn first_value(c: &tokio_postgres::Client, sql: &str) -> Result<String, tokio_postgres::Error> {
    let msgs = c.simple_query(sql).await?;
    Ok(msgs
        .iter()
        .find_map(|m| match m {
            SimpleQueryMessage::Row(r) => r.get(0).map(str::to_string),
            _ => None,
        })
        .unwrap_or_default())
}

#[tokio::test(flavor = "multi_thread")]
async fn read_only_sql_for_signed_in_editors() {
    unsafe { std::env::set_var("DATAKILN_ADMIN_PASSWORD", ADMIN_PASSWORD) };
    let tmp = tempfile::tempdir().unwrap();
    let state = AppState::open(ServerConfig::new(tmp.path().to_path_buf())).unwrap();

    // A lakehouse table to query.
    std::fs::write(tmp.path().join("files/in.csv"), "id,amount\n1,10.50\n2,20.00\n").unwrap();
    let spec = "apiVersion: datakiln.io/v1\nkind: Pipeline\nmetadata: { name: load }\nsteps:\n  - { id: raw, type: source.csv, config: { path: in.csv } }\n  - { id: t, type: sink.lakehouse, input: raw, config: { table: sales.orders } }\n";
    let opts = kiln_engine::CompileOptions {
        base_dir: tmp.path().join("files"),
        warehouse: Some(kiln_engine::Warehouse::new(&tmp.path().join("warehouse").to_string_lossy()).unwrap()),
        scratch_dir: Some(tmp.path().join("scratch")),
        ..Default::default()
    };
    let ctx = kiln_engine::new_session(&Default::default()).unwrap();
    kiln_engine::compile(kiln_spec::PipelineSpec::from_yaml(spec).unwrap(), ctx, &opts)
        .await
        .unwrap()
        .run()
        .await
        .unwrap();

    let port = 20000 + (std::process::id() % 20000) as u16;
    tokio::spawn(serve_postgres(state.clone(), ([127, 0, 0, 1], port).into()));
    tokio::time::sleep(Duration::from_millis(500)).await;

    assert!(connect(port, "admin", "wrong").await.is_err(), "wrong password");
    assert!(connect(port, "nobody", ADMIN_PASSWORD).await.is_err(), "unknown user");

    let c = connect(port, "admin", ADMIN_PASSWORD).await.unwrap();
    assert_eq!(first_value(&c, "SELECT count(*) FROM sales.orders").await.unwrap(), "2");
    assert_eq!(first_value(&c, "SELECT sum(amount) FROM sales.orders").await.unwrap(), "30.5");
    for sql in [
        "CREATE TABLE x (a INT)",
        "INSERT INTO sales.orders VALUES (3, 1.0)",
        "DROP TABLE sales.orders",
        "COPY (SELECT 1) TO '/tmp/dk-pg-should-not-exist.csv'",
        "CREATE EXTERNAL TABLE e STORED AS CSV LOCATION '/etc/passwd'",
    ] {
        let err = c.simple_query(sql).await;
        assert!(err.is_err(), "{sql} must be refused");
        let _ = c.simple_query("ROLLBACK").await;
    }
    assert!(!std::path::Path::new("/tmp/dk-pg-should-not-exist.csv").exists());
    // Extended protocol (prepared statements, as BI tools use).
    let rows =
        c.query("SELECT id FROM sales.orders WHERE amount > $1::double precision ORDER BY id", &[&15.0f64]).await;
    assert!(rows.is_ok(), "{rows:?}");
    assert!(c.prepare("DELETE FROM sales.orders").await.is_err());
}
