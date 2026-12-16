use anyhow::{Context, Result, ensure};
use futures::stream::{FuturesUnordered, StreamExt};
use scylla::{Session, SessionBuilder};
use std::sync::Arc;

const CONCURRENCY: usize = 64;

#[tokio::main]
async fn main() -> Result<()> {
    let total: usize = std::env::var("PRELOAD_KEYS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(100_000);
    let concurrency: usize = match std::env::var("PRELOAD_CONCURRENCY") {
        Ok(value) => value
            .parse()
            .with_context(|| "PRELOAD_CONCURRENCY must be a positive whole number")?,
        Err(std::env::VarError::NotPresent) => CONCURRENCY,
        Err(error) => return Err(error).context("cannot read PRELOAD_CONCURRENCY"),
    };
    ensure!(
        concurrency > 0,
        "PRELOAD_CONCURRENCY must be a positive whole number"
    );

    // Same lookup as the cache node: Docker sets CASSANDRA_HOST=cassandra,
    // and running from the host falls back to the published localhost port.
    let cassandra_host =
        std::env::var("CASSANDRA_HOST").unwrap_or_else(|_| "localhost".to_string());
    let cassandra_port = std::env::var("CASSANDRA_PORT").unwrap_or_else(|_| "9042".to_string());
    let known_node = format!("{cassandra_host}:{cassandra_port}");
    println!("Connecting to Cassandra at {known_node}…");

    let session: Arc<Session> = Arc::new(
        SessionBuilder::new()
            .known_node(&known_node)
            .build()
            .await?,
    );

    session
        .query(
            "CREATE KEYSPACE IF NOT EXISTS kvstore WITH replication = \
             {'class': 'SimpleStrategy', 'replication_factor': 1}",
            &[],
        )
        .await?;

    session
        .query(
            "CREATE TABLE IF NOT EXISTS kvstore.kv (key text PRIMARY KEY, value text)",
            &[],
        )
        .await?;

    let prepared = Arc::new(
        session
            .prepare("INSERT INTO kvstore.kv (key, value) VALUES (?, ?)")
            .await?,
    );

    let mut in_flight = FuturesUnordered::new();

    for i in 0..total {
        let session = Arc::clone(&session);
        let prepared = Arc::clone(&prepared);
        in_flight.push(async move {
            let key = format!("key{}", i);
            let val = format!("val{}", i);
            session.execute(&prepared, (key, val)).await
        });

        // Drain one completed future whenever we hit the concurrency cap
        if in_flight.len() >= concurrency {
            in_flight.next().await.unwrap()?;
        }
    }

    // Drain remaining
    while let Some(result) = in_flight.next().await {
        result?;
    }

    println!("✅ Preloaded {} keys into Cassandra", total);
    Ok(())
}
