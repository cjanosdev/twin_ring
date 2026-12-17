use anyhow::{Context, Result, ensure};
use futures::stream::{FuturesUnordered, StreamExt};
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use scylla::{Session, SessionBuilder};
use std::sync::Arc;

const CONCURRENCY: usize = 64;

/// 64 symbols, so each character carries 6 random bits. Cassandra's on-disk
/// compression (LZ4) finds no repeats in such text, so the table's size on
/// disk stays close to its logical size and does not shrink back into memory.
const VALUE_ALPHABET: &[u8; 64] =
    b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

/// The value stored for key `index`. With `value_bytes == 0` this is the
/// historical `val{index}`, so existing datasets stay reproducible. Otherwise
/// it is `value_bytes` random-looking characters derived from the index alone:
/// the same command always writes the same dataset.
fn value_for(index: u64, value_bytes: usize) -> String {
    if value_bytes == 0 {
        return format!("val{index}");
    }
    let mut rng = ChaCha8Rng::seed_from_u64(index);
    (0..value_bytes)
        .map(|_| VALUE_ALPHABET[rng.random_range(0..VALUE_ALPHABET.len())] as char)
        .collect()
}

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
    let value_bytes: usize = match std::env::var("PRELOAD_VALUE_BYTES") {
        Ok(value) => value
            .parse()
            .with_context(|| "PRELOAD_VALUE_BYTES must be a whole number of bytes")?,
        Err(std::env::VarError::NotPresent) => 0,
        Err(error) => return Err(error).context("cannot read PRELOAD_VALUE_BYTES"),
    };
    println!(
        "Preloading {total} keys, values: {}",
        if value_bytes == 0 {
            "val<N> (historical)".to_string()
        } else {
            format!("{value_bytes} random-looking bytes each")
        }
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

    let started = std::time::Instant::now();
    for i in 0..total {
        let session = Arc::clone(&session);
        let prepared = Arc::clone(&prepared);
        in_flight.push(async move {
            let key = format!("key{}", i);
            let val = value_for(i as u64, value_bytes);
            session.execute(&prepared, (key, val)).await
        });
        if i > 0 && i % 500_000 == 0 {
            println!(
                "  {i} keys written ({:.0}/s)",
                i as f64 / started.elapsed().as_secs_f64()
            );
        }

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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn values_are_reproducible_sized_and_distinct() {
        assert_eq!(value_for(7, 0), "val7");
        let a = value_for(42, 1024);
        assert_eq!(a.len(), 1024);
        assert_eq!(a, value_for(42, 1024));
        assert_ne!(a, value_for(43, 1024));
        assert!(a.bytes().all(|b| VALUE_ALPHABET.contains(&b)));
    }
}
