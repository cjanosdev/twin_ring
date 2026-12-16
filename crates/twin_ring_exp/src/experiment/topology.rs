//! Where the cluster lives and how keys route to it.
//!
//! The shared dual-ring placement function chooses an L1 primary and a distinct
//! L2 backup for every key. The generator draws from the whole keyspace; the key
//! determines both locations.

use std::sync::LazyLock;

/// Base URLs of the three cache nodes, indexed by shared zero-based server index.
/// `TR_NODES` (comma-separated) overrides them, e.g. when the runner itself is
/// a container on the Docker network: `http://cache_node_1:8001,...`.
pub static NODES: LazyLock<Vec<String>> = LazyLock::new(|| {
    urls(
        "TR_NODES",
        &[
            "http://localhost:8001",
            "http://localhost:8002",
            "http://localhost:8003",
        ],
    )
});

/// Isolated metrics listeners for the same nodes. The data-plane service and
/// this listener use separate HTTP workers so saturation stays observable.
/// `TR_METRICS_NODES` overrides them.
pub static METRICS_NODES: LazyLock<Vec<String>> = LazyLock::new(|| {
    urls(
        "TR_METRICS_NODES",
        &[
            "http://localhost:9001",
            "http://localhost:9002",
            "http://localhost:9003",
        ],
    )
});

/// A comma-separated URL list from `variable`, or `defaults` when it is unset.
fn urls(variable: &str, defaults: &[&str]) -> Vec<String> {
    parse_urls(std::env::var(variable).ok(), defaults)
}

fn parse_urls(value: Option<String>, defaults: &[&str]) -> Vec<String> {
    match value {
        Some(list) => list
            .split(',')
            .map(str::trim)
            .filter(|url| !url.is_empty())
            .map(|url| url.trim_end_matches('/').to_string())
            .collect(),
        None => defaults.iter().map(|url| url.to_string()).collect(),
    }
}

/// The Docker control API calls this container `1`, which is the server at
/// zero-based position 0 in `NODES`. Keeping both names together prevents the
/// experiment from silently killing a different server than it reconfigures.
pub const FAULTED_SERVER_INDEX: usize = 0;
pub const FAULTED_CONTAINER_ID: &str = "1";

/// Control API for killing/restarting node containers and reading Cassandra
/// memory. `TR_CONTROL_API` overrides it (`http://control:9000` in Docker).
pub static CONTROL_API: LazyLock<String> = LazyLock::new(|| {
    std::env::var("TR_CONTROL_API")
        .map(|url| url.trim_end_matches('/').to_string())
        .unwrap_or_else(|_| "http://localhost:9000".to_string())
});

#[cfg(test)]
mod topology_tests {
    use super::parse_urls;

    #[test]
    fn unset_addresses_keep_the_local_defaults() {
        assert_eq!(
            parse_urls(None, &["http://localhost:8001"]),
            ["http://localhost:8001"]
        );
    }

    #[test]
    fn an_address_list_is_trimmed_and_ignores_trailing_slashes() {
        assert_eq!(
            parse_urls(
                Some(" http://cache_node_1:8001/, http://cache_node_2:8002 ,".into()),
                &["unused"],
            ),
            ["http://cache_node_1:8001", "http://cache_node_2:8002"]
        );
    }
}
