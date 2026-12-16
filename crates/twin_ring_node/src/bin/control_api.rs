//! Control API used by experiments for fault injection and Cassandra telemetry.
//!
//! Two backends, chosen at startup with `CONTROL_BACKEND`:
//!
//! - `docker` (default, local workflow): kills and starts the cache-node
//!   containers and reads the Cassandra container's stats through the Docker
//!   socket. Listens on 0.0.0.0:9000 inside the `control` container.
//! - `vm`: drives the `twinring-cache` systemd service on each cache VM over
//!   SSH (`systemctl kill --signal=SIGKILL` / `systemctl start`), and reads the
//!   Cassandra service's CPU and memory from systemd on the Cassandra VM.
//!   Listens on 127.0.0.1:9000 by default so only the runner's machine can
//!   stop cache nodes. Configured by scripts/vm/control_api.sh.
//!
//! The HTTP API is identical in both modes, so experiments only need
//! `TR_CONTROL_API` to point at whichever is running.

use actix_web::{App, HttpResponse, HttpServer, Responder, web};
use bollard::Docker;
use bollard::container::{KillContainerOptions, StartContainerOptions, StatsOptions};
use futures_util::StreamExt;
use std::time::Duration;

#[derive(Clone)]
enum Backend {
    Docker,
    Vm(VmConfig),
}

/// Everything VM mode needs, from `TWINRING_*` environment variables.
#[derive(Clone)]
struct VmConfig {
    ssh_user: String,
    ssh_key: String,
    /// Cache VM addresses; node N (one-based) is `cache_hosts[N - 1]`.
    cache_hosts: Vec<String>,
    cache_service: String,
    cassandra_host: String,
    cassandra_service: String,
}

impl VmConfig {
    fn from_env() -> Result<Self, String> {
        let required = |name: &str| {
            std::env::var(name)
                .ok()
                .filter(|value| !value.trim().is_empty())
                .ok_or_else(|| format!("CONTROL_BACKEND=vm requires {name}"))
        };
        let optional =
            |name: &str, default: &str| std::env::var(name).unwrap_or_else(|_| default.to_string());
        let cache_hosts: Vec<String> = required("TWINRING_CACHE_HOSTS")?
            .split(',')
            .map(str::trim)
            .filter(|host| !host.is_empty())
            .map(str::to_string)
            .collect();
        Ok(Self {
            ssh_user: required("TWINRING_SSH_USER")?,
            ssh_key: required("TWINRING_SSH_KEY")?,
            cache_hosts,
            cache_service: optional("TWINRING_CACHE_SERVICE", "twinring-cache"),
            cassandra_host: required("TWINRING_CASSANDRA_HOST")?,
            cassandra_service: optional("TWINRING_CASSANDRA_SERVICE", "cassandra"),
        })
    }

    /// The cache VM for a one-based node ID from the URL ("1", "2", ...).
    fn cache_host(&self, node: &str) -> Option<&str> {
        let index: usize = node.parse().ok()?;
        self.cache_hosts
            .get(index.checked_sub(1)?)
            .map(String::as_str)
    }

    /// Run one command on a VM over SSH with the experiment key. Never prompts
    /// for a password (BatchMode) and gives up after 10 s.
    async fn ssh(&self, host: &str, command: &str) -> Result<String, String> {
        let output = tokio::time::timeout(
            Duration::from_secs(10),
            tokio::process::Command::new("ssh")
                .args(["-o", "BatchMode=yes", "-o", "ConnectTimeout=5", "-i"])
                .arg(&self.ssh_key)
                .arg(format!("{}@{host}", self.ssh_user))
                .arg(command)
                .output(),
        )
        .await
        .map_err(|_| format!("ssh to {host} timed out"))?
        .map_err(|error| format!("ssh to {host} failed to start: {error}"))?;
        if output.status.success() {
            Ok(String::from_utf8_lossy(&output.stdout).into_owned())
        } else {
            Err(format!(
                "ssh to {host} `{command}` exited with {}: {}",
                output.status,
                String::from_utf8_lossy(&output.stderr).trim()
            ))
        }
    }

    /// Cassandra service CPU (percent of one core, sampled over 0.5 s) and
    /// memory (bytes, and percent of the VM's RAM), as systemd accounts them.
    async fn cassandra_stats(&self) -> Result<serde_json::Value, String> {
        let service = &self.cassandra_service;
        let command = format!(
            "a=$(systemctl show -p CPUUsageNSec --value {service}); sleep 0.5; \
             b=$(systemctl show -p CPUUsageNSec --value {service}); \
             m=$(systemctl show -p MemoryCurrent --value {service}); \
             t=$(awk '/MemTotal/ {{printf \"%d\", $2 * 1024}}' /proc/meminfo); \
             echo \"$a $b $m $t\""
        );
        let reply = self.ssh(&self.cassandra_host, &command).await?;
        let numbers: Vec<f64> = reply
            .split_whitespace()
            .map(|value| value.parse::<f64>())
            .collect::<Result<_, _>>()
            .map_err(|_| format!("unexpected systemd reply: {reply:?}"))?;
        let [cpu_before, cpu_after, used, total] = numbers[..] else {
            return Err(format!("unexpected systemd reply: {reply:?}"));
        };
        Ok(serde_json::json!({
            "mem_pct": used / total * 100.0,
            "used_bytes": used as u64,
            "limit_bytes": total as u64,
            "cpu_pct": (cpu_after - cpu_before) / 0.5e9 * 100.0,
        }))
    }
}

async fn kill_node(path: web::Path<String>, backend: web::Data<Backend>) -> impl Responder {
    let node = path.into_inner();
    match backend.get_ref() {
        Backend::Docker => {
            let Some(name) = cache_container_name(&node) else {
                return HttpResponse::BadRequest().body("node must be 1, 2, or 3");
            };
            println!("🧨 Stopping {}", name);
            let docker = match Docker::connect_with_unix_defaults() {
                Ok(docker) => docker,
                Err(error) => return HttpResponse::InternalServerError().body(error.to_string()),
            };
            match docker
                .kill_container(&name, None::<KillContainerOptions<String>>)
                .await
            {
                Ok(_) => HttpResponse::Ok().body(format!("✅ Killed {}", name)),
                Err(e) => HttpResponse::InternalServerError().body(format!("❌ {e}")),
            }
        }
        Backend::Vm(vm) => {
            let Some(host) = vm.cache_host(&node) else {
                return HttpResponse::BadRequest().body("unknown cache node");
            };
            println!("🧨 Killing {} on {host} (SIGKILL)", vm.cache_service);
            let command = format!("sudo systemctl kill --signal=SIGKILL {}", vm.cache_service);
            match vm.ssh(host, &command).await {
                Ok(_) => HttpResponse::Ok().body(format!("✅ Killed node {node} on {host}")),
                Err(error) => HttpResponse::InternalServerError().body(format!("❌ {error}")),
            }
        }
    }
}

async fn start_node(path: web::Path<String>, backend: web::Data<Backend>) -> impl Responder {
    let node = path.into_inner();
    match backend.get_ref() {
        Backend::Docker => {
            let Some(name) = cache_container_name(&node) else {
                return HttpResponse::BadRequest().body("node must be 1, 2, or 3");
            };
            println!("🚀 Starting {}", name);
            let docker = match Docker::connect_with_unix_defaults() {
                Ok(docker) => docker,
                Err(error) => return HttpResponse::InternalServerError().body(error.to_string()),
            };
            match docker
                .start_container::<String>(&name, None::<StartContainerOptions<String>>)
                .await
            {
                Ok(_) => HttpResponse::Ok().body(format!("✅ Started {}", name)),
                Err(e) => HttpResponse::InternalServerError().body(format!("❌ {e}")),
            }
        }
        Backend::Vm(vm) => {
            let Some(host) = vm.cache_host(&node) else {
                return HttpResponse::BadRequest().body("unknown cache node");
            };
            println!("🚀 Starting {} on {host}", vm.cache_service);
            let command = format!("sudo systemctl start {}", vm.cache_service);
            match vm.ssh(host, &command).await {
                Ok(_) => HttpResponse::Ok().body(format!("✅ Started node {node} on {host}")),
                Err(error) => HttpResponse::InternalServerError().body(format!("❌ {error}")),
            }
        }
    }
}

/// These names are fixed in docker-compose-baseline.yml. A closed mapping keeps
/// the control API from accepting arbitrary Docker container names from HTTP.
fn cache_container_name(node: &str) -> Option<&'static str> {
    match node {
        "1" => Some("twin_ring_cache_node_1"),
        "2" => Some("twin_ring_cache_node_2"),
        "3" => Some("twin_ring_cache_node_3"),
        _ => None,
    }
}

/// Docker mode: the Cassandra container's CPU and memory from Docker stats.
async fn docker_cassandra_stats() -> Result<serde_json::Value, String> {
    let docker = Docker::connect_with_unix_defaults().map_err(|error| error.to_string())?;
    let mut stream = docker.stats(
        "cassandra",
        Some(StatsOptions {
            stream: false,
            one_shot: true,
        }),
    );
    let Some(Ok(stats)) = stream.next().await else {
        return Err("cassandra stats unavailable".into());
    };
    let used = stats.memory_stats.usage.unwrap_or(0);
    let limit = stats.memory_stats.limit.unwrap_or(1);
    let cpu_delta = stats
        .cpu_stats
        .cpu_usage
        .total_usage
        .saturating_sub(stats.precpu_stats.cpu_usage.total_usage);
    let system_delta = stats
        .cpu_stats
        .system_cpu_usage
        .unwrap_or(0)
        .saturating_sub(stats.precpu_stats.system_cpu_usage.unwrap_or(0));
    let cpus = stats.cpu_stats.online_cpus.unwrap_or(1);
    let cpu_pct =
        (system_delta > 0).then(|| cpu_delta as f64 / system_delta as f64 * cpus as f64 * 100.0);
    Ok(serde_json::json!({
        "mem_pct":     used as f64 / limit as f64 * 100.0,
        "used_bytes":  used,
        "limit_bytes": limit,
        "cpu_pct": cpu_pct,
    }))
}

async fn cassandra_stats(backend: &Backend) -> Result<serde_json::Value, String> {
    match backend {
        Backend::Docker => docker_cassandra_stats().await,
        Backend::Vm(vm) => vm.cassandra_stats().await,
    }
}

/// Returns Cassandra resource pressure as JSON. CPU and memory are independent
/// evidence alongside application-visible DB timeouts.
async fn cassandra_metrics(backend: web::Data<Backend>) -> impl Responder {
    match cassandra_stats(backend.get_ref()).await {
        Ok(stats) => HttpResponse::Ok().json(stats),
        Err(error) => HttpResponse::InternalServerError().body(error),
    }
}

/// Backwards-compatible small memory-only endpoint used by older tooling.
async fn cassandra_mem(backend: web::Data<Backend>) -> impl Responder {
    match cassandra_stats(backend.get_ref()).await {
        Ok(stats) => HttpResponse::Ok().json(serde_json::json!({
            "mem_pct": stats["mem_pct"],
            "used_bytes": stats["used_bytes"],
            "limit_bytes": stats["limit_bytes"],
        })),
        Err(error) => HttpResponse::InternalServerError().body(error),
    }
}

#[actix_web::main]
async fn main() -> std::io::Result<()> {
    let invalid = |message: String| std::io::Error::new(std::io::ErrorKind::InvalidInput, message);
    let (backend, default_bind) = match std::env::var("CONTROL_BACKEND").as_deref() {
        Err(_) | Ok("docker") => (Backend::Docker, "0.0.0.0:9000"),
        Ok("vm") => (
            Backend::Vm(VmConfig::from_env().map_err(invalid)?),
            "127.0.0.1:9000",
        ),
        Ok(other) => {
            return Err(invalid(format!(
                "CONTROL_BACKEND must be docker or vm, not {other:?}"
            )));
        }
    };
    let bind = std::env::var("CONTROL_BIND").unwrap_or_else(|_| default_bind.to_string());
    match &backend {
        Backend::Docker => println!("🎮 Control API (docker backend) on {bind}"),
        Backend::Vm(vm) => println!(
            "🎮 Control API (vm backend) on {bind}: cache nodes {:?} via {}@ (service {}), cassandra {} (service {})",
            vm.cache_hosts, vm.ssh_user, vm.cache_service, vm.cassandra_host, vm.cassandra_service
        ),
    }

    let backend = web::Data::new(backend);
    HttpServer::new(move || {
        App::new()
            .app_data(backend.clone())
            .route("/kill/{node}", web::post().to(kill_node))
            .route("/start/{node}", web::post().to(start_node))
            .route("/cassandra-metrics", web::get().to(cassandra_metrics))
            .route("/cassandra-mem", web::get().to(cassandra_mem))
    })
    .bind(bind)?
    .run()
    .await
}
