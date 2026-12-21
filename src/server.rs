use actix_cors::Cors;
use actix_governor::{Governor, GovernorConfigBuilder};
use actix_web::dev::{ServiceRequest, ServiceResponse};
use actix_web::http::header;
use actix_web::middleware::{from_fn, DefaultHeaders, Next};
use actix_web::{web, App, Error, HttpMessage, HttpServer};
use parking_lot::RwLock;
use rust_kv_store::pitr::Pitr;
use rust_kv_store::pubsub::PubSub;
use rust_kv_store::replication::{ReplicationMaster, ReplicationReplica, ReplicationRole};
use rust_kv_store::wal::{Wal, WalOperation};
use rust_kv_store::{
    api::{self, ApiRuntimeConfig},
    config::StoreConfig,
    kv_store::KvStore,
};
use rustls::server::WebPkiClientVerifier;
use rustls::{RootCertStore, ServerConfig};
use std::env;
use std::fs::File;
use std::io::{BufReader, ErrorKind};
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicU8;
use std::sync::Arc;
use std::time::Duration;
use tracing::{error, info};
use tracing_subscriber::EnvFilter;

async fn request_id_middleware(
    mut req: ServiceRequest,
    next: Next<impl actix_web::body::MessageBody>,
) -> Result<ServiceResponse<impl actix_web::body::MessageBody>, Error> {
    let request_id = req
        .headers()
        .get("x-request-id")
        .and_then(|value| value.to_str().ok())
        .filter(|value| {
            !value.trim().is_empty()
                && value.len() <= 128
                && value
                    .chars()
                    .all(|character| character.is_ascii_alphanumeric() || "-_.".contains(character))
        })
        .map(str::trim)
        .map(str::to_string)
        .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());

    req.extensions_mut().insert(request_id.clone());
    let mut response = next.call(req).await?;
    if let Ok(value) = request_id.parse() {
        response
            .headers_mut()
            .insert(header::HeaderName::from_static("x-request-id"), value);
    }
    Ok(response)
}

fn invalid_startup_config(name: &str, detail: &str) -> std::io::Error {
    std::io::Error::new(
        ErrorKind::InvalidInput,
        format!("Invalid startup configuration for {}: {}", name, detail),
    )
}

fn parse_u64_env(name: &str, default: u64) -> std::io::Result<u64> {
    match env::var(name) {
        Ok(raw) => raw.parse::<u64>().map_err(|_| {
            invalid_startup_config(
                name,
                &format!("expected a non-negative integer, got {:?}", raw),
            )
        }),
        Err(env::VarError::NotPresent) => Ok(default),
        Err(error) => Err(invalid_startup_config(name, &error.to_string())),
    }
}

fn parse_usize_env(name: &str, default: usize) -> std::io::Result<usize> {
    match env::var(name) {
        Ok(raw) => raw.parse::<usize>().map_err(|_| {
            invalid_startup_config(
                name,
                &format!("expected a non-negative integer, got {:?}", raw),
            )
        }),
        Err(env::VarError::NotPresent) => Ok(default),
        Err(error) => Err(invalid_startup_config(name, &error.to_string())),
    }
}

fn parse_bool_env(name: &str, default: bool) -> std::io::Result<bool> {
    match env::var(name) {
        Ok(raw) => match raw.trim().to_ascii_lowercase().as_str() {
            "1" | "true" | "yes" | "on" => Ok(true),
            "0" | "false" | "no" | "off" => Ok(false),
            _ => Err(invalid_startup_config(
                name,
                &format!("expected true/false, got {:?}", raw),
            )),
        },
        Err(env::VarError::NotPresent) => Ok(default),
        Err(error) => Err(invalid_startup_config(name, &error.to_string())),
    }
}

fn validate_bind_address(bind: &str) -> std::io::Result<()> {
    let host_port = bind.rsplit_once(':').ok_or_else(|| {
        invalid_startup_config("KV_BIND", "expected HOST:PORT, for example 0.0.0.0:8080")
    })?;
    if host_port.0.is_empty() {
        return Err(invalid_startup_config("KV_BIND", "host cannot be empty"));
    }
    let port = host_port.1.parse::<u16>().map_err(|_| {
        invalid_startup_config("KV_BIND", "port must be an integer from 1 to 65535")
    })?;
    if port == 0 {
        return Err(invalid_startup_config(
            "KV_BIND",
            "port must be greater than 0",
        ));
    }
    Ok(())
}

#[actix_web::main]
async fn main() -> std::io::Result<()> {
    // Initialize tracing subscriber for structured logging
    // Set RUST_LOG environment variable to control log level (e.g., RUST_LOG=debug)
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .with_target(false)
        .init();

    let bind = env::var("KV_BIND").unwrap_or_else(|_| "127.0.0.1:8080".into());
    validate_bind_address(&bind)?;
    let store_path =
        PathBuf::from(env::var("KV_STORE_PATH").unwrap_or_else(|_| "server_store.json".into()));
    let wal_path = PathBuf::from(env::var("KV_WAL_PATH").unwrap_or_else(|_| "server.wal".into()));
    let snapshots_dir =
        PathBuf::from(env::var("KV_SNAPSHOTS_DIR").unwrap_or_else(|_| "snapshots".into()));
    let snapshot_interval_secs = parse_u64_env("KV_SNAPSHOT_INTERVAL_SECS", 0)?;
    let ttl_cleanup_interval_secs = parse_u64_env("KV_TTL_CLEANUP_INTERVAL_SECS", 0)?;
    let shutdown_timeout_secs = parse_u64_env("KV_SHUTDOWN_TIMEOUT_SECS", 30)?;
    if shutdown_timeout_secs == 0 {
        return Err(invalid_startup_config(
            "KV_SHUTDOWN_TIMEOUT_SECS",
            "must be greater than 0",
        ));
    }
    let api_key = env::var("KV_API_KEY")
        .ok()
        .filter(|value| !value.is_empty());
    let lua_enabled = parse_bool_env("KV_ENABLE_LUA", true)?;
    let max_lua_script_bytes = parse_usize_env("KV_MAX_LUA_SCRIPT_BYTES", 16 * 1024)?;
    if max_lua_script_bytes == 0 {
        return Err(invalid_startup_config(
            "KV_MAX_LUA_SCRIPT_BYTES",
            "must be greater than 0",
        ));
    }

    // Server resource limits
    let max_payload_bytes = parse_usize_env("KV_MAX_PAYLOAD_BYTES", 16 * 1024 * 1024)?;
    let workers = parse_usize_env("KV_WORKERS", 0)?;
    let max_connections = parse_usize_env("KV_MAX_CONNECTIONS", 25000)?;
    let max_memory_bytes = parse_usize_env(
        "KV_MAX_MEMORY_BYTES",
        StoreConfig::default().max_memory_bytes,
    )?;
    if max_payload_bytes == 0 {
        return Err(invalid_startup_config(
            "KV_MAX_PAYLOAD_BYTES",
            "must be greater than 0",
        ));
    }
    if max_connections == 0 {
        return Err(invalid_startup_config(
            "KV_MAX_CONNECTIONS",
            "must be greater than 0",
        ));
    }
    let cors_origin = env::var("KV_CORS_ORIGIN").ok();

    // Optional native TLS/HTTPS configuration
    let tls_cert_path = env::var("KV_TLS_CERT")
        .ok()
        .filter(|value| !value.trim().is_empty());
    let tls_key_path = env::var("KV_TLS_KEY")
        .ok()
        .filter(|value| !value.trim().is_empty());
    let tls_client_ca_path = env::var("KV_TLS_CLIENT_CA")
        .ok()
        .filter(|value| !value.trim().is_empty());
    if tls_client_ca_path.is_some() && (tls_cert_path.is_none() || tls_key_path.is_none()) {
        return Err(std::io::Error::new(
            ErrorKind::InvalidInput,
            "KV_TLS_CERT and KV_TLS_KEY must be set when KV_TLS_CLIENT_CA is configured",
        ));
    }
    let tls_config = match (tls_cert_path, tls_key_path) {
        (Some(cert), Some(key)) => Some(load_tls_config(
            Path::new(&cert),
            Path::new(&key),
            tls_client_ca_path.as_deref().map(Path::new),
        )?),
        (Some(_), None) => {
            return Err(std::io::Error::new(
                ErrorKind::InvalidInput,
                "KV_TLS_KEY must be set when KV_TLS_CERT is configured",
            ))
        }
        (None, Some(_)) => {
            return Err(std::io::Error::new(
                ErrorKind::InvalidInput,
                "KV_TLS_CERT must be set when KV_TLS_KEY is configured",
            ))
        }
        (None, None) => None,
    };

    // Per-IP rate limiting
    let rate_limit_enabled = parse_bool_env("KV_RATE_LIMIT_ENABLED", true)?;
    let rate_limit_per_second = parse_u64_env("KV_RATE_LIMIT_PER_SECOND", 50)?;
    let rate_limit_burst_u64 = parse_u64_env("KV_RATE_LIMIT_BURST", 100)?;
    if rate_limit_burst_u64 > u32::MAX as u64 {
        return Err(invalid_startup_config(
            "KV_RATE_LIMIT_BURST",
            &format!("must not exceed {}", u32::MAX),
        ));
    }
    let rate_limit_burst = rate_limit_burst_u64 as u32;
    if rate_limit_per_second == 0 {
        return Err(invalid_startup_config(
            "KV_RATE_LIMIT_PER_SECOND",
            "must be greater than 0",
        ));
    }
    if rate_limit_burst == 0 {
        return Err(invalid_startup_config(
            "KV_RATE_LIMIT_BURST",
            "must be greater than 0",
        ));
    }

    // Replication configuration
    let node_role = env::var("KV_NODE_ROLE")
        .unwrap_or_else(|_| "master".into())
        .trim()
        .to_lowercase();
    if !matches!(node_role.as_str(), "master" | "replica") {
        return Err(invalid_startup_config(
            "KV_NODE_ROLE",
            "expected master or replica",
        ));
    }
    let replication_role = match node_role.as_str() {
        "replica" => ReplicationRole::Replica,
        _ => ReplicationRole::Master,
    };
    let master_url = env::var("KV_MASTER_URL")
        .ok()
        .filter(|value| !value.trim().is_empty());
    if replication_role == ReplicationRole::Replica {
        match master_url.as_deref() {
            Some(url) if url.starts_with("http://") || url.starts_with("https://") => {}
            Some(_) => {
                return Err(invalid_startup_config(
                    "KV_MASTER_URL",
                    "expected an http:// or https:// URL",
                ))
            }
            None => {
                return Err(invalid_startup_config(
                    "KV_MASTER_URL",
                    "must be set when KV_NODE_ROLE=replica",
                ))
            }
        }
    }
    let replica_id =
        env::var("KV_REPLICA_ID").unwrap_or_else(|_| format!("replica-{}", bind.replace(":", "-")));
    let replication_poll_interval_secs = parse_u64_env("KV_REPLICATION_POLL_INTERVAL", 5)?;
    if replication_poll_interval_secs == 0 {
        return Err(invalid_startup_config(
            "KV_REPLICATION_POLL_INTERVAL",
            "must be greater than 0",
        ));
    }
    // Replicas send the active secret; masters also accept previous secrets during rotation.
    let replication_secret = env::var("KV_REPLICATION_SECRET")
        .ok()
        .filter(|secret| !secret.trim().is_empty());
    let previous_replication_secrets = env::var("KV_REPLICATION_OLD_SECRETS")
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|secret| !secret.is_empty())
        .map(str::to_string)
        .collect::<Vec<_>>();
    if replication_secret.is_none() && !previous_replication_secrets.is_empty() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "KV_REPLICATION_SECRET must be set when KV_REPLICATION_OLD_SECRETS is configured",
        ));
    }
    let accepted_replication_secrets = replication_secret
        .clone()
        .into_iter()
        .chain(previous_replication_secrets)
        .collect::<Vec<_>>();
    if replication_secret.is_some() {
        info!("Replication auth is ENABLED (active secret configured)");
    } else {
        info!("Replication auth is DISABLED (set KV_REPLICATION_SECRET to enable)");
    }
    if api_key.is_some() {
        info!("API key auth is ENABLED (KV_API_KEY is set)");
    } else {
        info!("API key auth is DISABLED (set KV_API_KEY to enable)");
    }
    info!(
        "Lua runtime: enabled={}, max_script_bytes={}",
        lua_enabled, max_lua_script_bytes
    );
    info!(
        "Server limits: max_payload={}B, max_memory={}B, max_connections={}, workers={}",
        max_payload_bytes,
        max_memory_bytes,
        max_connections,
        if workers == 0 {
            "auto".to_string()
        } else {
            workers.to_string()
        }
    );
    if rate_limit_enabled {
        info!(
            "Per-IP rate limiting ENABLED: {} req/s sustained, burst={}",
            rate_limit_per_second, rate_limit_burst
        );
    } else {
        info!("Per-IP rate limiting DISABLED (set KV_RATE_LIMIT_ENABLED=true to enable)");
    }

    // permissive() keeps the middleware type identical whether limiting is on or off,
    // so it can always be wrapped unconditionally in the App builder below.
    let governor_conf = GovernorConfigBuilder::default()
        .requests_per_second(rate_limit_per_second)
        .burst_size(rate_limit_burst)
        .permissive(!rate_limit_enabled)
        .finish()
        .expect("invalid rate limit configuration: per-second and burst must be > 0");

    info!("Node role: {:?}", replication_role);
    if replication_role == ReplicationRole::Replica {
        if let Some(ref url) = master_url {
            info!("Replica ID: {}, Master URL: {}", replica_id, url);
        } else {
            error!("KV_MASTER_URL must be set for replica mode");
            panic!("Missing KV_MASTER_URL for replica");
        }
    }

    // Initialize WAL
    let wal = Wal::new(&wal_path).unwrap_or_else(|e| {
        error!("Failed to initialize WAL: {}", e);
        panic!("WAL initialization failed: {}", e);
    });
    info!("WAL initialized at: {}", wal_path.display());
    let wal = Arc::new(wal);

    let pitr = Pitr::new(&snapshots_dir, Arc::clone(&wal)).unwrap_or_else(|e| {
        error!("Failed to initialize PITR: {}", e);
        panic!("PITR initialization failed: {}", e);
    });
    info!("PITR snapshots directory: {}", snapshots_dir.display());
    let pitr = Arc::new(pitr);

    // Initialize Pub/Sub engine
    let pubsub = Arc::new(PubSub::new());
    info!("Pub/Sub messaging engine initialized");

    // Initialize replication based on role
    let replication_master = if replication_role == ReplicationRole::Master {
        Some(Arc::new(ReplicationMaster::with_auth_tokens(
            Arc::clone(&wal),
            30,
            accepted_replication_secrets,
        )))
    } else {
        None
    };

    let replication_replica = if replication_role == ReplicationRole::Replica {
        let master_url_str = master_url.as_ref().unwrap().clone();
        // We'll initialize this after loading the store
        Some((replica_id.clone(), master_url_str))
    } else {
        None
    };

    let store_config = StoreConfig {
        max_memory_bytes,
        ..StoreConfig::default()
    };

    // Load existing store if file exists
    let mut kv_store = if store_path.exists() {
        match KvStore::load_from_file(&store_path) {
            Ok(loaded) => {
                info!("Loaded existing store from {:?}", store_path);
                loaded
            }
            Err(e) => {
                error!("Failed to load store from {:?}: {}", store_path, e);
                KvStore::new()
            }
        }
    } else {
        info!("Creating new store");
        KvStore::new()
    };
    kv_store.set_config(store_config);

    // Replay WAL entries to ensure durability
    let mut kv_store = match replay_wal(&wal, kv_store) {
        Ok(store) => store,
        Err(e) => {
            error!("Failed to replay WAL: {}", e);
            return Err(std::io::Error::other(format!("WAL replay failed: {}", e)));
        }
    };

    // Keyspace notifications
    let keyspace_notifications_enabled = parse_bool_env("KV_KEYSPACE_NOTIFICATIONS", false)?;
    if keyspace_notifications_enabled {
        kv_store.set_keyspace_notifications_enabled(true);
        info!("Keyspace notifications ENABLED");
    }

    let readiness = Arc::new(AtomicU8::new(rust_kv_store::api::READINESS_STARTING));

    let store = Arc::new(RwLock::new(kv_store));
    let store_for_shutdown = Arc::clone(&store);
    let store_path_for_shutdown = store_path.clone();

    if snapshot_interval_secs > 0 {
        info!(
            "Automatic snapshots ENABLED every {}s (KV_SNAPSHOT_INTERVAL_SECS)",
            snapshot_interval_secs
        );

        let store_for_snapshots = Arc::clone(&store);
        let pitr_for_snapshots = Arc::clone(&pitr);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(snapshot_interval_secs));
            // Consume the immediate first tick so the first snapshot happens after the interval.
            interval.tick().await;

            loop {
                interval.tick().await;

                let result = {
                    let store_guard = store_for_snapshots.read();
                    pitr_for_snapshots.create_snapshot(&store_guard)
                };

                match result {
                    Ok(metadata) => info!(
                        "Automatic snapshot created: {} (keys={}, wal_ops={})",
                        metadata.snapshot_file, metadata.num_keys, metadata.num_operations
                    ),
                    Err(e) => error!("Automatic snapshot creation failed: {}", e),
                }
            }
        });
    } else {
        info!("Automatic snapshots DISABLED (set KV_SNAPSHOT_INTERVAL_SECS > 0 to enable)");
    }

    if ttl_cleanup_interval_secs > 0 {
        info!(
            "Background TTL cleanup ENABLED every {}s (KV_TTL_CLEANUP_INTERVAL_SECS)",
            ttl_cleanup_interval_secs
        );

        let store_for_ttl_cleanup = Arc::clone(&store);
        let pubsub_for_ttl_cleanup = Arc::clone(&pubsub);
        tokio::spawn(async move {
            let mut interval =
                tokio::time::interval(Duration::from_secs(ttl_cleanup_interval_secs));
            // Consume the immediate first tick so cleanup starts after the interval.
            interval.tick().await;

            loop {
                interval.tick().await;

                let expired_count = {
                    let mut store_guard = store_for_ttl_cleanup.write();
                    let expired = store_guard.cleanup_expired();
                    if expired > 0 {
                        publish_keyspace_events(&mut store_guard, &pubsub_for_ttl_cleanup);
                    }
                    expired
                };

                if expired_count > 0 {
                    info!(
                        "Background TTL cleanup removed {} expired key(s)",
                        expired_count
                    );
                }
            }
        });
    } else {
        info!("Background TTL cleanup DISABLED (set KV_TTL_CLEANUP_INTERVAL_SECS > 0 to enable)");
    }

    // Initialize replica if in replica mode
    let replication_replica_instance = if let Some((replica_id, master_url)) = replication_replica {
        match ReplicationReplica::new(
            replica_id.clone(),
            master_url.clone(),
            Arc::clone(&store),
            Arc::clone(&wal),
            replication_secret.clone(),
        ) {
            Ok(replica) => {
                info!("Initialized replication replica");
                let replica = Arc::new(replica);

                // Spawn background sync task
                let replica_for_sync = Arc::clone(&replica);
                tokio::spawn(async move {
                    let mut interval =
                        tokio::time::interval(Duration::from_secs(replication_poll_interval_secs));
                    loop {
                        interval.tick().await;
                        match replica_for_sync.sync() {
                            Ok(applied) => {
                                if applied > 0 {
                                    info!("Replica sync: applied {} entries", applied);
                                }
                            }
                            Err(e) => {
                                error!("Replica sync failed: {}", e);
                            }
                        }
                    }
                });

                Some(replica)
            }
            Err(e) => {
                error!("Failed to initialize replication replica: {}", e);
                panic!("Replication replica initialization failed: {}", e);
            }
        }
    } else {
        None
    };

    if tls_config.is_some() {
        info!("Starting server with TLS at https://{}", bind);
    } else {
        info!("Starting server at http://{}", bind);
    }

    let replication_master_for_server = replication_master.clone();
    let replication_replica_for_server = replication_replica_instance.clone();
    let pubsub_for_server = Arc::clone(&pubsub);
    let readiness_for_server = Arc::clone(&readiness);
    let api_runtime_config = ApiRuntimeConfig {
        api_key,
        lua_enabled,
        max_lua_script_bytes,
    };

    let cors_origin_for_server = cors_origin.clone();
    let governor_conf_for_server = governor_conf.clone();

    let server = HttpServer::new(move || {
        // CORS configuration
        let cors = if let Some(ref origin) = cors_origin_for_server {
            if origin == "*" {
                Cors::permissive()
            } else {
                Cors::default()
                    .allowed_origin(origin)
                    .allowed_methods(vec!["GET", "POST", "PUT", "DELETE"])
                    .allowed_headers(vec![
                        header::CONTENT_TYPE,
                        header::AUTHORIZATION,
                        header::HeaderName::from_static("x-api-key"),
                    ])
                    .max_age(3600)
            }
        } else {
            Cors::default()
        };

        let mut app = App::new()
            .wrap(from_fn(request_id_middleware))
            .wrap(cors)
            .wrap(Governor::new(&governor_conf_for_server))
            .wrap(actix_web::middleware::Logger::new("%a \"%r\" %s %b %Dms"))
            .wrap(
                DefaultHeaders::new()
                    .add(("X-Content-Type-Options", "nosniff"))
                    .add(("X-Frame-Options", "DENY"))
                    .add(("X-XSS-Protection", "1; mode=block"))
                    .add(("Cache-Control", "no-store")),
            )
            .app_data(web::JsonConfig::default().limit(max_payload_bytes))
            .app_data(web::PayloadConfig::default().limit(max_payload_bytes))
            .app_data(web::Data::from(Arc::clone(&store)))
            .app_data(web::Data::from(Arc::clone(&wal)))
            .app_data(web::Data::from(Arc::clone(&pitr)))
            .app_data(web::Data::from(Arc::clone(&pubsub_for_server)))
            .app_data(web::Data::from(Arc::clone(&readiness_for_server)))
            .app_data(web::Data::new(api_runtime_config.clone()));

        // Add replication master data if in master mode
        if let Some(ref master) = replication_master_for_server {
            app = app.app_data(web::Data::from(Arc::clone(master)));
        }

        // Add replication replica data if in replica mode
        if let Some(ref replica) = replication_replica_for_server {
            app = app.app_data(web::Data::from(Arc::clone(replica)));
        }

        app.service(
            web::scope("/api")
                // Health / metrics
                .route("/health/live", web::get().to(api::health_live))
                .route("/health/ready", web::get().to(api::health_ready))
                .route("/metrics", web::get().to(api::metrics))
                // Basic operations
                .route("/keys", web::get().to(api::list_keys))
                .route("/keys/{key}", web::get().to(api::get_value))
                .route("/keys/{key}", web::put().to(api::set_value))
                .route("/keys/{key}", web::delete().to(api::delete_value))
                // Atomic operations
                .route("/incr/{key}", web::post().to(api::incr_value))
                .route("/decr/{key}", web::post().to(api::decr_value))
                .route("/incrby/{key}", web::post().to(api::incrby_value))
                .route("/append/{key}", web::post().to(api::append_value))
                .route("/getset/{key}", web::post().to(api::getset_value))
                // Batch operations
                .route("/mget", web::post().to(api::mget_values))
                .route("/mset", web::post().to(api::mset_values))
                .route("/exists/{key}", web::get().to(api::exists_key))
                // TTL introspection & mutation
                .route("/ttl/{key}", web::get().to(api::get_ttl))
                .route("/pttl/{key}", web::get().to(api::get_pttl))
                .route("/expire/{key}", web::put().to(api::set_expire))
                .route("/expire/{key}", web::delete().to(api::persist_key))
                // Pattern matching & stats
                .route("/keys/pattern/{pattern}", web::get().to(api::keys_pattern))
                .route("/stats", web::get().to(api::get_stats))
                .route("/cleanup", web::post().to(api::cleanup_expired))
                .route("/memory", web::get().to(api::get_memory_profile))
                // Transactions
                .route("/multi", web::post().to(api::multi))
                .route("/exec", web::post().to(api::exec))
                .route("/discard", web::post().to(api::discard))
                // PITR operations
                .route("/pitr/snapshot", web::post().to(api::pitr_create_snapshot))
                .route("/pitr/snapshots", web::get().to(api::pitr_list_snapshots))
                .route(
                    "/pitr/recover/{timestamp}",
                    web::post().to(api::pitr_recover_to_timestamp),
                )
                .route(
                    "/pitr/recover/latest",
                    web::post().to(api::pitr_recover_latest_snapshot),
                )
                .route("/pitr/stats", web::get().to(api::pitr_stats))
                .route(
                    "/pitr/cleanup",
                    web::post().to(api::pitr_cleanup_old_snapshots),
                )
                // Master replication endpoints (only available in master mode)
                .route(
                    "/replication/heartbeat",
                    web::post().to(api::replication_heartbeat),
                )
                .route("/replication/wal", web::get().to(api::replication_get_wal))
                .route(
                    "/replication/replicas",
                    web::get().to(api::replication_list_replicas),
                )
                // Replica replication endpoints (only available in replica mode)
                .route("/replication/sync", web::post().to(api::replication_sync))
                .route(
                    "/replication/status",
                    web::get().to(api::replication_status),
                )
                // Pub/Sub operations
                .route(
                    "/pubsub/subscribe/{channel}",
                    web::post().to(api::pubsub_subscribe),
                )
                .route(
                    "/pubsub/unsubscribe/{channel}/{subscriber_id}",
                    web::post().to(api::pubsub_unsubscribe),
                )
                .route(
                    "/pubsub/publish/{channel}",
                    web::post().to(api::pubsub_publish),
                )
                .route(
                    "/pubsub/messages/{subscriber_id}",
                    web::get().to(api::pubsub_poll_messages),
                )
                .route("/pubsub/channels", web::get().to(api::pubsub_list_channels))
                .route(
                    "/pubsub/channels/{channel}/subscribers",
                    web::get().to(api::pubsub_list_subscribers),
                )
                // HyperLogLog operations
                .route("/hll/{key}/reserve", web::post().to(api::hll_pfreserve))
                .route("/hll/{key}/add", web::post().to(api::hll_pfadd))
                .route("/hll/{key}/count", web::get().to(api::hll_pfcount))
                .route("/hll/{key}/info", web::get().to(api::hll_info))
                .route("/hll/{destination}/merge", web::post().to(api::hll_pfmerge))
                // Lua scripting
                .route("/lua/exec", web::post().to(api::lua_exec))
                // List operations
                .route("/list/{key}/lpush", web::post().to(api::list_lpush))
                .route("/list/{key}/rpush", web::post().to(api::list_rpush))
                .route("/list/{key}/lpop", web::post().to(api::list_lpop))
                .route("/list/{key}/rpop", web::post().to(api::list_rpop))
                .route("/list/{key}/lrange", web::get().to(api::list_lrange))
                .route("/list/{key}/llen", web::get().to(api::list_llen))
                // Hash operations
                .route("/hash/{key}/hset", web::put().to(api::hash_hset))
                .route("/hash/{key}/hget/{field}", web::get().to(api::hash_hget))
                .route("/hash/{key}/hmget", web::post().to(api::hash_hmget))
                .route("/hash/{key}/hdel", web::delete().to(api::hash_hdel))
                .route("/hash/{key}/hgetall", web::get().to(api::hash_hgetall))
                .route("/hash/{key}/hkeys", web::get().to(api::hash_hkeys))
                .route("/hash/{key}/hvals", web::get().to(api::hash_hvals))
                .route("/hash/{key}/hlen", web::get().to(api::hash_hlen))
                .route(
                    "/hash/{key}/hexists/{field}",
                    web::get().to(api::hash_hexists),
                )
                .route(
                    "/hash/{key}/hincrby/{field}",
                    web::post().to(api::hash_hincrby),
                )
                .route(
                    "/hash/{key}/hincrbyfloat/{field}",
                    web::post().to(api::hash_hincrbyfloat),
                )
                // Pipeline
                .route("/pipeline", web::post().to(api::pipeline_exec))
                // Keyspace notifications config
                .route("/keyspace/config", web::get().to(api::get_keyspace_config))
                .route("/keyspace/config", web::put().to(api::set_keyspace_config)),
        )
    })
    .max_connections(max_connections);

    let server = if workers > 0 {
        server.workers(workers)
    } else {
        server
    };

    let server = if let Some(tls_config) = tls_config {
        server.bind_rustls_0_23(&bind, tls_config)?.run()
    } else {
        server.bind(&bind)?.run()
    };

    readiness.store(
        rust_kv_store::api::READINESS_READY,
        std::sync::atomic::Ordering::Release,
    );

    let server_handle = server.handle();

    // Spawn shutdown signal handler
    tokio::spawn(async move {
        shutdown_signal().await;
        readiness.store(
            rust_kv_store::api::READINESS_SHUTTING_DOWN,
            std::sync::atomic::Ordering::Release,
        );
        info!(
            "Shutdown signal received, draining for up to {} seconds before persistence",
            shutdown_timeout_secs
        );

        let shutdown_result =
            tokio::time::timeout(Duration::from_secs(shutdown_timeout_secs), async {
                server_handle.stop(true).await;

                // Save after the graceful drain completes so in-flight writes can finish.
                let store_guard = store_for_shutdown.read();
                match store_guard.save_with_version(&store_path_for_shutdown, 5) {
                    Ok(_) => info!("Store saved successfully to {:?}", store_path_for_shutdown),
                    Err(e) => error!("Failed to save store: {}", e),
                }
            })
            .await;

        if shutdown_result.is_err() {
            error!("Graceful shutdown timed out; forced termination may lose unsaved state");
            server_handle.stop(false).await;

            let store_guard = store_for_shutdown.read();
            if let Err(e) = store_guard.save_with_version(&store_path_for_shutdown, 5) {
                error!("Failed to save store after shutdown timeout: {}", e);
            }
        }
    });

    server.await
}

fn load_tls_config(
    cert_path: &Path,
    key_path: &Path,
    client_ca_path: Option<&Path>,
) -> std::io::Result<ServerConfig> {
    let mut cert_reader = BufReader::new(File::open(cert_path)?);
    let cert_chain =
        rustls_pemfile::certs(&mut cert_reader).collect::<Result<Vec<_>, std::io::Error>>()?;
    if cert_chain.is_empty() {
        return Err(std::io::Error::new(
            ErrorKind::InvalidData,
            format!(
                "TLS certificate file contains no PEM certificates: {}",
                cert_path.display()
            ),
        ));
    }

    let mut key_reader = BufReader::new(File::open(key_path)?);
    let private_key = rustls_pemfile::private_key(&mut key_reader)?.ok_or_else(|| {
        std::io::Error::new(
            ErrorKind::InvalidData,
            format!(
                "TLS key file contains no supported PEM private key: {}",
                key_path.display()
            ),
        )
    })?;

    let builder = ServerConfig::builder();
    let builder = if let Some(client_ca_path) = client_ca_path {
        let mut ca_reader = BufReader::new(File::open(client_ca_path)?);
        let ca_certs =
            rustls_pemfile::certs(&mut ca_reader).collect::<Result<Vec<_>, std::io::Error>>()?;
        if ca_certs.is_empty() {
            return Err(std::io::Error::new(
                ErrorKind::InvalidData,
                format!(
                    "TLS client CA file contains no PEM certificates: {}",
                    client_ca_path.display()
                ),
            ));
        }

        let mut roots = RootCertStore::empty();
        for ca_cert in ca_certs {
            roots.add(ca_cert).map_err(|error| {
                std::io::Error::new(
                    ErrorKind::InvalidData,
                    format!("Invalid TLS client CA certificate: {}", error),
                )
            })?;
        }
        let client_verifier = WebPkiClientVerifier::builder(roots.into())
            .build()
            .map_err(|error| {
                std::io::Error::new(
                    ErrorKind::InvalidData,
                    format!("Failed to build TLS client verifier: {}", error),
                )
            })?;
        builder.with_client_cert_verifier(client_verifier)
    } else {
        builder.with_no_client_auth()
    };

    builder
        .with_single_cert(cert_chain, private_key)
        .map_err(|error| std::io::Error::new(ErrorKind::InvalidData, error))
}

/// Drain pending keyspace events from the store and publish them to PubSub channels.
/// Publishes to both `__keyevent__:{kind}` (message = key) and `__keyspace__:{key}` (message = kind).
fn publish_keyspace_events(store: &mut KvStore, pubsub: &PubSub) {
    let events = store.drain_keyspace_events();
    for event in events {
        let kind_str = event.kind.to_string();
        // __keyevent__:<event> channel — message is the key name
        let _ = pubsub.publish(format!("__keyevent__:{}", kind_str), event.key.clone());
        // __keyspace__:<key> channel — message is the event type
        let _ = pubsub.publish(format!("__keyspace__:{}", event.key), kind_str);
    }
}

/// Replay WAL entries to restore durability
/// This ensures that any operations logged before shutdown are re-applied
fn replay_wal(wal: &Wal, mut store: KvStore) -> Result<KvStore, String> {
    let entries = wal.read_all().map_err(|e| e.to_string())?;

    if entries.is_empty() {
        info!("No WAL entries to replay");
        return Ok(store);
    }

    info!("Replaying {} WAL entries...", entries.len());

    for entry in entries {
        match &entry.operation {
            WalOperation::Set {
                key,
                value,
                ttl_secs,
            } => {
                if let Ok(parsed_value) =
                    serde_json::from_str::<rust_kv_store::kv_store::Value>(value)
                {
                    let ttl_duration = ttl_secs.map(std::time::Duration::from_secs);
                    if let Some(ttl) = ttl_duration {
                        store
                            .set_with_ttl(key.clone(), parsed_value, ttl)
                            .map_err(|e| e.to_string())?;
                    } else {
                        store
                            .set(key.clone(), parsed_value)
                            .map_err(|e| e.to_string())?;
                    }
                }
            }
            WalOperation::Delete { key } => {
                let _ = store.delete(key); // Ignore if key doesn't exist
            }
            WalOperation::Incr { key } => {
                let _ = store.incr(key); // Ignore errors during replay
            }
            WalOperation::Decr { key } => {
                let _ = store.decr(key); // Ignore errors during replay
            }
            WalOperation::IncrBy { key, amount } => {
                let _ = store.incrby(key, *amount); // Ignore errors during replay
            }
            WalOperation::Append { key, value } => {
                let _ = store.append(key, value); // Ignore errors during replay
            }
            WalOperation::GetSet { key, value } => {
                if let Ok(parsed_value) =
                    serde_json::from_str::<rust_kv_store::kv_store::Value>(value)
                {
                    let _ = store.getset(key.clone(), parsed_value); // Ignore errors during replay
                }
            }
            WalOperation::Mset { pairs } => {
                let map: Result<_, _> = pairs
                    .iter()
                    .map(|(k, v)| {
                        serde_json::from_str::<rust_kv_store::kv_store::Value>(v)
                            .map(|parsed| (k.clone(), parsed))
                    })
                    .collect::<Result<Vec<_>, _>>();
                if let Ok(parsed_pairs) = map {
                    let pair_strings: Vec<(String, String)> = parsed_pairs
                        .iter()
                        .map(|(k, v)| (k.clone(), v.to_string()))
                        .collect();
                    let _ = store.mset(pair_strings); // Ignore errors during replay
                }
            }
            WalOperation::PfAdd { key, values } => {
                let _ = store.pfadd(key.clone(), values.clone());
            }
            WalOperation::PfMerge {
                destination,
                sources,
            } => {
                let _ = store.pfmerge(destination.clone(), sources);
            }
            WalOperation::LPush { key, values } => {
                let _ = store.lpush(key, values.clone());
            }
            WalOperation::RPush { key, values } => {
                let _ = store.rpush(key, values.clone());
            }
            WalOperation::LPop { key } => {
                let _ = store.lpop(key);
            }
            WalOperation::RPop { key } => {
                let _ = store.rpop(key);
            }
            WalOperation::Expire { key, ttl_secs } => {
                store.expire(key, std::time::Duration::from_secs(*ttl_secs));
            }
            WalOperation::Persist { key } => {
                store.persist(key);
            }
            WalOperation::HSet { key, fields } => {
                let _ = store.hset(key, fields.clone());
            }
            WalOperation::HDel { key, fields } => {
                let _ = store.hdel(key, fields);
            }
            WalOperation::HIncrBy { key, field, amount } => {
                let _ = store.hincrby(key, field, *amount);
            }
        }
    }

    info!("WAL replay completed successfully");
    Ok(store)
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut sigterm = signal(SignalKind::terminate()).expect("Failed to setup SIGTERM handler");
        let mut sigint = signal(SignalKind::interrupt()).expect("Failed to setup SIGINT handler");

        tokio::select! {
            _ = sigterm.recv() => info!("Received SIGTERM"),
            _ = sigint.recv() => info!("Received SIGINT"),
        }
    }

    #[cfg(windows)]
    {
        use tokio::signal::windows;
        let mut ctrl_c = windows::ctrl_c().expect("Failed to setup Ctrl-C handler");
        let mut ctrl_break = windows::ctrl_break().expect("Failed to setup Ctrl-Break handler");

        tokio::select! {
            _ = ctrl_c.recv() => info!("Received Ctrl-C"),
            _ = ctrl_break.recv() => info!("Received Ctrl-Break"),
        }
    }
}
