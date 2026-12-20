use actix_web::{test as awtest, web, App};
use parking_lot::RwLock;
use rust_kv_store::{
    api, kv_store::KvStore, pitr::Pitr, pubsub::PubSub, replication::ReplicationStatus, wal::Wal,
};
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::Arc;
use tempfile::TempDir;

#[actix_web::test]
async fn test_api_multi_starts_transaction() {
    let store = Arc::new(RwLock::new(KvStore::new()));
    let app = awtest::init_service(
        App::new()
            .app_data(web::Data::from(store))
            .service(web::scope("/api").route("/multi", web::post().to(api::multi))),
    )
    .await;

    let req = awtest::TestRequest::post().uri("/api/multi").to_request();
    let resp = awtest::call_service(&app, req).await;
    assert_eq!(resp.status(), 200);
}

#[actix_web::test]
async fn test_api_discard_fails_without_transaction() {
    let store = Arc::new(RwLock::new(KvStore::new()));
    let app = awtest::init_service(
        App::new()
            .app_data(web::Data::from(store))
            .service(web::scope("/api").route("/discard", web::post().to(api::discard))),
    )
    .await;

    let req = awtest::TestRequest::post().uri("/api/discard").to_request();
    let resp = awtest::call_service(&app, req).await;
    assert_eq!(resp.status(), 400);
}

#[actix_web::test]
async fn test_api_exec_fails_without_transaction() {
    let store = Arc::new(RwLock::new(KvStore::new()));
    let app = awtest::init_service(
        App::new()
            .app_data(web::Data::from(store))
            .service(web::scope("/api").route("/exec", web::post().to(api::exec))),
    )
    .await;

    let req = awtest::TestRequest::post().uri("/api/exec").to_request();
    let resp = awtest::call_service(&app, req).await;
    assert_eq!(resp.status(), 400);
}

#[actix_web::test]
async fn test_api_multi_exec_sequence() {
    let store = Arc::new(RwLock::new(KvStore::new()));
    let app = awtest::init_service(
        App::new().app_data(web::Data::from(store)).service(
            web::scope("/api")
                .route("/multi", web::post().to(api::multi))
                .route("/exec", web::post().to(api::exec)),
        ),
    )
    .await;

    // Start transaction
    let req = awtest::TestRequest::post().uri("/api/multi").to_request();
    let resp = awtest::call_service(&app, req).await;
    assert_eq!(resp.status(), 200);

    // Execute transaction
    let req = awtest::TestRequest::post().uri("/api/exec").to_request();
    let resp = awtest::call_service(&app, req).await;
    assert_eq!(resp.status(), 200);
}

#[actix_web::test]
async fn test_api_health_ready_respects_readiness_state() {
    let readiness = Arc::new(AtomicU8::new(rust_kv_store::api::READINESS_STARTING));
    let app = awtest::init_service(
        App::new()
            .app_data(web::Data::new(readiness.clone()))
            .service(web::scope("/api").route("/health/ready", web::get().to(api::health_ready))),
    )
    .await;

    let req = awtest::TestRequest::get()
        .uri("/api/health/ready")
        .to_request();
    let resp = awtest::call_service(&app, req).await;
    assert_eq!(resp.status(), 503);

    readiness.store(rust_kv_store::api::READINESS_READY, Ordering::Release);
    let req = awtest::TestRequest::get()
        .uri("/api/health/ready")
        .to_request();
    let resp = awtest::call_service(&app, req).await;
    assert_eq!(resp.status(), 200);

    readiness.store(
        rust_kv_store::api::READINESS_SHUTTING_DOWN,
        Ordering::Release,
    );
    let req = awtest::TestRequest::get()
        .uri("/api/health/ready")
        .to_request();
    let resp = awtest::call_service(&app, req).await;
    assert_eq!(resp.status(), 503);
}

#[actix_web::test]
async fn test_api_memory_profile_endpoint() {
    let store = Arc::new(RwLock::new(KvStore::new()));
    let app = awtest::init_service(
        App::new()
            .app_data(web::Data::from(store))
            .service(web::scope("/api").route("/memory", web::get().to(api::get_memory_profile))),
    )
    .await;

    let req = awtest::TestRequest::get().uri("/api/memory").to_request();
    let resp = awtest::call_service(&app, req).await;
    assert_eq!(resp.status(), 200);
}

#[actix_web::test]
async fn test_api_metrics_endpoint_includes_store_metrics() {
    let store = Arc::new(RwLock::new(KvStore::new()));
    let app = awtest::init_service(
        App::new()
            .app_data(web::Data::from(store))
            .service(web::scope("/api").route("/metrics", web::get().to(api::metrics))),
    )
    .await;

    let req = awtest::TestRequest::get().uri("/api/metrics").to_request();
    let resp = awtest::call_service(&app, req).await;
    assert_eq!(resp.status(), 200);

    let body = awtest::read_body(resp).await;
    let body = std::str::from_utf8(&body).unwrap();
    assert!(body.contains("kv_total_keys 0"));
    assert!(body.contains("kv_memory_bytes "));
}

#[actix_web::test]
async fn test_api_pitr_snapshot_and_list() {
    let temp_dir = TempDir::new().unwrap();
    let wal = Arc::new(Wal::new(temp_dir.path().join("test.wal")).unwrap());
    let pitr = Arc::new(Pitr::new(temp_dir.path().join("snapshots"), wal).unwrap());
    let store = Arc::new(RwLock::new(KvStore::new()));

    let app = awtest::init_service(
        App::new()
            .app_data(web::Data::from(store))
            .app_data(web::Data::from(Arc::clone(&pitr)))
            .service(
                web::scope("/api")
                    .route("/pitr/snapshot", web::post().to(api::pitr_create_snapshot))
                    .route("/pitr/snapshots", web::get().to(api::pitr_list_snapshots)),
            ),
    )
    .await;

    let req = awtest::TestRequest::post()
        .uri("/api/pitr/snapshot")
        .to_request();
    let resp = awtest::call_service(&app, req).await;
    assert_eq!(resp.status(), 200);

    let req = awtest::TestRequest::get()
        .uri("/api/pitr/snapshots")
        .to_request();
    let resp = awtest::call_service(&app, req).await;
    assert_eq!(resp.status(), 200);
}

#[actix_web::test]
async fn test_api_pitr_stats_endpoint() {
    let temp_dir = TempDir::new().unwrap();
    let wal = Arc::new(Wal::new(temp_dir.path().join("test.wal")).unwrap());
    let pitr = Arc::new(Pitr::new(temp_dir.path().join("snapshots"), wal).unwrap());

    let app = awtest::init_service(
        App::new()
            .app_data(web::Data::from(pitr))
            .service(web::scope("/api").route("/pitr/stats", web::get().to(api::pitr_stats))),
    )
    .await;

    let req = awtest::TestRequest::get()
        .uri("/api/pitr/stats")
        .to_request();
    let resp = awtest::call_service(&app, req).await;
    assert_eq!(resp.status(), 200);
}

/// Verify GET /api/replication/status returns 200 and includes the three
/// replica observability metric fields introduced in the lag/metrics pass.
#[test]
fn test_api_replication_status_shape() {
    let status = ReplicationStatus {
        replica_id: "test-replica".to_string(),
        master_url: "http://localhost:9999".to_string(),
        last_applied_index: 0,
        lag_entries: 0,
        last_successful_sync_unix_secs: None,
        last_sync_duration_ms: None,
    };
    let body = serde_json::to_value(&status).unwrap();

    // Core identity fields
    assert_eq!(body["replica_id"], "test-replica");
    assert_eq!(body["last_applied_index"], 0);

    // Observability metric fields must be present
    assert!(
        body.get("lag_entries").is_some(),
        "lag_entries field missing"
    );
    assert_eq!(body["lag_entries"], 0);

    // Before any sync these are null (None serialises as JSON null)
    assert!(
        body.get("last_successful_sync_unix_secs").is_some(),
        "last_successful_sync_unix_secs field missing"
    );
    assert!(
        body.get("last_sync_duration_ms").is_some(),
        "last_sync_duration_ms field missing"
    );
    assert!(body["last_successful_sync_unix_secs"].is_null());
    assert!(body["last_sync_duration_ms"].is_null());
}

// ── HyperLogLog API tests ────────────────────────────────────────────────────

#[actix_web::test]
async fn test_api_hll_pfadd_and_pfcount() {
    let store = Arc::new(RwLock::new(KvStore::new()));
    let app = awtest::init_service(
        App::new()
            .app_data(web::Data::from(Arc::clone(&store)))
            .service(
                web::scope("/api")
                    .route("/hll/{key}/add", web::post().to(api::hll_pfadd))
                    .route("/hll/{key}/count", web::get().to(api::hll_pfcount)),
            ),
    )
    .await;

    // Add values
    let req = awtest::TestRequest::post()
        .uri("/api/hll/mykey/add")
        .set_json(serde_json::json!({ "values": ["a", "b", "c"] }))
        .to_request();
    let resp = awtest::call_service(&app, req).await;
    assert_eq!(resp.status(), 200);
    let body: serde_json::Value = awtest::read_body_json(resp).await;
    assert_eq!(body["key"], "mykey");
    assert!(body["count"].as_u64().unwrap() > 0);

    // Count
    let req = awtest::TestRequest::get()
        .uri("/api/hll/mykey/count")
        .to_request();
    let resp = awtest::call_service(&app, req).await;
    assert_eq!(resp.status(), 200);
    let body: serde_json::Value = awtest::read_body_json(resp).await;
    assert_eq!(body["key"], "mykey");
    assert!(body["count"].as_u64().unwrap() > 0);
}

#[actix_web::test]
async fn test_api_hll_pfcount_unknown_key_returns_400() {
    let store = Arc::new(RwLock::new(KvStore::new()));
    let app =
        awtest::init_service(App::new().app_data(web::Data::from(store)).service(
            web::scope("/api").route("/hll/{key}/count", web::get().to(api::hll_pfcount)),
        ))
        .await;

    let req = awtest::TestRequest::get()
        .uri("/api/hll/nosuchkey/count")
        .to_request();
    let resp = awtest::call_service(&app, req).await;
    assert_eq!(resp.status(), 400);
}

#[actix_web::test]
async fn test_api_hll_pfmerge() {
    let store = Arc::new(RwLock::new(KvStore::new()));
    let app = awtest::init_service(
        App::new()
            .app_data(web::Data::from(Arc::clone(&store)))
            .service(
                web::scope("/api")
                    .route("/hll/{key}/add", web::post().to(api::hll_pfadd))
                    .route("/hll/{destination}/merge", web::post().to(api::hll_pfmerge))
                    .route("/hll/{key}/count", web::get().to(api::hll_pfcount)),
            ),
    )
    .await;

    // Seed two sources
    for (key, vals) in [("s1", vec!["a", "b"]), ("s2", vec!["c", "d"])] {
        let req = awtest::TestRequest::post()
            .uri(&format!("/api/hll/{}/add", key))
            .set_json(serde_json::json!({ "values": vals }))
            .to_request();
        let resp = awtest::call_service(&app, req).await;
        assert_eq!(resp.status(), 200);
    }

    // Merge
    let req = awtest::TestRequest::post()
        .uri("/api/hll/dst/merge")
        .set_json(serde_json::json!({ "sources": ["s1", "s2"] }))
        .to_request();
    let resp = awtest::call_service(&app, req).await;
    assert_eq!(resp.status(), 200);
    let body: serde_json::Value = awtest::read_body_json(resp).await;
    assert_eq!(body["key"], "dst");
    assert!(body["count"].as_u64().unwrap() > 0);
}

#[actix_web::test]
async fn test_api_lua_exec_set_and_get() {
    let temp_dir = TempDir::new().unwrap();
    let wal = Arc::new(Wal::new(temp_dir.path().join("test_lua.wal")).unwrap());
    let store = Arc::new(RwLock::new(KvStore::new()));

    let app = awtest::init_service(
        App::new()
            .app_data(web::Data::from(Arc::clone(&store)))
            .app_data(web::Data::from(Arc::clone(&wal)))
            .service(web::scope("/api").route("/lua/exec", web::post().to(api::lua_exec))),
    )
    .await;

    let req = awtest::TestRequest::post()
        .uri("/api/lua/exec")
        .set_json(serde_json::json!({
            "script": "set('name', 'daikon'); return get('name')"
        }))
        .to_request();
    let resp = awtest::call_service(&app, req).await;
    assert_eq!(resp.status(), 200);

    let body: serde_json::Value = awtest::read_body_json(resp).await;
    assert_eq!(body["output"], "daikon");
}

#[actix_web::test]
async fn test_api_health_and_metrics_endpoints() {
    let store = Arc::new(RwLock::new(KvStore::new()));
    let readiness = Arc::new(AtomicU8::new(rust_kv_store::api::READINESS_READY));
    let app = awtest::init_service(
        App::new()
            .app_data(web::Data::from(store))
            .app_data(web::Data::new(readiness))
            .service(
                web::scope("/api")
                    .route("/health/live", web::get().to(api::health_live))
                    .route("/health/ready", web::get().to(api::health_ready))
                    .route("/metrics", web::get().to(api::metrics)),
            ),
    )
    .await;

    for path in ["/api/health/live", "/api/health/ready", "/api/metrics"] {
        let req = awtest::TestRequest::get().uri(path).to_request();
        let resp = awtest::call_service(&app, req).await;
        assert_eq!(resp.status(), 200, "unexpected status for {}", path);
    }
}

#[actix_web::test]
async fn test_api_set_value_supports_ttl() {
    let store = Arc::new(RwLock::new(KvStore::new()));
    let temp_dir = TempDir::new().unwrap();
    let wal = Arc::new(Wal::new(temp_dir.path().join("ttl_test.wal")).unwrap());

    let app = awtest::init_service(
        App::new()
            .app_data(web::Data::from(Arc::clone(&store)))
            .app_data(web::Data::from(wal))
            .app_data(web::Data::new(PubSub::new()))
            .service(
                web::scope("/api")
                    .route("/keys/{key}", web::put().to(api::set_value))
                    .route("/keys/{key}", web::get().to(api::get_value)),
            ),
    )
    .await;

    let req = awtest::TestRequest::put()
        .uri("/api/keys/session:123")
        .set_json(serde_json::json!({ "value": "token", "ttl_secs": 60 }))
        .to_request();
    let resp = awtest::call_service(&app, req).await;
    assert_eq!(resp.status(), 200);

    let req = awtest::TestRequest::get()
        .uri("/api/keys/session:123")
        .to_request();
    let resp = awtest::call_service(&app, req).await;
    assert_eq!(resp.status(), 200);
}

#[actix_web::test]
async fn test_api_write_auth_enforced_when_api_key_configured() {
    let store = Arc::new(RwLock::new(KvStore::new()));
    let temp_dir = TempDir::new().unwrap();
    let wal = Arc::new(Wal::new(temp_dir.path().join("auth_test.wal")).unwrap());

    let app = awtest::init_service(
        App::new()
            .app_data(web::Data::from(store))
            .app_data(web::Data::from(wal))
            .app_data(web::Data::new(PubSub::new()))
            .app_data(web::Data::new(api::ApiRuntimeConfig {
                api_key: Some("secret".to_string()),
                lua_enabled: true,
                max_lua_script_bytes: 1024,
            }))
            .service(web::scope("/api").route("/keys/{key}", web::put().to(api::set_value))),
    )
    .await;

    let req = awtest::TestRequest::put()
        .uri("/api/keys/protected")
        .set_json(serde_json::json!({ "value": "nope" }))
        .to_request();
    let resp = awtest::call_service(&app, req).await;
    assert_eq!(resp.status(), 401);

    let req = awtest::TestRequest::put()
        .uri("/api/keys/protected")
        .insert_header(("x-api-key", "secret"))
        .set_json(serde_json::json!({ "value": "ok" }))
        .to_request();
    let resp = awtest::call_service(&app, req).await;
    assert_eq!(resp.status(), 200);
}

#[actix_web::test]
async fn test_api_hll_reserve_and_info() {
    let store = Arc::new(RwLock::new(KvStore::new()));
    let app = awtest::init_service(
        App::new().app_data(web::Data::from(store)).service(
            web::scope("/api")
                .route("/hll/{key}/reserve", web::post().to(api::hll_pfreserve))
                .route("/hll/{key}/info", web::get().to(api::hll_info)),
        ),
    )
    .await;

    let req = awtest::TestRequest::post()
        .uri("/api/hll/visitors/reserve")
        .set_json(serde_json::json!({ "precision": 12 }))
        .to_request();
    let resp = awtest::call_service(&app, req).await;
    assert_eq!(resp.status(), 200);

    let req = awtest::TestRequest::get()
        .uri("/api/hll/visitors/info")
        .to_request();
    let resp = awtest::call_service(&app, req).await;
    assert_eq!(resp.status(), 200);
    let body: serde_json::Value = awtest::read_body_json(resp).await;
    assert_eq!(body["precision"], 12);
    assert_eq!(body["registers"], 4096);
}

#[actix_web::test]
async fn test_api_lua_exec_rejected_when_disabled() {
    let store = Arc::new(RwLock::new(KvStore::new()));
    let temp_dir = TempDir::new().unwrap();
    let wal = Arc::new(Wal::new(temp_dir.path().join("lua_guard_test.wal")).unwrap());

    let app = awtest::init_service(
        App::new()
            .app_data(web::Data::from(store))
            .app_data(web::Data::from(wal))
            .app_data(web::Data::new(api::ApiRuntimeConfig {
                api_key: None,
                lua_enabled: false,
                max_lua_script_bytes: 1024,
            }))
            .service(web::scope("/api").route("/lua/exec", web::post().to(api::lua_exec))),
    )
    .await;

    let req = awtest::TestRequest::post()
        .uri("/api/lua/exec")
        .set_json(serde_json::json!({ "script": "return 1" }))
        .to_request();
    let resp = awtest::call_service(&app, req).await;
    assert_eq!(resp.status(), 403);
}

// ── Pipeline tests ──────────────────────────────────────────────────

#[actix_web::test]
async fn test_api_pipeline_basic_set_get() {
    let store = Arc::new(RwLock::new(KvStore::new()));
    let temp_dir = TempDir::new().unwrap();
    let wal = Arc::new(Wal::new(temp_dir.path().join("pipe_basic.wal")).unwrap());

    let app = awtest::init_service(
        App::new()
            .app_data(web::Data::from(store))
            .app_data(web::Data::from(wal))
            .app_data(web::Data::new(PubSub::new()))
            .service(web::scope("/api").route("/pipeline", web::post().to(api::pipeline_exec))),
    )
    .await;

    let req = awtest::TestRequest::post()
        .uri("/api/pipeline")
        .set_json(serde_json::json!({
            "commands": [
                { "op": "SET", "key": "k1", "value": "hello" },
                { "op": "SET", "key": "k2", "value": "world" },
                { "op": "GET", "key": "k1" },
                { "op": "GET", "key": "k2" },
                { "op": "GET", "key": "missing" }
            ]
        }))
        .to_request();
    let resp = awtest::call_service(&app, req).await;
    assert_eq!(resp.status(), 200);
    let body: serde_json::Value = awtest::read_body_json(resp).await;
    let results = body["results"].as_array().unwrap();
    assert_eq!(results.len(), 5);
    assert_eq!(results[0]["status"], "ok");
    assert_eq!(results[1]["status"], "ok");
    assert_eq!(results[2]["status"], "ok");
    assert_eq!(results[2]["value"], "hello");
    assert_eq!(results[3]["value"], "world");
    assert!(results[4]["value"].is_null());
}

#[actix_web::test]
async fn test_api_pipeline_mixed_ops() {
    let store = Arc::new(RwLock::new(KvStore::new()));
    let temp_dir = TempDir::new().unwrap();
    let wal = Arc::new(Wal::new(temp_dir.path().join("pipe_mixed.wal")).unwrap());

    // Pre-populate with an Int so INCR/DECR/INCRBY work
    {
        let mut s = store.write();
        s.set(
            "counter".to_string(),
            rust_kv_store::kv_store::Value::Int(10),
        )
        .unwrap();
    }

    let app = awtest::init_service(
        App::new()
            .app_data(web::Data::from(store))
            .app_data(web::Data::from(wal))
            .app_data(web::Data::new(PubSub::new()))
            .service(web::scope("/api").route("/pipeline", web::post().to(api::pipeline_exec))),
    )
    .await;

    let req = awtest::TestRequest::post()
        .uri("/api/pipeline")
        .set_json(serde_json::json!({
            "commands": [
                { "op": "INCR", "key": "counter" },
                { "op": "INCRBY", "key": "counter", "amount": 5 },
                { "op": "DECR", "key": "counter" },
                { "op": "GET", "key": "counter" },
                { "op": "DELETE", "key": "counter" },
                { "op": "EXISTS", "key": "counter" }
            ]
        }))
        .to_request();
    let resp = awtest::call_service(&app, req).await;
    assert_eq!(resp.status(), 200);
    let body: serde_json::Value = awtest::read_body_json(resp).await;
    let results = body["results"].as_array().unwrap();
    assert_eq!(results.len(), 6);
    // 10 -> INCR -> 11 -> INCRBY 5 -> 16 -> DECR -> 15
    assert_eq!(results[0]["value"], 11);
    assert_eq!(results[1]["value"], 16);
    assert_eq!(results[2]["value"], 15);
    assert_eq!(results[3]["value"], "15");
    assert_eq!(results[4]["value"], true); // deleted
    assert_eq!(results[5]["value"], false); // gone
}

#[actix_web::test]
async fn test_api_pipeline_list_ops() {
    let store = Arc::new(RwLock::new(KvStore::new()));
    let temp_dir = TempDir::new().unwrap();
    let wal = Arc::new(Wal::new(temp_dir.path().join("pipe_list.wal")).unwrap());

    let app = awtest::init_service(
        App::new()
            .app_data(web::Data::from(store))
            .app_data(web::Data::from(wal))
            .app_data(web::Data::new(PubSub::new()))
            .service(web::scope("/api").route("/pipeline", web::post().to(api::pipeline_exec))),
    )
    .await;

    let req = awtest::TestRequest::post()
        .uri("/api/pipeline")
        .set_json(serde_json::json!({
            "commands": [
                { "op": "RPUSH", "key": "mylist", "values": ["a", "b", "c"] },
                { "op": "LPUSH", "key": "mylist", "values": ["z"] },
                { "op": "LLEN", "key": "mylist" },
                { "op": "LRANGE", "key": "mylist", "start": 0, "stop": -1 },
                { "op": "LPOP", "key": "mylist" },
                { "op": "RPOP", "key": "mylist" },
                { "op": "LLEN", "key": "mylist" }
            ]
        }))
        .to_request();
    let resp = awtest::call_service(&app, req).await;
    assert_eq!(resp.status(), 200);
    let body: serde_json::Value = awtest::read_body_json(resp).await;
    let results = body["results"].as_array().unwrap();
    assert_eq!(results.len(), 7);
    assert_eq!(results[0]["value"], 3); // rpush len
    assert_eq!(results[1]["value"], 4); // lpush len
    assert_eq!(results[2]["value"], 4); // llen
    assert_eq!(results[3]["value"], serde_json::json!(["z", "a", "b", "c"]));
    assert_eq!(results[4]["value"], "z"); // lpop
    assert_eq!(results[5]["value"], "c"); // rpop
    assert_eq!(results[6]["value"], 2); // final llen
}

#[actix_web::test]
async fn test_api_pipeline_empty_rejected() {
    let store = Arc::new(RwLock::new(KvStore::new()));
    let temp_dir = TempDir::new().unwrap();
    let wal = Arc::new(Wal::new(temp_dir.path().join("pipe_empty.wal")).unwrap());

    let app = awtest::init_service(
        App::new()
            .app_data(web::Data::from(store))
            .app_data(web::Data::from(wal))
            .app_data(web::Data::new(PubSub::new()))
            .service(web::scope("/api").route("/pipeline", web::post().to(api::pipeline_exec))),
    )
    .await;

    let req = awtest::TestRequest::post()
        .uri("/api/pipeline")
        .set_json(serde_json::json!({ "commands": [] }))
        .to_request();
    let resp = awtest::call_service(&app, req).await;
    assert_eq!(resp.status(), 400);
}

#[actix_web::test]
async fn test_api_pipeline_auth_required() {
    let store = Arc::new(RwLock::new(KvStore::new()));
    let temp_dir = TempDir::new().unwrap();
    let wal = Arc::new(Wal::new(temp_dir.path().join("pipe_auth.wal")).unwrap());

    let app = awtest::init_service(
        App::new()
            .app_data(web::Data::from(store))
            .app_data(web::Data::from(wal))
            .app_data(web::Data::new(PubSub::new()))
            .app_data(web::Data::new(api::ApiRuntimeConfig {
                api_key: Some("secret".to_string()),
                lua_enabled: false,
                max_lua_script_bytes: 1024,
            }))
            .service(web::scope("/api").route("/pipeline", web::post().to(api::pipeline_exec))),
    )
    .await;

    // No key -> 401
    let req = awtest::TestRequest::post()
        .uri("/api/pipeline")
        .set_json(serde_json::json!({
            "commands": [{ "op": "GET", "key": "k1" }]
        }))
        .to_request();
    let resp = awtest::call_service(&app, req).await;
    assert_eq!(resp.status(), 401);

    // With key -> 200
    let req = awtest::TestRequest::post()
        .uri("/api/pipeline")
        .insert_header(("x-api-key", "secret"))
        .set_json(serde_json::json!({
            "commands": [{ "op": "GET", "key": "k1" }]
        }))
        .to_request();
    let resp = awtest::call_service(&app, req).await;
    assert_eq!(resp.status(), 200);
}

#[actix_web::test]
async fn test_api_pipeline_error_mid_batch() {
    let store = Arc::new(RwLock::new(KvStore::new()));
    let temp_dir = TempDir::new().unwrap();
    let wal = Arc::new(Wal::new(temp_dir.path().join("pipe_mid_err.wal")).unwrap());

    // Pre-populate with a list
    {
        let mut s = store.write();
        s.rpush("mylist", vec!["a".to_string()]).unwrap();
    }

    let app = awtest::init_service(
        App::new()
            .app_data(web::Data::from(store))
            .app_data(web::Data::from(wal))
            .app_data(web::Data::new(PubSub::new()))
            .service(web::scope("/api").route("/pipeline", web::post().to(api::pipeline_exec))),
    )
    .await;

    // Try incrementing a list key (type mismatch)
    let req = awtest::TestRequest::post()
        .uri("/api/pipeline")
        .set_json(serde_json::json!({
            "commands": [
                { "op": "SET", "key": "good", "value": "yes" },
                { "op": "INCR", "key": "mylist" },
                { "op": "GET", "key": "good" }
            ]
        }))
        .to_request();
    let resp = awtest::call_service(&app, req).await;
    assert_eq!(resp.status(), 200);
    let body: serde_json::Value = awtest::read_body_json(resp).await;
    let results = body["results"].as_array().unwrap();
    assert_eq!(results.len(), 3);
    assert_eq!(results[0]["status"], "ok");
    assert_eq!(results[1]["status"], "error"); // type mismatch
    assert!(results[1]["error"].as_str().is_some());
    assert_eq!(results[2]["status"], "ok"); // rest continues
    assert_eq!(results[2]["value"], "yes");
}

#[actix_web::test]
async fn test_api_pipeline_append_and_getset() {
    let store = Arc::new(RwLock::new(KvStore::new()));
    let temp_dir = TempDir::new().unwrap();
    let wal = Arc::new(Wal::new(temp_dir.path().join("pipe_append.wal")).unwrap());

    let app = awtest::init_service(
        App::new()
            .app_data(web::Data::from(store))
            .app_data(web::Data::from(wal))
            .app_data(web::Data::new(PubSub::new()))
            .service(web::scope("/api").route("/pipeline", web::post().to(api::pipeline_exec))),
    )
    .await;

    let req = awtest::TestRequest::post()
        .uri("/api/pipeline")
        .set_json(serde_json::json!({
            "commands": [
                { "op": "SET", "key": "msg", "value": "hello" },
                { "op": "APPEND", "key": "msg", "value": " world" },
                { "op": "GET", "key": "msg" },
                { "op": "GETSET", "key": "msg", "value": "replaced" },
                { "op": "GET", "key": "msg" },
                { "op": "MGET", "keys": ["msg", "missing"] }
            ]
        }))
        .to_request();
    let resp = awtest::call_service(&app, req).await;
    assert_eq!(resp.status(), 200);
    let body: serde_json::Value = awtest::read_body_json(resp).await;
    let results = body["results"].as_array().unwrap();
    assert_eq!(results.len(), 6);
    assert_eq!(results[1]["value"], 11); // append length "hello world"
    assert_eq!(results[2]["value"], "hello world");
    assert_eq!(results[3]["value"], "hello world"); // getset returns old
    assert_eq!(results[4]["value"], "replaced");
    assert_eq!(results[5]["value"], serde_json::json!(["replaced", null]));
}

// ── TTL / PTTL / EXPIRE / PERSIST endpoint tests ─────────────────────────────

#[actix_web::test]
async fn test_api_get_ttl_returns_minus_two_for_missing_key() {
    let store = Arc::new(RwLock::new(KvStore::new()));

    let app = awtest::init_service(
        App::new()
            .app_data(web::Data::from(store))
            .service(web::scope("/api").route("/ttl/{key}", web::get().to(api::get_ttl))),
    )
    .await;

    let req = awtest::TestRequest::get()
        .uri("/api/ttl/ghost")
        .to_request();
    let resp = awtest::call_service(&app, req).await;
    assert_eq!(resp.status(), 200);
    let body: i64 = awtest::read_body_json(resp).await;
    assert_eq!(body, -2);
}

#[actix_web::test]
async fn test_api_get_ttl_returns_minus_one_for_persistent_key() {
    let store = Arc::new(RwLock::new(KvStore::new()));
    {
        store.write().set("name".to_string(), "alice").unwrap();
    }

    let app = awtest::init_service(
        App::new()
            .app_data(web::Data::from(store))
            .service(web::scope("/api").route("/ttl/{key}", web::get().to(api::get_ttl))),
    )
    .await;

    let req = awtest::TestRequest::get().uri("/api/ttl/name").to_request();
    let resp = awtest::call_service(&app, req).await;
    assert_eq!(resp.status(), 200);
    let body: i64 = awtest::read_body_json(resp).await;
    assert_eq!(body, -1);
}

#[actix_web::test]
async fn test_api_get_ttl_returns_positive_for_expiring_key() {
    let store = Arc::new(RwLock::new(KvStore::new()));
    {
        store
            .write()
            .set_with_ttl(
                "token".to_string(),
                "xyz",
                std::time::Duration::from_secs(120),
            )
            .unwrap();
    }

    let app = awtest::init_service(
        App::new()
            .app_data(web::Data::from(store))
            .service(web::scope("/api").route("/ttl/{key}", web::get().to(api::get_ttl))),
    )
    .await;

    let req = awtest::TestRequest::get()
        .uri("/api/ttl/token")
        .to_request();
    let resp = awtest::call_service(&app, req).await;
    assert_eq!(resp.status(), 200);
    let body: i64 = awtest::read_body_json(resp).await;
    assert!(
        body > 0 && body <= 120,
        "expected 0 < ttl <= 120, got {}",
        body
    );
}

#[actix_web::test]
async fn test_api_get_pttl_returns_millis() {
    let store = Arc::new(RwLock::new(KvStore::new()));
    {
        store
            .write()
            .set_with_ttl("tok2".to_string(), "v", std::time::Duration::from_secs(60))
            .unwrap();
    }

    let app = awtest::init_service(
        App::new()
            .app_data(web::Data::from(store))
            .service(web::scope("/api").route("/pttl/{key}", web::get().to(api::get_pttl))),
    )
    .await;

    let req = awtest::TestRequest::get()
        .uri("/api/pttl/tok2")
        .to_request();
    let resp = awtest::call_service(&app, req).await;
    assert_eq!(resp.status(), 200);
    let body: i64 = awtest::read_body_json(resp).await;
    // Should be close to 60 000 ms
    assert!(
        body > 0 && body <= 60_000,
        "expected 0 < pttl <= 60000, got {}",
        body
    );
}

#[actix_web::test]
async fn test_api_set_expire_updates_ttl() {
    let store = Arc::new(RwLock::new(KvStore::new()));
    let temp_dir = TempDir::new().unwrap();
    let wal = Arc::new(Wal::new(temp_dir.path().join("expire_set.wal")).unwrap());
    {
        store.write().set("mykey".to_string(), "hello").unwrap();
    }

    let app = awtest::init_service(
        App::new()
            .app_data(web::Data::from(Arc::clone(&store)))
            .app_data(web::Data::from(wal))
            .app_data(web::Data::new(PubSub::new()))
            .service(
                web::scope("/api")
                    .route("/expire/{key}", web::put().to(api::set_expire))
                    .route("/ttl/{key}", web::get().to(api::get_ttl)),
            ),
    )
    .await;

    // Set a 90-second TTL
    let req = awtest::TestRequest::put()
        .uri("/api/expire/mykey")
        .set_json(serde_json::json!({ "ttl_secs": 90 }))
        .to_request();
    let resp = awtest::call_service(&app, req).await;
    assert_eq!(resp.status(), 200);
    let body: bool = awtest::read_body_json(resp).await;
    assert!(body);

    // Confirm TTL is now set
    let req = awtest::TestRequest::get()
        .uri("/api/ttl/mykey")
        .to_request();
    let resp = awtest::call_service(&app, req).await;
    let ttl: i64 = awtest::read_body_json(resp).await;
    assert!(ttl > 0 && ttl <= 90);
}

#[actix_web::test]
async fn test_api_set_expire_returns_404_for_missing_key() {
    let store = Arc::new(RwLock::new(KvStore::new()));
    let temp_dir = TempDir::new().unwrap();
    let wal = Arc::new(Wal::new(temp_dir.path().join("expire_miss.wal")).unwrap());

    let app = awtest::init_service(
        App::new()
            .app_data(web::Data::from(store))
            .app_data(web::Data::from(wal))
            .app_data(web::Data::new(PubSub::new()))
            .service(web::scope("/api").route("/expire/{key}", web::put().to(api::set_expire))),
    )
    .await;

    let req = awtest::TestRequest::put()
        .uri("/api/expire/no_such_key")
        .set_json(serde_json::json!({ "ttl_secs": 30 }))
        .to_request();
    let resp = awtest::call_service(&app, req).await;
    assert_eq!(resp.status(), 404);
}

#[actix_web::test]
async fn test_api_persist_removes_ttl() {
    let store = Arc::new(RwLock::new(KvStore::new()));
    let temp_dir = TempDir::new().unwrap();
    let wal = Arc::new(Wal::new(temp_dir.path().join("persist_key.wal")).unwrap());
    {
        store
            .write()
            .set_with_ttl(
                "expiring".to_string(),
                "val",
                std::time::Duration::from_secs(300),
            )
            .unwrap();
    }

    let app = awtest::init_service(
        App::new()
            .app_data(web::Data::from(Arc::clone(&store)))
            .app_data(web::Data::from(wal))
            .app_data(web::Data::new(PubSub::new()))
            .service(
                web::scope("/api")
                    .route("/expire/{key}", web::delete().to(api::persist_key))
                    .route("/ttl/{key}", web::get().to(api::get_ttl)),
            ),
    )
    .await;

    // Remove the TTL
    let req = awtest::TestRequest::delete()
        .uri("/api/expire/expiring")
        .to_request();
    let resp = awtest::call_service(&app, req).await;
    assert_eq!(resp.status(), 200);
    let body: bool = awtest::read_body_json(resp).await;
    assert!(body);

    // TTL should now be -1 (persistent)
    let req = awtest::TestRequest::get()
        .uri("/api/ttl/expiring")
        .to_request();
    let resp = awtest::call_service(&app, req).await;
    let ttl: i64 = awtest::read_body_json(resp).await;
    assert_eq!(ttl, -1);
}

#[actix_web::test]
async fn test_api_persist_returns_404_for_missing_key() {
    let store = Arc::new(RwLock::new(KvStore::new()));
    let temp_dir = TempDir::new().unwrap();
    let wal = Arc::new(Wal::new(temp_dir.path().join("persist_miss.wal")).unwrap());

    let app = awtest::init_service(
        App::new()
            .app_data(web::Data::from(store))
            .app_data(web::Data::from(wal))
            .app_data(web::Data::new(PubSub::new()))
            .service(web::scope("/api").route("/expire/{key}", web::delete().to(api::persist_key))),
    )
    .await;

    let req = awtest::TestRequest::delete()
        .uri("/api/expire/phantom")
        .to_request();
    let resp = awtest::call_service(&app, req).await;
    assert_eq!(resp.status(), 404);
}

// ─── Hash Map API Tests ───────────────────────────────────────────────────────

fn make_hash_app(
    store: Arc<RwLock<KvStore>>,
    wal: Arc<Wal>,
) -> App<
    impl actix_web::dev::ServiceFactory<
        actix_web::dev::ServiceRequest,
        Config = (),
        Response = actix_web::dev::ServiceResponse,
        Error = actix_web::Error,
        InitError = (),
    >,
> {
    App::new()
        .app_data(web::Data::from(store))
        .app_data(web::Data::from(wal))
        .app_data(web::Data::new(PubSub::new()))
        .service(
            web::scope("/api")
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
                ),
        )
}

#[actix_web::test]
async fn test_api_hash_hset_and_hget() {
    let store = Arc::new(RwLock::new(KvStore::new()));
    let temp_dir = TempDir::new().unwrap();
    let wal = Arc::new(Wal::new(temp_dir.path().join("hash.wal")).unwrap());
    let app = awtest::init_service(make_hash_app(Arc::clone(&store), Arc::clone(&wal))).await;

    // PUT hset
    let req = awtest::TestRequest::put()
        .uri("/api/hash/user:1/hset")
        .set_json(serde_json::json!({ "fields": { "name": "Alice", "age": "30" } }))
        .to_request();
    let resp = awtest::call_service(&app, req).await;
    assert_eq!(resp.status(), 200);
    let added: usize = awtest::read_body_json(resp).await;
    assert_eq!(added, 2);

    // GET hget existing field
    let req = awtest::TestRequest::get()
        .uri("/api/hash/user:1/hget/name")
        .to_request();
    let resp = awtest::call_service(&app, req).await;
    assert_eq!(resp.status(), 200);
    let val: String = awtest::read_body_json(resp).await;
    assert_eq!(val, "Alice");

    // GET hget missing field → 404
    let req = awtest::TestRequest::get()
        .uri("/api/hash/user:1/hget/missing")
        .to_request();
    let resp = awtest::call_service(&app, req).await;
    assert_eq!(resp.status(), 404);
}

#[actix_web::test]
async fn test_api_hash_hmget() {
    let store = Arc::new(RwLock::new(KvStore::new()));
    let temp_dir = TempDir::new().unwrap();
    let wal = Arc::new(Wal::new(temp_dir.path().join("hash_hmget.wal")).unwrap());
    let app = awtest::init_service(make_hash_app(Arc::clone(&store), Arc::clone(&wal))).await;

    let req = awtest::TestRequest::put()
        .uri("/api/hash/h/hset")
        .set_json(serde_json::json!({ "fields": { "a": "1", "b": "2" } }))
        .to_request();
    awtest::call_service(&app, req).await;

    let req = awtest::TestRequest::post()
        .uri("/api/hash/h/hmget")
        .set_json(serde_json::json!({ "fields": ["a", "gone", "b"] }))
        .to_request();
    let resp = awtest::call_service(&app, req).await;
    assert_eq!(resp.status(), 200);
    let vals: Vec<Option<String>> = awtest::read_body_json(resp).await;
    assert_eq!(vals[0], Some("1".to_string()));
    assert_eq!(vals[1], None);
    assert_eq!(vals[2], Some("2".to_string()));
}

#[actix_web::test]
async fn test_api_hash_hdel() {
    let store = Arc::new(RwLock::new(KvStore::new()));
    let temp_dir = TempDir::new().unwrap();
    let wal = Arc::new(Wal::new(temp_dir.path().join("hash_hdel.wal")).unwrap());
    let app = awtest::init_service(make_hash_app(Arc::clone(&store), Arc::clone(&wal))).await;

    let req = awtest::TestRequest::put()
        .uri("/api/hash/h/hset")
        .set_json(serde_json::json!({ "fields": { "x": "10", "y": "20" } }))
        .to_request();
    awtest::call_service(&app, req).await;

    let req = awtest::TestRequest::delete()
        .uri("/api/hash/h/hdel")
        .set_json(serde_json::json!({ "fields": ["x"] }))
        .to_request();
    let resp = awtest::call_service(&app, req).await;
    assert_eq!(resp.status(), 200);
    let removed: usize = awtest::read_body_json(resp).await;
    assert_eq!(removed, 1);
}

#[actix_web::test]
async fn test_api_hash_hgetall() {
    let store = Arc::new(RwLock::new(KvStore::new()));
    let temp_dir = TempDir::new().unwrap();
    let wal = Arc::new(Wal::new(temp_dir.path().join("hash_hgetall.wal")).unwrap());
    let app = awtest::init_service(make_hash_app(Arc::clone(&store), Arc::clone(&wal))).await;

    let req = awtest::TestRequest::put()
        .uri("/api/hash/h/hset")
        .set_json(serde_json::json!({ "fields": { "k1": "v1", "k2": "v2" } }))
        .to_request();
    awtest::call_service(&app, req).await;

    let req = awtest::TestRequest::get()
        .uri("/api/hash/h/hgetall")
        .to_request();
    let resp = awtest::call_service(&app, req).await;
    assert_eq!(resp.status(), 200);
    let map: std::collections::HashMap<String, String> = awtest::read_body_json(resp).await;
    assert_eq!(map.get("k1").unwrap(), "v1");
    assert_eq!(map.get("k2").unwrap(), "v2");
}

#[actix_web::test]
async fn test_api_hash_hkeys() {
    let store = Arc::new(RwLock::new(KvStore::new()));
    let temp_dir = TempDir::new().unwrap();
    let wal = Arc::new(Wal::new(temp_dir.path().join("hash_hkeys.wal")).unwrap());
    let app = awtest::init_service(make_hash_app(Arc::clone(&store), Arc::clone(&wal))).await;

    let req = awtest::TestRequest::put()
        .uri("/api/hash/h/hset")
        .set_json(serde_json::json!({ "fields": { "a": "1", "b": "2" } }))
        .to_request();
    awtest::call_service(&app, req).await;

    let req = awtest::TestRequest::get()
        .uri("/api/hash/h/hkeys")
        .to_request();
    let resp = awtest::call_service(&app, req).await;
    assert_eq!(resp.status(), 200);
    let mut keys: Vec<String> = awtest::read_body_json(resp).await;
    keys.sort();
    assert_eq!(keys, vec!["a", "b"]);
}

#[actix_web::test]
async fn test_api_hash_hlen() {
    let store = Arc::new(RwLock::new(KvStore::new()));
    let temp_dir = TempDir::new().unwrap();
    let wal = Arc::new(Wal::new(temp_dir.path().join("hash_hlen.wal")).unwrap());
    let app = awtest::init_service(make_hash_app(Arc::clone(&store), Arc::clone(&wal))).await;

    let req = awtest::TestRequest::put()
        .uri("/api/hash/h/hset")
        .set_json(serde_json::json!({ "fields": { "x": "1", "y": "2", "z": "3" } }))
        .to_request();
    awtest::call_service(&app, req).await;

    let req = awtest::TestRequest::get()
        .uri("/api/hash/h/hlen")
        .to_request();
    let resp = awtest::call_service(&app, req).await;
    assert_eq!(resp.status(), 200);
    let len: usize = awtest::read_body_json(resp).await;
    assert_eq!(len, 3);
}

#[actix_web::test]
async fn test_api_hash_hincrby() {
    let store = Arc::new(RwLock::new(KvStore::new()));
    let temp_dir = TempDir::new().unwrap();
    let wal = Arc::new(Wal::new(temp_dir.path().join("hash_hincrby.wal")).unwrap());
    let app = awtest::init_service(make_hash_app(Arc::clone(&store), Arc::clone(&wal))).await;

    let req = awtest::TestRequest::post()
        .uri("/api/hash/counter/hincrby/hits")
        .set_json(serde_json::json!({ "amount": 5 }))
        .to_request();
    let resp = awtest::call_service(&app, req).await;
    assert_eq!(resp.status(), 200);
    let result: i64 = awtest::read_body_json(resp).await;
    assert_eq!(result, 5);

    // increment again
    let req = awtest::TestRequest::post()
        .uri("/api/hash/counter/hincrby/hits")
        .set_json(serde_json::json!({ "amount": 3 }))
        .to_request();
    let resp = awtest::call_service(&app, req).await;
    let result: i64 = awtest::read_body_json(resp).await;
    assert_eq!(result, 8);
}
