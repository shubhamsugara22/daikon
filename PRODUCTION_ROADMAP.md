# Production Readiness Roadmap

**Assessment date:** 2026-12-21
**Verdict:** NOT READY for public or high-availability production deployment.

## Current Evidence

Fresh local checks passed:

- `cargo fmt -- --check`
- `cargo clippy --all-targets -- -D warnings`
- `cargo build --release --bin server`
- `cargo test --tests --quiet`
  - 40 library tests passed
  - 41 API tests passed
  - 69 KV integration tests passed
  - 6 replication integration tests passed

Container and external-environment verification was not completed:

- Docker/Docker Compose is unavailable on the current machine.
- The container image has not been built or started in this environment.
- No load test, multi-node failover test, certificate handshake test, or disaster-recovery rehearsal has been completed.

## P0: Required Before Pilot

1. Make Docker available in CI and locally.
2. Add `docker compose config` validation to CI.
3. Build and run the image in CI.
4. Smoke test HTTP and HTTPS readiness endpoints in the container.
5. Replace Docker liveness checks with `/api/health/ready` and validate the dynamic `KV_BIND` port.
6. Add TLS/mTLS certificate mount coverage to Compose.
7. Add container secrets handling guidance and verify secrets are never written to logs or image layers.
8. Add an image vulnerability scan and SBOM step.
9. Run SIGTERM/SIGINT shutdown tests and verify the store file and WAL survive restart.
10. Add a real master/replica rolling-rotation and failover test.

Status: container readiness semantics and Clippy blockers are fixed; Docker execution and the remaining P0 checks remain open.

## P1: Required Before Broad Production Use

1. Add a JSON structured logging format with request IDs and redaction.
2. Add replicated-state consistency checks and replica lag alerts.
3. Add automated PITR snapshot export and restoration verification.
4. Add backup encryption verification and key-retirement runbooks.
5. Add OpenAPI documentation and contract tests for all public endpoints.
6. Add testcoverage reporting and a documented minimum threshold.
7. Add distributed-load and soak tests.
8. Add an emergency stop/maintenance endpoint or lifecycle control.

## P2: Operational Hardening

1. Add Grafana dashboards and alert rules.
2. Add tracing context propagation across replication calls.
3. Add connection and request-saturation dashboards.
4. Publish release manifests and immutable image tags.
5. Add rolling deployment and capacity-planning documentation.

## Test and Acceptance Parameters

### Functional Gates

- `cargo fmt -- --check`: pass
- `cargo clippy --all-targets -- -D warnings`: pass
- `cargo test --tests --quiet`: pass
- `cargo build --release --bin server`: pass
- `docker compose config`: pass
- Container starts with required secrets and named volumes
- `/api/health/live` returns HTTP 200
- `/api/health/ready` returns 200 ready and 503 starting/shutting_down
- Every response includes `X-Request-ID`

### Security Gates

- API key required in deployed environments
- At-rest encryption key present for production data
- TLS or mTLS enabled for external traffic
- No secrets in logs, test output, image labels, or source control
- Container vulnerability scan: no critical findings; high findings require documented exception
- Replication secret rotation: active and previous secrets accept only during overlap window
- TLS client certificate not signed by `KV_TLS_CLIENT_CA`: handshake rejected

### Load Gates

Run against target hardware, with WAL enabled and at-rest encryption enabled:

- Warm-up: 2 minutes
- Workloads: 10, 50, and 100 concurrent clients
- Duration: 15 minutes per concurrency level
- Mixed workload: 70% GET, 20% SET, 10% atomic/hash/list operations
- Payload sizes: 128 bytes, 1 KB, 10 KB
- Record throughput, p50/p95/p99 latency, error rate, CPU, memory, disk, and eviction count

Suggested pilot thresholds until workload-specific baselines exist:

- Error rate: below 0.1%
- Successful SET/GET p99 latency: below 20 ms in the deployment region
- Memory: below 80% of container limit
- CPU: below 80% sustained
- No request hangs and no unhandled 5xx responses
- WAL and snapshot writes remain below the configured disk free-space threshold

### Reliability and Recovery Gates

- Kill the process with SIGKILL and restart: WAL replay restores all acknowledged writes
- Stop with SIGTERM and wait: shutdown completes within `KV_SHUTDOWN_TIMEOUT_SECS`
- Snapshot restore: 100% of test keys and TTL behavior match the saved state
- RPO target: at most 60 seconds of acknowledged writes lost by default or a shorter agreed interval
- RTO target: service recovers and readiness becomes 200 within 15 minutes
- Master failure: replica promotion or controlled failover remains correct
- Replica reconnect: existing/old secret overlap is accepted only during the documented rotation window

## Controlled Launch Procedure

1. Generate and secure `KV_API_KEY`, `KV_AT_REST_KEY`, and `KV_REPLICATION_SECRET`.
2. Mount persistent data and snapshot volumes outside the container filesystem.
3. Configure TLS or mTLS and mount certificates read-only.
4. Set memory limits and capacity values below the host limit.
5. Start the container and wait for `/api/health/ready` to return 200.
6. Run a write/read, snapshot, key-rotation, and WAL-replay smoke test.
7. Register `/api/health/ready` with the load balancer; use `/api/health/live` only for process liveness.
8. Verify `/api/metrics` in the monitoring system.
9. Exercise one SIGTERM shutdown and restart before accepting traffic.
10. Hold a rollback/cutback state and prove snapshot recovery before opening traffic.
