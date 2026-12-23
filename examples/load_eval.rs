//! Load evaluation harness. Gates come from evals/thresholds.json; exits 1 on any failed gate.
//!
//! Environment overrides:
//!   KV_EVAL_URL             base URL (default http://127.0.0.1:8080)
//!   KV_EVAL_API_KEY         sent as x-api-key when set
//!   KV_EVAL_THRESHOLDS      thresholds file (default evals/thresholds.json)
//!   KV_EVAL_CLIENTS         comma-separated client counts (default from file)
//!   KV_EVAL_DURATION_SECS   measured window per level (default from file)
//!   KV_EVAL_WARMUP_SECS     warm-up per level, not measured (default from file)
//!   KV_EVAL_ENFORCE_LATENCY set to false to skip the p99 gate on noisy runners
//!
//! The target server must run with KV_RATE_LIMIT_ENABLED=false or a high
//! KV_RATE_LIMIT_PER_SECOND, because all clients share one source IP.

use reqwest::blocking::Client;
use reqwest::StatusCode;
use serde::Deserialize;
use serde_json::{json, Value};
use std::time::{Duration, Instant};

const KEYSPACE: usize = 10_000;
const COUNTERS: usize = 100;

#[derive(Deserialize)]
struct ThresholdFile {
    load: LoadGates,
}

#[derive(Deserialize)]
struct LoadGates {
    error_rate_max: f64,
    get_set_p99_ms_max: f64,
    warmup_secs: u64,
    duration_secs: u64,
    clients: Vec<usize>,
    payload_bytes: Vec<usize>,
    mix: Mix,
}

#[derive(Deserialize)]
struct Mix {
    get: f64,
    set: f64,
    atomic: f64,
}

#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Get,
    Set,
    Atomic,
}

#[derive(Default)]
struct Totals {
    ops: u64,
    errors: u64,
    rate_limited: u64,
    latencies_us: Vec<u64>,
}

impl Totals {
    fn merge(&mut self, other: Totals) {
        self.ops += other.ops;
        self.errors += other.errors;
        self.rate_limited += other.rate_limited;
        self.latencies_us.extend(other.latencies_us);
    }
}

struct Rng(u64);

impl Rng {
    fn seeded(id: u64) -> Self {
        Rng(0x9E37_79B9_7F4A_7C15 ^ id.wrapping_add(1).wrapping_mul(0xD1B5_4A32_D192_ED03))
    }

    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    fn unit(&mut self) -> f64 {
        (self.next_u64() >> 11) as f64 / (1u64 << 53) as f64
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next_u64() % n as u64) as usize
    }
}

struct Run<'a> {
    client: &'a Client,
    base: &'a str,
    api_key: Option<&'a str>,
    gates: &'a LoadGates,
    measure_start: Instant,
    end: Instant,
}

fn fail(message: &str) -> ! {
    eprintln!("load_eval: {message}");
    std::process::exit(2)
}

fn env_string(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.trim().is_empty())
}

fn env_u64(name: &str) -> Option<u64> {
    env_string(name).map(|v| {
        v.trim()
            .parse()
            .unwrap_or_else(|_| fail(&format!("{name} must be an integer")))
    })
}

fn worker(run: &Run, id: usize) -> Totals {
    let mut rng = Rng::seeded(id as u64);
    let mut totals = Totals::default();
    let mix = &run.gates.mix;

    while Instant::now() < run.end {
        let roll = rng.unit();
        let kind = if roll < mix.get {
            Kind::Get
        } else if roll < mix.get + mix.set {
            Kind::Set
        } else {
            Kind::Atomic
        };

        let request = match kind {
            Kind::Get => run.client.get(format!(
                "{}/api/keys/eval:{}",
                run.base,
                rng.below(KEYSPACE)
            )),
            Kind::Set => {
                let size = run.gates.payload_bytes[rng.below(run.gates.payload_bytes.len())];
                run.client
                    .put(format!(
                        "{}/api/keys/eval:{}",
                        run.base,
                        rng.below(KEYSPACE)
                    ))
                    .json(&json!({ "value": "x".repeat(size) }))
            }
            Kind::Atomic => run.client.post(format!(
                "{}/api/incr/eval:counter:{}",
                run.base,
                rng.below(COUNTERS)
            )),
        };
        let request = match run.api_key {
            Some(key) => request.header("x-api-key", key),
            None => request,
        };

        let started = Instant::now();
        let outcome = request.send().map(|response| {
            let status = response.status();
            let _ = response.bytes();
            status
        });
        let elapsed_us = started.elapsed().as_micros() as u64;

        if Instant::now() < run.measure_start {
            continue;
        }
        totals.ops += 1;

        let failed = match &outcome {
            Err(_) => true,
            Ok(status) => {
                if *status == StatusCode::TOO_MANY_REQUESTS {
                    totals.rate_limited += 1;
                }
                let expected_miss = kind == Kind::Get && *status == StatusCode::NOT_FOUND;
                status.is_server_error() || (status.is_client_error() && !expected_miss)
            }
        };

        if failed {
            totals.errors += 1;
        } else if kind != Kind::Atomic {
            totals.latencies_us.push(elapsed_us);
        }
    }
    totals
}

fn run_level(
    base: &str,
    api_key: Option<&str>,
    clients: usize,
    gates: &LoadGates,
    warmup: Duration,
    measure: Duration,
) -> Totals {
    let client = Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap_or_else(|e| fail(&format!("cannot build HTTP client: {e}")));
    let measure_start = Instant::now() + warmup;
    let run = Run {
        client: &client,
        base,
        api_key,
        gates,
        measure_start,
        end: measure_start + measure,
    };
    let run = &run;

    std::thread::scope(|scope| {
        let handles: Vec<_> = (0..clients)
            .map(|id| scope.spawn(move || worker(run, id)))
            .collect();
        handles
            .into_iter()
            .fold(Totals::default(), |mut acc, handle| {
                let part = handle
                    .join()
                    .unwrap_or_else(|_| fail("worker thread panicked"));
                acc.merge(part);
                acc
            })
    })
}

fn percentile_ms(sorted_us: &[u64], quantile: f64) -> f64 {
    if sorted_us.is_empty() {
        return f64::NAN;
    }
    let rank = (quantile * sorted_us.len() as f64).ceil() as usize;
    sorted_us[rank.clamp(1, sorted_us.len()) - 1] as f64 / 1000.0
}

fn report(
    clients: usize,
    measured: Duration,
    mut totals: Totals,
    gates: &LoadGates,
    enforce_latency: bool,
) -> Value {
    totals.latencies_us.sort_unstable();
    let error_rate = if totals.ops == 0 {
        1.0
    } else {
        totals.errors as f64 / totals.ops as f64
    };
    let p99 = percentile_ms(&totals.latencies_us, 0.99);
    let error_gate = totals.ops > 0 && error_rate < gates.error_rate_max;
    let latency_gate =
        !enforce_latency || (!totals.latencies_us.is_empty() && p99 < gates.get_set_p99_ms_max);

    json!({
        "clients": clients,
        "measured_secs": measured.as_secs(),
        "ops": totals.ops,
        "throughput_ops_per_sec": totals.ops as f64 / measured.as_secs_f64(),
        "errors": totals.errors,
        "rate_limited": totals.rate_limited,
        "error_rate": error_rate,
        "get_set_latency_ms": {
            "samples": totals.latencies_us.len(),
            "p50": percentile_ms(&totals.latencies_us, 0.50),
            "p95": percentile_ms(&totals.latencies_us, 0.95),
            "p99": p99,
        },
        "gates": {
            "error_rate_below_max": error_gate,
            "get_set_p99_below_max": latency_gate,
            "latency_gate_enforced": enforce_latency,
        },
        "pass": error_gate && latency_gate,
    })
}

fn main() {
    let path = env_string("KV_EVAL_THRESHOLDS").unwrap_or_else(|| "evals/thresholds.json".into());
    let raw = std::fs::read_to_string(&path)
        .unwrap_or_else(|e| fail(&format!("cannot read {path}: {e}")));
    let file: ThresholdFile =
        serde_json::from_str(&raw).unwrap_or_else(|e| fail(&format!("invalid {path}: {e}")));
    let gates = file.load;

    let mix_sum = gates.mix.get + gates.mix.set + gates.mix.atomic;
    if (mix_sum - 1.0).abs() > 1e-6 {
        fail("load.mix must sum to 1.0");
    }
    if gates.payload_bytes.is_empty() || gates.clients.is_empty() {
        fail("load.payload_bytes and load.clients must not be empty");
    }

    let base = env_string("KV_EVAL_URL").unwrap_or_else(|| "http://127.0.0.1:8080".into());
    let api_key = env_string("KV_EVAL_API_KEY");
    let clients: Vec<usize> = match env_string("KV_EVAL_CLIENTS") {
        Some(list) => list
            .split(',')
            .map(|s| {
                s.trim()
                    .parse()
                    .unwrap_or_else(|_| fail("KV_EVAL_CLIENTS must be comma-separated integers"))
            })
            .collect(),
        None => gates.clients.clone(),
    };
    let measure =
        Duration::from_secs(env_u64("KV_EVAL_DURATION_SECS").unwrap_or(gates.duration_secs));
    let warmup = Duration::from_secs(env_u64("KV_EVAL_WARMUP_SECS").unwrap_or(gates.warmup_secs));
    let enforce_latency = env_string("KV_EVAL_ENFORCE_LATENCY")
        .map(|v| v != "false")
        .unwrap_or(true);

    let mut all_pass = true;
    let mut levels = Vec::new();
    for count in clients {
        let totals = run_level(&base, api_key.as_deref(), count, &gates, warmup, measure);
        let summary = report(count, measure, totals, &gates, enforce_latency);
        all_pass &= summary["pass"].as_bool().unwrap_or(false);
        levels.push(summary);
    }

    let output = json!({ "levels": levels, "pass": all_pass });
    println!(
        "{}",
        serde_json::to_string_pretty(&output).unwrap_or_else(|_| "{}".into())
    );
    if !all_pass {
        std::process::exit(1);
    }
}
