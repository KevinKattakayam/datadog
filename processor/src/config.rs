// Configuration loaded from environment variables.

use crate::kafka_security::KafkaSecurity;
use std::env;

#[derive(Clone)]
pub struct Config {
    // Kafka
    pub kafka_brokers: String,
    pub kafka_topic_raw: String,
    pub kafka_topic_alerts: String,
    pub kafka_topic_dlq: String,
    pub kafka_consumer_group: String,
    pub kafka_auto_offset_reset: String,
    pub kafka_security: KafkaSecurity,
    /// Optional broker-incarnation token; required by the strict M1B rollout.
    pub expected_topic_generation: Option<String>,

    // ClickHouse
    pub clickhouse_url: String,
    pub clickhouse_user: String,
    pub clickhouse_password: String,

    // Processor
    pub metrics_port: u16,
    pub batch_size: usize,
    pub adaptive: Option<crate::adaptive::Limits>,
    pub batch_max_bytes: usize,
    pub flush_interval_ms: u64,

    // Anomaly detection
    pub ewma_alpha: f64,
    pub zscore_window: usize,
    pub anomaly_threshold: f64,
    pub detector_capacity: usize,

    // Write retry
    pub max_write_attempts: u32,
    pub clickhouse_timeout_ms: u64,
    /// Experimental M1B dual-write. Requires the additive ledger migration.
    pub event_ledger_v2: bool,
}

impl Config {
    pub fn from_env() -> Self {
        let offset_reset = env_or("KAFKA_AUTO_OFFSET_RESET", "earliest");
        let offset_reset = match offset_reset.as_str() {
            "earliest" | "latest" | "error" => offset_reset,
            _ => "earliest".to_string(),
        };
        let alpha = env_or("PROCESSOR_EWMA_ALPHA", "0.3")
            .parse::<f64>()
            .unwrap_or(0.3);
        let threshold = env_or("PROCESSOR_ANOMALY_THRESHOLD", "3.0")
            .parse::<f64>()
            .unwrap_or(3.0);
        let kafka_security = KafkaSecurity::from_env().unwrap_or_else(|e| panic!("{e}"));
        let event_ledger_v2 = match env_or("PROCESSOR_EVENT_LEDGER_V2", "false").as_str() {
            "true" => true,
            "false" => false,
            _ => panic!("PROCESSOR_EVENT_LEDGER_V2 must be true or false"),
        };
        assert!(
            !event_ledger_v2 || kafka_security.authenticated(),
            "V2 ledger requires authenticated Kafka"
        );
        assert!(
            !event_ledger_v2
                || env::var("PROCESSOR_TRUSTED_WRITER_ACL_VERIFIED").as_deref() == Ok("true"),
            "V2 ledger requires operator verification of the raw-topic writer ACL"
        );
        let batch_size = parse_or("PROCESSOR_BATCH_SIZE", 1000usize).clamp(1, 100_000);
        let adaptive = match env_or("PROCESSOR_BATCH_POLICY", "fixed").as_str() {
            "fixed" => None,
            "adaptive" => Some(
                crate::adaptive::Limits {
                    min: strict("PROCESSOR_ADAPTIVE_MIN_RECORDS", 32),
                    initial: strict("PROCESSOR_ADAPTIVE_INITIAL_RECORDS", 128),
                    max: strict("PROCESSOR_ADAPTIVE_MAX_RECORDS", batch_size),
                    rss_low: strict("PROCESSOR_ADAPTIVE_RSS_LOW_BYTES", 160 * 1024 * 1024),
                    rss_high: strict("PROCESSOR_ADAPTIVE_RSS_HIGH_BYTES", 220 * 1024 * 1024),
                }
                .validate(batch_size)
                .unwrap_or_else(|error| panic!("{error}")),
            ),
            _ => panic!("PROCESSOR_BATCH_POLICY must be fixed or adaptive"),
        };
        Config {
            kafka_brokers: env_or("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            kafka_topic_raw: env_or("KAFKA_TOPIC_RAW", "metrics.raw"),
            kafka_topic_alerts: env_or("KAFKA_TOPIC_ALERTS", "alerts.fired"),
            kafka_topic_dlq: env_or("KAFKA_TOPIC_DLQ", "metrics.dlq"),
            kafka_consumer_group: env_or("KAFKA_CONSUMER_GROUP", "processor-group"),
            kafka_auto_offset_reset: offset_reset,
            kafka_security,
            expected_topic_generation: env::var("PROCESSOR_EXPECTED_TOPIC_GENERATION")
                .ok()
                .filter(|v| !v.is_empty())
                .map(|value| {
                    assert!(
                        value.starts_with("kafka-id:")
                            && value.len() == 41
                            && value[9..].bytes().all(|b| b.is_ascii_hexdigit()),
                        "PROCESSOR_EXPECTED_TOPIC_GENERATION must be a broker topic ID"
                    );
                    value
                }),
            clickhouse_url: env_or("CLICKHOUSE_URL", "http://localhost:8123"),
            clickhouse_user: env_or("CLICKHOUSE_USER", "default"),
            clickhouse_password: clickhouse_password(),
            metrics_port: parse_or("PROCESSOR_METRICS_PORT", 9091u16).max(1),
            batch_size,
            adaptive,
            batch_max_bytes: parse_or("PROCESSOR_BATCH_MAX_BYTES", 8_388_608usize)
                .clamp(65_536, 67_108_864),
            flush_interval_ms: parse_or("PROCESSOR_FLUSH_INTERVAL_MS", 500u64).clamp(50, 60_000),
            ewma_alpha: if alpha.is_finite() {
                alpha.clamp(0.01, 0.99)
            } else {
                0.3
            },
            zscore_window: parse_or("PROCESSOR_ZSCORE_WINDOW", 300usize).clamp(10, 100_000),
            anomaly_threshold: if threshold.is_finite() {
                threshold.clamp(0.1, 100.0)
            } else {
                3.0
            },
            detector_capacity: parse_or("PROCESSOR_DETECTOR_CAPACITY", 100_000usize)
                .clamp(1000, 1_000_000),
            max_write_attempts: parse_or("PROCESSOR_MAX_WRITE_ATTEMPTS", 5u32).clamp(1, 20),
            clickhouse_timeout_ms: parse_or("PROCESSOR_CLICKHOUSE_TIMEOUT_MS", 30_000u64)
                .clamp(1_000, 300_000),
            event_ledger_v2,
        }
    }
}

fn env_or(key: &str, default: &str) -> String {
    env::var(key).unwrap_or_else(|_| default.to_string())
}

fn parse_or<T: std::str::FromStr>(key: &str, default: T) -> T {
    env::var(key)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

fn strict<T: std::str::FromStr>(key: &str, default: T) -> T {
    match env::var(key) {
        Ok(value) => value.parse().unwrap_or_else(|_| panic!("invalid {key}")),
        Err(env::VarError::NotPresent) => default,
        Err(_) => panic!("invalid {key}"),
    }
}

fn clickhouse_password() -> String {
    let inline = env::var_os("CLICKHOUSE_PASSWORD");
    match env::var_os("CLICKHOUSE_PASSWORD_FILE") {
        None => inline.map_or_else(String::new, |value| {
            value
                .into_string()
                .unwrap_or_else(|_| panic!("CLICKHOUSE_PASSWORD must be UTF-8"))
        }),
        Some(path) => {
            use std::io::Read;
            assert!(
                inline.is_none(),
                "configure only one ClickHouse password source"
            );
            let file = std::fs::File::open(path).expect("cannot open ClickHouse password file");
            let mut value = String::new();
            file.take(4097)
                .read_to_string(&mut value)
                .expect("cannot read ClickHouse password file");
            let password = value.trim_end_matches(['\n', '\r']);
            assert!(
                !password.is_empty() && value.len() <= 4096 && !password.contains(['\n', '\r']),
                "invalid ClickHouse password file"
            );
            password.to_owned()
        }
    }
}
