// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Publishes test messages for the demo stack in `docker-compose.yml`.

use std::env;
use std::thread;
use std::time::Duration;

use anyhow::{Context, Result};
use jiff::Timestamp;
use rand::prelude::*;
use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
use rdkafka::util::Timeout;
use serde_json::json;
use uuid::Uuid;

/// Segments an order's customer can be in.
const CUSTOMER_SEGMENTS: [&str; 5] = ["premium", "standard", "basic", "trial", "enterprise"];
/// Currencies of the orders.
const CURRENCIES: [&str; 4] = ["USD", "EUR", "GBP", "TRY"];
/// Types of the events.
const EVENT_TYPES: [&str; 6] = [
    "page_view",
    "click",
    "purchase",
    "signup",
    "logout",
    "error",
];

/// What to publish, from the environment.
#[derive(Debug, Clone)]
struct Config {
    /// The Kafka to publish to.
    brokers: String,
    /// `orders` or `events`; decides the shape of the messages.
    topic: String,
    /// Messages per second.
    rate: f64,
    /// Messages to send; 0 for no end.
    count: u64,
    /// Share of the checked fields that are sent empty.
    null_ratio: f64,
}

impl Config {
    /// Reads `KAFKA_BROKERS` and the `PUBLISH_*` variables, with their defaults.
    fn from_env() -> Result<Self> {
        let brokers = env::var("KAFKA_BROKERS").unwrap_or_else(|_| "kafka:29092".to_string());
        let topic = env::var("PUBLISH_TOPIC").unwrap_or_else(|_| "orders".to_string());
        let rate = parse_env_f64("PUBLISH_RATE", 5.0)?;
        let count = parse_env_u64("PUBLISH_COUNT", 0)?;
        let null_ratio = parse_env_f64("PUBLISH_NULL_RATIO", 0.05)?;

        if rate <= 0.0 {
            anyhow::bail!("PUBLISH_RATE must be > 0");
        }
        if !(0.0..=1.0).contains(&null_ratio) {
            anyhow::bail!("PUBLISH_NULL_RATIO must be between 0 and 1");
        }
        if topic != "orders" && topic != "events" {
            anyhow::bail!("PUBLISH_TOPIC must be either 'orders' or 'events'");
        }

        Ok(Self {
            brokers,
            topic,
            rate,
            count,
            null_ratio,
        })
    }
}

/// The variable as a number, or `default` if it is not set.
///
/// # Arguments
///
/// * `key` - name of the environment variable.
/// * `default` - used when it is not set.
fn parse_env_f64(key: &str, default: f64) -> Result<f64> {
    match env::var(key) {
        Ok(value) => value
            .parse::<f64>()
            .with_context(|| format!("invalid {key} value: '{value}'")),
        Err(_) => Ok(default),
    }
}

/// The variable as a whole number, or `default` if it is not set.
///
/// # Arguments
///
/// * `key` - name of the environment variable.
/// * `default` - used when it is not set.
fn parse_env_u64(key: &str, default: u64) -> Result<u64> {
    match env::var(key) {
        Ok(value) => value
            .parse::<u64>()
            .with_context(|| format!("invalid {key} value: '{value}'")),
        Err(_) => Ok(default),
    }
}

/// An order and its key; `amount` and `price` are each null in about `null_ratio` of them.
///
/// # Arguments
///
/// * `rng` - source of the random values.
/// * `null_ratio` - between 0 and 1.
fn make_order_message<R: Rng + ?Sized>(rng: &mut R, null_ratio: f64) -> (String, String) {
    let amount = if rng.gen_bool(null_ratio) {
        None
    } else {
        Some((rng.gen_range(1.0_f64..5000.0_f64) * 100.0_f64).round() / 100.0_f64)
    };

    let price = if rng.gen_bool(null_ratio) {
        None
    } else {
        Some((rng.gen_range(0.5_f64..500.0_f64) * 100.0_f64).round() / 100.0_f64)
    };

    let id = Uuid::new_v4().to_string();

    let payload = json!({
        "id": id,
        "ts": Timestamp::now().to_string(),
        "payload": {
            "amount": amount,
            "price": price,
            "currency": CURRENCIES[rng.gen_range(0..CURRENCIES.len())],
            "customer_id": format!("cust_{}", rng.gen_range(1000..10_000)),
            "customer_segment": CUSTOMER_SEGMENTS[rng.gen_range(0..CUSTOMER_SEGMENTS.len())],
            "items": rng.gen_range(1..21),
        }
    });

    (id, payload.to_string())
}

/// An event and its key. The type follows the JSON, and is left out in about `null_ratio` of them.
///
/// # Arguments
///
/// * `rng` - source of the random values.
/// * `null_ratio` - between 0 and 1.
fn make_event_message<R: Rng + ?Sized>(rng: &mut R, null_ratio: f64) -> (String, String) {
    let now = Timestamp::now().as_second();

    // Inject rare far-future timestamps to make outlier checks testable.
    let ts_epoch = if rng.gen_bool(0.02) {
        now + rng.gen_range(86_400 * 365..86_400 * 365 * 10)
    } else {
        now + rng.gen_range(-300..301)
    };

    let event_type = if rng.gen_bool(null_ratio) {
        None
    } else {
        Some(EVENT_TYPES[rng.gen_range(0..EVENT_TYPES.len())])
    };

    let key = Uuid::new_v4().to_string();
    let payload = json!({
        "event": {
            "id": Uuid::new_v4().to_string(),
            "timestamp": ts_epoch,
            "user_id": format!("user_{}", rng.gen_range(10_000..100_000)),
            "session": Uuid::new_v4().to_string().chars().take(8).collect::<String>(),
        },
        "meta": {
            "source": "web",
            "version": "1.0"
        }
    })
    .to_string();

    let suffix = event_type.map_or_else(String::new, |value| format!(" event_type={value}"));

    (key, format!("{payload}{suffix}"))
}

fn main() -> Result<()> {
    let config = Config::from_env()?;

    println!("Connecting to Kafka at {}", config.brokers);

    let producer: BaseProducer = rdkafka::ClientConfig::new()
        .set("bootstrap.servers", &config.brokers)
        .set("message.timeout.ms", "5000")
        .set("acks", "all")
        .set("retries", "5")
        .set("retry.backoff.ms", "500")
        .create()
        .context("failed to create Kafka producer")?;

    let interval = Duration::from_secs_f64(1.0 / config.rate);
    let mut sent: u64 = 0;
    let mut rng = thread_rng();

    println!(
        "Publishing topic='{}' rate={} msg/s count={}",
        config.topic,
        config.rate,
        if config.count == 0 {
            "infinite".to_string()
        } else {
            config.count.to_string()
        }
    );

    loop {
        if config.count != 0 && sent >= config.count {
            break;
        }

        let (key, value) = if config.topic == "orders" {
            make_order_message(&mut rng, config.null_ratio)
        } else {
            make_event_message(&mut rng, config.null_ratio)
        };

        let record = BaseRecord::to(&config.topic).payload(&value).key(&key);

        if let Err((e, _owned)) = producer.send(record) {
            anyhow::bail!("failed to publish message: {e}");
        }

        producer.poll(Duration::from_millis(0));

        sent += 1;
        let preview = if value.len() > 120 {
            format!("{}...", &value[..120])
        } else {
            value.clone()
        };

        println!("[{sent:>6}] -> {} {preview}", config.topic);
        thread::sleep(interval);
    }

    let _ = producer.flush(Timeout::After(Duration::from_secs(10)));
    println!("Publisher stopped after sending {sent} messages");

    Ok(())
}
