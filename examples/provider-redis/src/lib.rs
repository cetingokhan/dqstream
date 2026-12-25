// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! A starting point for a Redis Streams provider. It is not part of the build; what is missing
//! is in the `README.md` next to it.
//!
//! One stream key is one lane. The position of a record is its entry ID, `<ms>-<seq>`, as one
//! number. The last committed ID is kept in a key of its own, so that nothing has to be
//! remembered for each entry, as `XACK` would need.

use std::{collections::VecDeque, fmt};

use dqstream_sdk::{BoxFuture, Error, Flow, Provider, Record, RecordHandler, Registry, Source};
use redis::{
    AsyncCommands as _, Client, ErrorKind, RedisError, ServerErrorKind, Value,
    aio::MultiplexedConnection,
    streams::{StreamId, StreamReadOptions, StreamReadReply},
};
use serde::Deserialize;

/// How long a poll waits for the first entry, in milliseconds. Below the 500 ms after which the
/// client gives up on an answer.
const BLOCK_MS: usize = 200;

/// Most entries read ahead.
// shortcut: entries are counted, not bytes; limit the bytes before this is used for real.
const READ_AHEAD: usize = 500;

/// The only lane: Redis keeps the order within one key.
const LANE: u32 = 0;

/// Offers the source `redis`.
#[derive(Debug, Clone, Copy)]
pub struct RedisProvider;

impl Provider for RedisProvider {
    fn name(&self) -> &'static str {
        "redis"
    }

    fn register(&self, registry: &mut Registry) -> Result<(), Error> {
        registry.add_source("redis", |settings| {
            Ok(Box::new(RedisSource::new(settings.parse()?)?))
        })
    }
}

/// Settings of a `kind: redis` source.
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
#[expect(missing_debug_implementations, reason = "the URL can hold a password")]
pub struct RedisSourceConfig {
    /// Where the server is, such as `redis://localhost:6379`.
    pub connection: String,
    /// The key of the stream.
    pub stream: String,
    /// The field of an entry that holds the JSON document.
    pub field: String,
    /// The key that the last committed entry ID is stored in. Each pipeline needs its own.
    pub position_key: String,
}

/// Reads the entries of one Redis stream.
pub struct RedisSource {
    /// Knows the address; connects when asked.
    client: Client,
    /// `None` before the first poll and after the connection broke.
    connection: Option<MultiplexedConnection>,
    /// The last entry that was read; `None` until the stored position was looked up.
    last_read: Option<u128>,
    /// Entries that were read and not taken yet. It outlives a poll that is cancelled.
    pending: VecDeque<StreamId>,
    /// The key of the stream.
    stream: String,
    /// The field that holds the document.
    field: String,
    /// The key that holds the committed position.
    position_key: String,
}

impl fmt::Debug for RedisSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RedisSource")
            .field("stream", &self.stream)
            .finish_non_exhaustive()
    }
}

impl RedisSource {
    /// Checks the settings. It does not connect; the first poll does.
    ///
    /// # Arguments
    ///
    /// * `config` - as written in the pipeline file.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] if the address is not a Redis URL, or if the position would
    /// overwrite the stream.
    pub fn new(config: RedisSourceConfig) -> Result<Self, Error> {
        if config.position_key == config.stream {
            return Err(Error::Config(
                "position_key must not be the key of the stream".into(),
            ));
        }
        // The address may hold a password, so neither it nor the reason is quoted.
        let client = Client::open(config.connection)
            .map_err(|_| Error::Config("connection is not a valid Redis URL".into()))?;
        Ok(Self {
            client,
            connection: None,
            last_read: None,
            pending: VecDeque::new(),
            stream: config.stream,
            field: config.field,
            position_key: config.position_key,
        })
    }

    /// The open connection, or a new one.
    async fn connection(&mut self) -> Result<MultiplexedConnection, RedisError> {
        if let Some(connection) = &self.connection {
            return Ok(connection.clone());
        }
        let connection = self.client.get_multiplexed_async_connection().await?;
        Ok(self.connection.insert(connection).clone())
    }

    /// Reads the next entries into `pending`, and waits up to [`BLOCK_MS`] if there are none.
    ///
    /// Safe to cancel: `XREAD` changes nothing on the server, and `last_read` moves only together
    /// with `pending`.
    async fn read(&mut self) -> Result<(), Error> {
        let mut connection = self.connection().await.map_err(|e| self.failed(&e))?;
        let after = if let Some(last_read) = self.last_read {
            last_read
        } else {
            let stored: Option<String> = connection
                .get(&self.position_key)
                .await
                .map_err(|e| self.failed(&e))?;
            let committed = stored.map_or(Ok(0), |id| position(&id))?;
            *self.last_read.insert(committed)
        };
        let options = StreamReadOptions::default()
            .count(READ_AHEAD)
            .block(BLOCK_MS);
        let reply: Option<StreamReadReply> = connection
            .xread_options(&[&self.stream], &[entry_id(after)], &options)
            .await
            .map_err(|e| self.failed(&e))?;
        // One key was asked for, so there is one at most.
        let Some(key) = reply.and_then(|mut reply| reply.keys.pop()) else {
            return Ok(());
        };
        if let Some(last) = key.ids.last() {
            self.last_read = Some(position(&last.id)?);
            self.pending.extend(key.ids);
        }
        Ok(())
    }

    /// Says whether trying again may help, and forgets a connection that broke.
    ///
    /// # Arguments
    ///
    /// * `error` - what the client reported.
    fn failed(&mut self, error: &RedisError) -> Error {
        if error.is_unrecoverable_error() || error.is_io_error() {
            self.connection = None;
        }
        // The kind only: the text of a server's answer can quote what it was sent.
        let message = format!("redis stream '{}': {:?}", self.stream, error.kind());
        match error.kind() {
            ErrorKind::AuthenticationFailed
            | ErrorKind::InvalidClientConfig
            | ErrorKind::UnexpectedReturnType
            // Such as `WRONGTYPE`: the key is not a stream.
            | ErrorKind::Extension
            | ErrorKind::Server(ServerErrorKind::NoPerm | ServerErrorKind::ResponseError) => {
                Error::Permanent(message)
            }
            _ => Error::Transient(message),
        }
    }
}

impl Source for RedisSource {
    fn stream(&self) -> &str {
        &self.stream
    }

    fn poll<'a>(
        &'a mut self,
        max: usize,
        handler: &'a mut dyn RecordHandler,
    ) -> BoxFuture<'a, Result<usize, Error>> {
        Box::pin(async move {
            if self.pending.is_empty() {
                self.read().await?;
            }
            let mut count = 0;
            while count < max
                && let Some(entry) = self.pending.front()
            {
                let position = position(&entry.id)?;
                // Without the field there is no valid JSON either, so the entry is counted as
                // malformed and does not pass unseen.
                let payload = match entry.map.get(&self.field) {
                    Some(Value::BulkString(bytes)) => bytes.as_slice(),
                    _ => &[],
                };
                let record = Record::new(LANE, position, Some(payload))
                    .with_timestamp_ms(i64::try_from(position >> 64).ok());
                if handler.record(record) == Flow::Stop {
                    // Still at the front, so the next poll hands it over first.
                    break;
                }
                self.pending.pop_front();
                count += 1;
            }
            Ok(count)
        })
    }

    fn commit<'a>(&'a mut self, positions: &'a [(u32, u128)]) -> BoxFuture<'a, Result<(), Error>> {
        Box::pin(async move {
            // There is one lane, so there is one position at most.
            let Some((_, position)) = positions.first() else {
                return Ok(());
            };
            let mut connection = self.connection().await.map_err(|e| self.failed(&e))?;
            connection
                .set::<_, _, ()>(&self.position_key, entry_id(*position))
                .await
                .map_err(|e| self.failed(&e))
        })
    }
}

/// An entry ID, `<ms>-<seq>`, as one number that grows in the same order.
///
/// # Arguments
///
/// * `id` - as Redis writes it.
///
/// # Errors
///
/// Returns [`Error::Permanent`] if it is not an entry ID.
fn position(id: &str) -> Result<u128, Error> {
    id.split_once('-')
        .and_then(|(ms, seq)| Some((ms.parse::<u64>().ok()?, seq.parse::<u64>().ok()?)))
        .map(|(ms, seq)| (u128::from(ms) << 64) | u128::from(seq))
        .ok_or_else(|| Error::Permanent(format!("'{id}' is not the ID of a stream entry")))
}

/// The entry ID of a position, the reverse of [`position`].
///
/// # Arguments
///
/// * `position` - of a record.
fn entry_id(position: u128) -> String {
    format!("{}-{}", position >> 64, position & u128::from(u64::MAX))
}

#[cfg(test)]
mod tests {
    use super::{entry_id, position};

    #[test]
    fn entry_ids_keep_their_order_as_positions() {
        let ids = ["0-0", "0-1", "1-0", "1-18446744073709551615", "2-0"];
        let positions = ids.map(|id| position(id).expect("an entry ID"));
        assert!(positions.is_sorted());
        assert_eq!(positions.map(entry_id), ids);
        assert!(position("12").is_err());
    }
}
