// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Reading records from a stream.

use crate::{BoxFuture, Error};

/// One record, lent by a source for the duration of a call. Nothing is copied.
#[derive(Debug, Clone, Copy)]
pub struct Record<'a> {
    /// Ordered part of the stream, for example a Kafka partition.
    pub lane: u32,
    /// Position within the lane, increasing; for Kafka the offset.
    pub position: u128,
    /// Time the broker or producer gave the record, in milliseconds since the Unix epoch.
    pub timestamp_ms: Option<i64>,
    /// The record's bytes, still in the buffer of the source.
    pub payload: &'a [u8],
}

/// Receives the records of a [`Source::poll`] call, one at a time.
pub trait RecordHandler: Send {
    /// Looks at one record. The record cannot be kept after the call.
    ///
    /// # Arguments
    ///
    /// * `record` - borrowed from the source; copy what has to be kept.
    fn record(&mut self, record: Record<'_>);
}

/// Reads records from a stream.
pub trait Source: Send {
    /// Name of the topic or stream being read, as results report it.
    fn stream(&self) -> &str;

    /// Hands up to `max` records to `handler` and returns how many there were.
    ///
    /// Waits a bounded time for the first record and returns `Ok(0)` if none arrives.
    /// Records already given to the handler stay handled if the future is dropped.
    ///
    /// # Arguments
    ///
    /// * `max` - the most records to hand over in this call.
    /// * `handler` - gets each record, in the order of its lane.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Transient`] or [`Error::Permanent`] if the stream cannot be read.
    fn poll<'a>(
        &'a mut self,
        max: usize,
        handler: &'a mut dyn RecordHandler,
    ) -> BoxFuture<'a, Result<usize, Error>>;

    /// Marks every record of `lane` up to and including `position` as processed.
    ///
    /// # Arguments
    ///
    /// * `lane` - which part of the stream.
    /// * `position` - the last record that is done, inclusive.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if the position cannot be stored.
    fn commit(&mut self, lane: u32, position: u128) -> BoxFuture<'_, Result<(), Error>>;

    /// Runs while the engine cannot take records, because results cannot be published.
    ///
    /// A source that has to stay in touch with its server does so here, without handing out or
    /// losing records. The future is dropped when the engine is ready again, and resolves only
    /// if the source can no longer be used. By default it does nothing.
    fn stand_by(&mut self) -> BoxFuture<'_, Error> {
        Box::pin(std::future::pending())
    }
}
