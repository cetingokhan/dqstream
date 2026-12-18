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

    /// Says that lanes were taken away from the source, for example Kafka partitions that moved
    /// to another consumer of the group.
    ///
    /// What was handed over of them and not committed yet is to be forgotten: whoever reads such
    /// a lane next starts after its last committed position. So does a lane that comes back, and
    /// its records are handed over after this call. By default it does nothing, which suits a
    /// handler that keeps nothing between records.
    ///
    /// # Arguments
    ///
    /// * `lanes` - the lanes this source no longer has, or had to give up in between.
    fn revoked(&mut self, lanes: &[u32]) {
        let _ = lanes;
    }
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
    /// A source whose lanes can be taken away reports them with [`RecordHandler::revoked`],
    /// after the records it handed over before and before any it reads again. It reports each
    /// loss even if the lane is back already, in this call or, if the future is dropped first,
    /// in the next one.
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

    /// Marks, for each lane given, every record up to and including its position as processed.
    ///
    /// All the positions of a round come in one call, so that a source can store them with one
    /// request. Each lane is there once. A lane that was taken away and is not reported yet is
    /// left out of what is stored; if that is all, the call does nothing and succeeds.
    ///
    /// If it fails, the engine takes none of the positions as stored. The next call covers them,
    /// and at worst the records are read again, so a source may have stored some of them.
    ///
    /// # Arguments
    ///
    /// * `positions` - pairs of a lane and the last record of it that is done, inclusive.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if the positions cannot be stored.
    fn commit<'a>(&'a mut self, positions: &'a [(u32, u128)]) -> BoxFuture<'a, Result<(), Error>>;

    /// Runs while the engine cannot take records, because results cannot be published.
    ///
    /// A source that has to stay in touch with its server does so here, without handing out or
    /// losing records. Lanes that are taken away meanwhile are passed to `revoked`, as
    /// [`RecordHandler::revoked`] would be; what is not passed before the future is dropped is
    /// reported by the next [`Source::poll`]. The future is dropped when the engine is ready
    /// again, and resolves only if the source can no longer be used. By default it does nothing.
    ///
    /// # Arguments
    ///
    /// * `revoked` - told which lanes the source no longer has, or had to give up in between.
    fn stand_by<'a>(
        &'a mut self,
        revoked: &'a mut (dyn FnMut(&[u32]) + Send),
    ) -> BoxFuture<'a, Error> {
        let _ = revoked;
        Box::pin(std::future::pending())
    }
}
