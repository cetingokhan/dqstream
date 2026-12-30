// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Reading records from a stream.

use std::{fmt, num::NonZeroUsize};

use crate::{BoxFuture, Error};

/// The headers of one record, read only when somebody asks, so that they cost nothing otherwise.
pub trait Headers {
    /// The value of the last header called `name`; `None` if there is none, or it has no value.
    ///
    /// # Arguments
    ///
    /// * `name` - the name, compared byte by byte.
    fn last(&self, name: &str) -> Option<&[u8]>;
}

/// One record, lent by a source for the duration of a call. Nothing is copied.
///
/// A source builds it with [`Record::new`], so that it can gain fields without breaking a source.
#[derive(Clone, Copy)]
#[non_exhaustive]
pub struct Record<'a> {
    /// Ordered part of the stream, for example a Kafka partition.
    pub lane: u32,
    /// Position within the lane, increasing; for Kafka the offset.
    pub position: u128,
    /// Time the broker or producer gave the record, in milliseconds since the Unix epoch.
    pub timestamp_ms: Option<i64>,
    /// The record's bytes, still in the buffer of the source. `None` if the record has no
    /// payload at all, as a deletion in a compacted Kafka topic, which is not an empty one.
    pub payload: Option<&'a [u8]>,
    /// The record's headers; `None` if the stream has no such thing.
    pub headers: Option<&'a dyn Headers>,
}

impl<'a> Record<'a> {
    /// A record without a time and without headers.
    ///
    /// # Arguments
    ///
    /// * `lane` - ordered part of the stream.
    /// * `position` - position within the lane.
    /// * `payload` - the record's bytes; `None` if it has no payload at all.
    #[must_use]
    pub fn new(lane: u32, position: u128, payload: Option<&'a [u8]>) -> Self {
        Self {
            lane,
            position,
            timestamp_ms: None,
            payload,
            headers: None,
        }
    }

    /// The record with the time the broker or producer gave it.
    ///
    /// # Arguments
    ///
    /// * `timestamp_ms` - milliseconds since the Unix epoch; `None` if it has no time.
    #[must_use]
    pub fn with_timestamp_ms(mut self, timestamp_ms: Option<i64>) -> Self {
        self.timestamp_ms = timestamp_ms;
        self
    }

    /// The record with its headers.
    ///
    /// # Arguments
    ///
    /// * `headers` - looked into only if somebody asks for one.
    #[must_use]
    pub fn with_headers(mut self, headers: &'a dyn Headers) -> Self {
        self.headers = Some(headers);
        self
    }
}

/// The payload may be confidential, so only its length is printed.
impl fmt::Debug for Record<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Record")
            .field("lane", &self.lane)
            .field("position", &self.position)
            .field("timestamp_ms", &self.timestamp_ms)
            .field("payload_bytes", &self.payload.map(<[u8]>::len))
            .finish_non_exhaustive()
    }
}

/// Whether a source goes on after a record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use = "a source has to keep a record that was not taken"]
pub enum Flow {
    /// The record was taken. The next one may follow.
    Continue,
    /// The record was **not** taken, and the handler can take no other now. The source keeps
    /// it, ends the poll without counting it, and hands it over first in the next poll.
    Stop,
}

/// Receives the records of a [`Source::poll`] call, one at a time.
pub trait RecordHandler: Send {
    /// Looks at one record and says whether it was taken. The record cannot be kept after the
    /// call.
    ///
    /// # Arguments
    ///
    /// * `record` - borrowed from the source; copy what has to be kept.
    fn record(&mut self, record: Record<'_>) -> Flow;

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
    /// Files this writes to. The engine refuses to start two pipelines, or two parts of one,
    /// that would write the same file. It compares resolved paths: it does not see hard links, and on
    /// a file system that ignores case, not two spellings of a file that does not exist yet. Include files written on
    /// the way, such as a temporary one that is renamed over the target. None by default.
    fn writes(&self) -> Vec<std::path::PathBuf> {
        Vec::new()
    }

    /// Names exactly what is read, such as a resolved path, or brokers and topic. The engine refuses
    /// a sink of the same pipeline and kind that gives the same text from
    /// [`Output::writes_to`](crate::Output::writes_to), since it would read its own results. `None`,
    /// the default, if it does not say.
    fn reads_from(&self) -> Option<String> {
        None
    }

    /// Name of the topic or stream being read, as results report it.
    fn stream(&self) -> &str;

    /// Prepares the source to be one of `workers` that read the stream together, each a source
    /// built from the same settings and read at the same time as the others.
    ///
    /// The engine calls it once on each of them, before the first [`Source::poll`], and only if
    /// there are several. A source that accepts promises that a lane belongs to one of them at a
    /// time, so that together they hand over what one alone would, and that none of them stays
    /// without a lane while another has several. [`Source::memory_bound`] then answers for this one
    /// and the lanes it reads. By default it refuses, which is right for a source that would read
    /// the whole stream each time.
    ///
    /// # Arguments
    ///
    /// * `workers` - how many sources share the stream, this one included.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] if the stream cannot be shared, or if it is being read already,
    /// and another error if preparing the source fails. The source is not used after an error.
    fn share(&mut self, workers: NonZeroUsize) -> Result<(), Error> {
        let _ = workers;
        Err(Error::Config(
            "several workers cannot share this source: each would read the whole stream".into(),
        ))
    }

    /// The most memory the source holds, in bytes, while it reads `lanes` lanes, as far as its
    /// settings decide it: what it reads ahead, not what a single record takes. `None`, the
    /// default, if it does not say. It is added up for the memory budget and enforces nothing.
    ///
    /// # Arguments
    ///
    /// * `lanes` - how many lanes are read, at least 1.
    fn memory_bound(&self, lanes: usize) -> Option<usize> {
        let _ = lanes;
        None
    }

    /// Hands up to `max` records to `handler` and returns how many there were.
    ///
    /// Waits a bounded time for the first record and returns `Ok(0)` if none arrives.
    /// Records already given to the handler stay handled if the future is dropped.
    ///
    /// If the handler answers [`Flow::Stop`], the call ends at once, with the number of records
    /// that were taken before, which may be 0. The record that was not taken is handed over
    /// first by the next call, the same as before, unless its lane is taken away until then.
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

    /// Runs while the engine cannot take records, because results cannot be published or the
    /// state cannot be saved.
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

#[cfg(test)]
mod tests {
    use super::Record;

    #[test]
    fn does_not_print_the_payload() {
        let record = Record::new(1, 2, Some(b"hunter2"));
        let printed = format!("{record:?}");
        assert!(printed.contains("payload_bytes: Some(7)"), "{printed}");
        assert!(!printed.contains("104"), "{printed}");
    }
}
