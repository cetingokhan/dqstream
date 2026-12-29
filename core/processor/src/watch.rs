// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Compares the keys of an object with a list while the record is parsed.
//!
//! Records of one producer nearly always have their keys in the same order. So each key is first
//! compared with the one that followed the previous key last time, and looked up in a table only
//! if it is another. See `docs/design/schema-checks.md` for the measurements behind this.

use std::{
    collections::HashMap,
    hash::{BuildHasherDefault, Hasher},
    ops::Range,
};

use dqstream_sdk::{Error, ObjectKeys};

/// Most names of unexpected keys that are kept of one record.
const MAX_NAMES: usize = 32;

/// Longest name with escapes that is copied, in bytes. The memory for the copies stays, so a record
/// must not decide how much it is.
const MAX_COPIED_BYTES: usize = 256;

/// The bit of a key that is not in the list.
const UNLISTED: u32 = u32::MAX;

/// A cheap hash for the names of the configuration. Such a hash is open to chosen keys, but
/// whoever writes the records only looks names up and cannot add one.
#[derive(Debug, Default, Clone, Copy)]
struct NameHasher(u64);

/// Multiplies to 128 bits and folds the halves into one.
///
/// # Arguments
///
/// * `a` - one of the numbers.
/// * `b` - the other.
#[inline]
#[expect(clippy::cast_possible_truncation, reason = "both halves are used")]
fn mix(a: u64, b: u64) -> u64 {
    let product = u128::from(a) * u128::from(b);
    product as u64 ^ (product >> 64) as u64
}

impl Hasher for NameHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        const ODD: u64 = 0x9E37_79B9_7F4A_7C15;
        let mut hash = mix(self.0 ^ bytes.len() as u64 ^ ODD, ODD);
        if let Some(last) = bytes.last_chunk::<8>() {
            for word in bytes[..bytes.len() - 1].as_chunks::<8>().0 {
                hash = mix(hash ^ u64::from_le_bytes(*word), ODD);
            }
            hash = mix(hash ^ u64::from_le_bytes(*last), ODD);
        } else {
            let short = bytes
                .iter()
                .fold(0, |word, &byte| word << 8 | u64::from(byte));
            hash = mix(hash ^ short, ODD);
        }
        self.0 = hash;
    }

    /// `str` ends with a byte of its own, which adds nothing here: the length is in the hash.
    fn write_u8(&mut self, _: u8) {}
}

/// What to do with a key of the object that is a child of its node.
#[derive(Debug, Clone, Copy)]
struct Known {
    /// Its bit in [`Watch::seen`], or [`UNLISTED`].
    bit: u32,
    /// Whether a configured path goes through it. The value of another is skipped, as if the key
    /// were not known, so that listing a name never makes a record malformed.
    read: bool,
}

/// What the last record has of one object. If it has the object twice, the last one counts.
#[derive(Debug)]
pub(crate) struct Watch {
    /// Whether the object is there.
    present: bool,
    /// Which listed keys it has, one bit for each.
    seen: Vec<u64>,
    /// How many keys are not in the list.
    unexpected: u32,
    /// The first of those, as a range of `escaped` if the flag is set, or else of the payload.
    /// Names that have escapes and are longer than [`MAX_COPIED_BYTES`] are left out.
    names: Vec<(Range<usize>, bool)>,
    /// Text of the names that had escapes; its memory is reused.
    escaped: String,
    /// Address and length of the payload, to find a name in it.
    payload: (usize, usize),
    /// Whether to keep names.
    keep_names: bool,
    /// The last known key of the object, counted from 1; 0 at the start of the object.
    previous: usize,
    /// For each value of `previous`, the child that followed it last time.
    next: Vec<u16>,
    /// For each child of the node, what to do with it.
    known: Vec<Known>,
    /// Those of them that a path goes through.
    read: Vec<u16>,
    /// The child of each name.
    table: HashMap<Box<str>, u16, BuildHasherDefault<NameHasher>>,
}

impl Watch {
    /// Prepares for the object of a node whose children are complete and in their final order.
    ///
    /// # Arguments
    ///
    /// * `names` - the listed names, each of which is a child.
    /// * `keep_names` - whether to keep the names of other keys.
    /// * `children` - the name of each child of the node, and whether a path goes through it.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] if there are more children than can be counted.
    pub(crate) fn new<'a>(
        names: &[String],
        keep_names: bool,
        children: impl Iterator<Item = (&'a str, bool)>,
    ) -> Result<Self, Error> {
        let bits: HashMap<&str, u32> = names.iter().map(String::as_str).zip(0..).collect();
        let (mut known, mut reads) = (Vec::new(), Vec::new());
        let mut table = HashMap::default();
        for (name, read) in children {
            let at = u16::try_from(known.len())
                .map_err(|_| Error::Config("an object has too many configured fields".into()))?;
            table.insert(name.into(), at);
            let bit = bits.get(name).copied().unwrap_or(UNLISTED);
            known.push(Known { bit, read });
            if read {
                reads.push(at);
            }
        }
        Ok(Self {
            present: false,
            seen: vec![0; names.len().div_ceil(64)],
            unexpected: 0,
            names: Vec::with_capacity(if keep_names { MAX_NAMES } else { 0 }),
            escaped: String::new(),
            payload: (0, 0),
            keep_names,
            previous: 0,
            next: vec![0; known.len() + 1],
            known,
            read: reads,
            table,
        })
    }

    /// Gets ready for the next record.
    ///
    /// # Arguments
    ///
    /// * `payload` - the bytes of the record.
    pub(crate) fn start(&mut self, payload: &[u8]) {
        self.forget();
        self.payload = (payload.as_ptr() as usize, payload.len());
    }

    /// The children that a path goes through.
    pub(crate) fn read(&self) -> &[u16] {
        &self.read
    }

    /// Notes that the object begins, and forgets an earlier one of the same record.
    pub(crate) fn open(&mut self) {
        self.forget();
        self.present = true;
    }

    /// Forgets the object.
    pub(crate) fn forget(&mut self) {
        self.present = false;
        self.unexpected = 0;
        self.previous = 0;
        self.seen.fill(0);
        self.names.clear();
        self.escaped.clear();
    }

    /// Notes a key of the object. Returns the child with that name if its value is to be read.
    ///
    /// # Arguments
    ///
    /// * `key` - the key, without escapes.
    /// * `children` - the children of the node, by name.
    pub(crate) fn note<T>(&mut self, key: &str, children: &[(String, T)]) -> Option<usize> {
        let expected = usize::from(self.next[self.previous]);
        let found = if children.get(expected).is_some_and(|(name, _)| name == key) {
            Some(expected)
        } else {
            let found = self.table.get(key).copied();
            if let Some(at) = found {
                self.next[self.previous] = at;
            }
            found.map(usize::from)
        };
        let Some(at) = found else {
            self.unlisted(key);
            return None;
        };
        self.previous = at + 1;
        let Known { bit, read } = self.known[at];
        if bit == UNLISTED {
            self.unlisted(key);
        } else {
            self.seen[bit as usize / 64] |= 1 << (bit % 64);
        }
        read.then_some(at)
    }

    /// Counts a key that is not in the list, and keeps its name if that is wanted.
    ///
    /// # Arguments
    ///
    /// * `key` - the key, without escapes.
    fn unlisted(&mut self, key: &str) {
        self.unexpected += 1;
        if !self.keep_names || self.names.len() == MAX_NAMES {
            return;
        }
        // A key without escapes is a part of the payload, so it need not be copied.
        let start = (key.as_ptr() as usize).wrapping_sub(self.payload.0);
        if start < self.payload.1 {
            self.names.push((start..start + key.len(), false));
        } else if key.len() <= MAX_COPIED_BYTES {
            let start = self.escaped.len();
            self.escaped.push_str(key);
            self.names.push((start..self.escaped.len(), true));
        }
    }

    /// Hands the keys of the object to `look`.
    ///
    /// # Arguments
    ///
    /// * `payload` - the bytes last given to [`Watch::start`].
    /// * `look` - what to do with the keys.
    pub(crate) fn with_keys<R>(&self, payload: &[u8], look: impl FnOnce(ObjectKeys<'_>) -> R) -> R {
        if self.names.is_empty() {
            return look(ObjectKeys::new(
                self.present,
                &self.seen,
                self.unexpected,
                &[],
            ));
        }
        // On the stack, so that a record allocates nothing.
        let mut names = [""; MAX_NAMES];
        for (name, (range, escaped)) in names.iter_mut().zip(&self.names) {
            let held = if *escaped {
                self.escaped.get(range.clone())
            } else {
                payload
                    .get(range.clone())
                    .and_then(|bytes| std::str::from_utf8(bytes).ok())
            };
            *name = held.unwrap_or_default();
        }
        look(ObjectKeys::new(
            self.present,
            &self.seen,
            self.unexpected,
            &names[..self.names.len()],
        ))
    }
}
