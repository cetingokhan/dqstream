// Licensed under the Apache License, Version 2.0
// See LICENSE file for details.

//! Reads fields of a JSON record without building a document tree.

use std::{cell::RefCell, collections::HashSet, fmt, ops::Range};

use dqstream_sdk::{Error, MAX_OBJECT_NAMES, ObjectKeys, ObjectRequest, Value};
use serde::de::{DeserializeSeed, Deserializer, IgnoredAny, MapAccess, SeqAccess, Visitor};

use crate::watch::Watch;

/// What was found at one path. Text is kept as a range, so the buffer can be reused.
#[derive(Debug, Clone, Default)]
enum Slot {
    /// The record has nothing at the path.
    #[default]
    Missing,
    /// The value is `null`.
    Null,
    /// A boolean.
    Bool(bool),
    /// A whole number that JSON wrote as one and that fits 64 bits, signed or not.
    Integer(i128),
    /// Any other number.
    Number(f64),
    /// Range of the payload.
    Text(Range<usize>),
    /// Range of the buffer for strings that had to be unescaped.
    Unescaped(Range<usize>),
    /// An object or a list.
    Composite,
}

/// The configured paths, merged into one tree so that a record is parsed once.
#[derive(Debug, Default)]
struct Node {
    /// Positions of the paths that end at this node.
    slots: Vec<usize>,
    /// The next key of the longer paths, with what follows it.
    children: Vec<(String, Node)>,
    /// Whether a key is found by [`Node::search`]; a scan is faster while there are few children.
    search: bool,
    /// Compares the keys of this object with a list, if a check asked for that.
    watch: Option<Box<RefCell<Watch>>>,
}

impl Node {
    /// The node under `name`, added if no path has named it yet.
    ///
    /// # Arguments
    ///
    /// * `name` - the next key of a path.
    fn child(&mut self, name: &str) -> &mut Node {
        let at = self.children.iter().position(|(n, _)| n == name);
        let at = at.unwrap_or_else(|| {
            self.children.push((name.to_string(), Node::default()));
            self.children.len() - 1
        });
        &mut self.children[at].1
    }

    /// Orders the children by name, in this node and below, so that [`Node::find`] can bisect.
    fn sort(&mut self) {
        self.children.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        self.search = self.children.len() > 8;
        for (_, child) in &mut self.children {
            child.sort();
        }
    }

    /// Finds the child named `key` and its position among the children; [`Node::sort`] must have
    /// run. In a watched object it notes the key, and finds a child only if a path goes through it.
    ///
    /// # Arguments
    ///
    /// * `key` - an object key of the record.
    fn find(&self, key: &str) -> Option<(usize, &Node)> {
        let at = if self.search {
            self.search(key)
        } else {
            self.children.iter().position(|(name, _)| name == key)
        };
        at.map(|at| (at, &self.children[at].1))
    }

    /// The position of the child named `key` among many children, or in a watched object.
    ///
    /// Not inlined: that made records with many keys measurably slower in pipelines that need
    /// none of this.
    ///
    /// # Arguments
    ///
    /// * `key` - an object key of the record.
    #[inline(never)]
    fn search(&self, key: &str) -> Option<usize> {
        if let Some(watch) = &self.watch {
            return watch.borrow_mut().note(key, &self.children);
        }
        self.children
            .binary_search_by(|(name, _)| name.as_str().cmp(key))
            .ok()
    }

    /// The node at the end of a way down the tree.
    ///
    /// # Arguments
    ///
    /// * `way` - the position of each node among the children of the one before.
    fn at(&self, way: &[usize]) -> &Node {
        way.iter().fold(self, |node, &at| &node.children[at].1)
    }

    /// Marks every path that goes through this node as missing.
    ///
    /// # Arguments
    ///
    /// * `slots` - what was found at each path.
    fn forget(&self, slots: &mut [Slot]) {
        for &slot in &self.slots {
            slots[slot] = Slot::Missing;
        }
        if let Some(watch) = &self.watch {
            let mut watch = watch.borrow_mut();
            watch.forget();
            // The others are only listed, so nothing was noted below them.
            for &at in watch.read() {
                self.children[usize::from(at)].1.forget(slots);
            }
            return;
        }
        for (_, child) in &self.children {
            child.forget(slots);
        }
    }
}

/// Extracts a fixed set of `$.a.b` paths from records.
#[derive(Debug)]
pub struct Extractor {
    /// The configured paths.
    root: Node,
    /// What the last record held at each path.
    slots: Vec<Slot>,
    /// The way from the root to each watched object, see [`Node::at`].
    watched: Vec<Vec<usize>>,
    /// Text of the strings that had escapes; kept between records to reuse its memory.
    unescaped: String,
}

/// The keys that a `json_root` rule leads through.
///
/// # Arguments
///
/// * `path` - the rule, such as `$.payload.amount`.
///
/// # Errors
///
/// Returns [`Error::Config`] if it is not `$.` followed by keys separated by dots.
fn keys(path: &str) -> Result<std::str::Split<'_, char>, Error> {
    path.strip_prefix("$.")
        .map(|rest| rest.split('.'))
        .filter(|keys| {
            keys.clone()
                .all(|key| !key.is_empty() && !key.contains('['))
        })
        .ok_or_else(|| {
            Error::Config(format!(
                "'{path}' is not a json_root rule; write object keys, as in $.payload.amount"
            ))
        })
}

/// The keys that lead to a watched object; none for the record itself.
///
/// # Arguments
///
/// * `path` - `$` or a rule as for [`keys`].
///
/// # Errors
///
/// Returns [`Error::Config`] if it is neither.
fn object_keys(path: &str) -> Result<impl Iterator<Item = &str>, Error> {
    let keys = (path != "$").then(|| keys(path)).transpose();
    let keys = keys.map_err(|_| {
        Error::Config(format!(
            "the object '{path}' is neither $, for the record itself, nor a path such as $.payload"
        ))
    })?;
    Ok(keys.into_iter().flatten())
}

/// Refuses an object that cannot be compared.
///
/// # Arguments
///
/// * `object` - the object and the names to look for.
/// * `others` - the objects before it.
///
/// # Errors
///
/// Returns [`Error::Config`] if it is one of `others`, or lists too many names or one twice.
fn usable_object(object: &ObjectRequest<'_>, others: &[ObjectRequest<'_>]) -> Result<(), Error> {
    let path = object.path;
    if others.iter().any(|other| other.path == path) {
        return Err(Error::Config(format!(
            "two checks compare the keys of the object '{path}'; only one can"
        )));
    }
    if object.names.len() > MAX_OBJECT_NAMES {
        return Err(Error::Config(format!(
            "at most {MAX_OBJECT_NAMES} keys of an object can be listed, not {}",
            object.names.len()
        )));
    }
    let mut names = HashSet::new();
    match object
        .names
        .iter()
        .find(|name| !names.insert(name.as_str()))
    {
        Some(name) => Err(Error::Config(format!(
            "'{name}' is listed twice for the object '{path}'"
        ))),
        None => Ok(()),
    }
}

impl Extractor {
    /// Builds an extractor; values are later asked for by the position of their path.
    ///
    /// # Arguments
    ///
    /// * `paths` - `json_root` rules such as `$.payload.amount`, in the order values are asked for.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] if a path is not `$.` followed by keys separated by dots.
    pub fn new<'a>(paths: impl IntoIterator<Item = &'a str>) -> Result<Self, Error> {
        Self::with_objects(paths, &[])
    }

    /// Builds an extractor that also compares the keys of some objects with lists; what it finds
    /// is later asked for by the position of the object.
    ///
    /// # Arguments
    ///
    /// * `paths` - as in [`Extractor::new`].
    /// * `objects` - the objects and the names to look for.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] as [`Extractor::new`] does, and if two of the objects are the
    /// same or one lists too many names or one of them twice.
    pub fn with_objects<'a>(
        paths: impl IntoIterator<Item = &'a str>,
        objects: &[ObjectRequest<'_>],
    ) -> Result<Self, Error> {
        let mut root = Node::default();
        let mut count = 0;
        for path in paths {
            keys(path)?
                .fold(&mut root, |node, key| node.child(key))
                .slots
                .push(count);
            count += 1;
        }
        for (i, object) in objects.iter().enumerate() {
            usable_object(object, &objects[..i])?;
            let node = object_keys(object.path)?.fold(&mut root, |node, key| node.child(key));
            for name in object.names {
                node.child(name);
            }
        }
        root.sort();
        // Only now do the children keep their places.
        let mut watched = Vec::with_capacity(objects.len());
        for object in objects {
            let (mut node, mut way) = (&mut root, Vec::new());
            for key in object_keys(object.path)? {
                let at = node
                    .children
                    .partition_point(|(name, _)| name.as_str() < key);
                way.push(at);
                node = &mut node.children[at].1;
            }
            node.search = true;
            watched.push(way);
        }
        for (object, way) in objects.iter().zip(&watched) {
            let node = way
                .iter()
                .fold(&mut root, |node, &at| &mut node.children[at].1);
            let children = node.children.iter().map(|(name, child)| {
                // A child with `search` set may be a watched object of which nothing is read.
                let read = child.search || !child.slots.is_empty() || !child.children.is_empty();
                (name.as_str(), read)
            });
            let watch = Watch::new(object.names, object.keep_names, children)?;
            node.watch = Some(Box::new(RefCell::new(watch)));
        }
        Ok(Self {
            root,
            watched,
            slots: vec![Slot::Missing; count],
            unescaped: String::new(),
        })
    }

    /// Reads one record. Returns `false` if it is not valid JSON.
    ///
    /// The 5 bytes that serializers with a schema registry write in front of the JSON, a zero
    /// and the id of the schema, are skipped. JSON never starts with a zero byte, so nothing
    /// else is taken for them.
    ///
    /// # Arguments
    ///
    /// * `payload` - the bytes of one record, expected to be a JSON value.
    pub fn extract(&mut self, payload: &[u8]) -> bool {
        self.slots.fill(Slot::Missing);
        self.unescaped.clear();
        for way in &self.watched {
            if let Some(watch) = &self.root.at(way).watch {
                watch.borrow_mut().start(payload);
            }
        }
        let text = if let [0, _, _, _, _, text @ ..] = payload {
            text
        } else {
            payload
        };
        let mut json = serde_json::Deserializer::from_slice(text);
        let capture = Capture {
            node: &self.root,
            payload,
            slots: &mut self.slots,
            unescaped: &mut self.unescaped,
        };
        capture.deserialize(&mut json).is_ok() && json.end().is_ok()
    }

    /// The value of the path at `index` in the record last given to [`Extractor::extract`].
    ///
    /// # Arguments
    ///
    /// * `index` - which path, counted from 0 in the order given to [`Extractor::new`]; beyond them the value is missing.
    /// * `payload` - the bytes last given to [`Extractor::extract`], which text values borrow from.
    #[must_use]
    pub fn value<'a>(&'a self, index: usize, payload: &'a [u8]) -> Value<'a> {
        match self.slots.get(index) {
            None | Some(Slot::Missing) => Value::Missing,
            Some(Slot::Null) => Value::Null,
            Some(Slot::Bool(b)) => Value::Bool(*b),
            Some(Slot::Integer(n)) => Value::Integer(*n),
            Some(Slot::Number(n)) => Value::Number(*n),
            Some(Slot::Text(range)) => payload
                .get(range.clone())
                .and_then(|bytes| std::str::from_utf8(bytes).ok())
                .map_or(Value::Missing, Value::Text),
            Some(Slot::Unescaped(range)) => self
                .unescaped
                .get(range.clone())
                .map_or(Value::Missing, Value::Text),
            Some(Slot::Composite) => Value::Composite,
        }
    }

    /// Hands to `look` what the record last given to [`Extractor::extract`] has in the object at
    /// `index`. Returns `None`, without calling it, if there is no such object.
    ///
    /// # Arguments
    ///
    /// * `index` - which object, counted from 0 in the order given to [`Extractor::with_objects`].
    /// * `payload` - the bytes last given to [`Extractor::extract`].
    /// * `look` - what to do with the keys.
    pub fn object<R>(
        &self,
        index: usize,
        payload: &[u8],
        look: impl FnOnce(ObjectKeys<'_>) -> R,
    ) -> Option<R> {
        let watch = self.root.at(self.watched.get(index)?).watch.as_ref()?;
        Some(watch.borrow().with_keys(payload, look))
    }
}

/// Walks one JSON value and notes what the paths of `node` find in it.
struct Capture<'n, 's> {
    /// Where in the tree of paths this value is.
    node: &'n Node,
    /// The record, to find borrowed strings in it.
    payload: &'s [u8],
    /// Where to note what is found.
    slots: &'s mut [Slot],
    /// Buffer for strings that had escapes.
    unescaped: &'s mut String,
}

impl Capture<'_, '_> {
    /// Notes `found` for every path that ends here.
    ///
    /// # Arguments
    ///
    /// * `found` - what the record holds here.
    fn set(&mut self, found: &Slot) {
        for &slot in &self.node.slots {
            self.slots[slot] = found.clone();
        }
    }
}

impl<'de> DeserializeSeed<'de> for Capture<'_, '_> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Capture<'_, '_> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a JSON value")
    }

    fn visit_unit<E>(mut self) -> Result<(), E> {
        self.set(&Slot::Null);
        Ok(())
    }

    fn visit_bool<E>(mut self, value: bool) -> Result<(), E> {
        self.set(&Slot::Bool(value));
        Ok(())
    }

    fn visit_i64<E>(mut self, value: i64) -> Result<(), E> {
        self.set(&Slot::Integer(value.into()));
        Ok(())
    }

    fn visit_u64<E>(mut self, value: u64) -> Result<(), E> {
        self.set(&Slot::Integer(value.into()));
        Ok(())
    }

    fn visit_f64<E>(mut self, value: f64) -> Result<(), E> {
        self.set(&Slot::Number(value));
        Ok(())
    }

    fn visit_borrowed_str<E>(mut self, value: &'de str) -> Result<(), E> {
        // The string is a part of the payload, so its place in it says where to find it again.
        let start = value.as_ptr() as usize - self.payload.as_ptr() as usize;
        self.set(&Slot::Text(start..start + value.len()));
        Ok(())
    }

    fn visit_str<E>(mut self, value: &str) -> Result<(), E> {
        if !self.node.slots.is_empty() {
            let start = self.unescaped.len();
            self.unescaped.push_str(value);
            self.set(&Slot::Unescaped(start..self.unescaped.len()));
        }
        Ok(())
    }

    fn visit_seq<A: SeqAccess<'de>>(mut self, mut list: A) -> Result<(), A::Error> {
        self.set(&Slot::Composite);
        while list.next_element::<IgnoredAny>()?.is_some() {}
        Ok(())
    }

    fn visit_map<A: MapAccess<'de>>(mut self, mut object: A) -> Result<(), A::Error> {
        self.set(&Slot::Composite);
        if let Some(watch) = &self.node.watch {
            watch.borrow_mut().open();
        }
        // One bit for each child this object has named. Children 64 apart share a bit, which
        // only means forgetting where there is nothing to forget.
        let mut named = 0_u64;
        while let Some(child) = object.next_key_seed(Key(self.node))? {
            match child {
                Some((at, node)) => {
                    // The last of two equal keys counts, so an earlier one leaves nothing behind.
                    let bit = 1_u64 << (at % 64);
                    if named & bit != 0 {
                        node.forget(self.slots);
                    }
                    named |= bit;
                    object.next_value_seed(Capture {
                        node,
                        payload: self.payload,
                        slots: &mut *self.slots,
                        unescaped: &mut *self.unescaped,
                    })?;
                }
                None => {
                    object.next_value::<IgnoredAny>()?;
                }
            }
        }
        Ok(())
    }
}

/// Looks an object key up among the children of a node, without copying it.
struct Key<'n>(&'n Node);

impl<'n, 'de> DeserializeSeed<'de> for Key<'n> {
    /// The child of that name and its position among the children.
    type Value = Option<(usize, &'n Node)>;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Self::Value, D::Error> {
        deserializer.deserialize_str(self)
    }
}

impl<'n> Visitor<'_> for Key<'n> {
    type Value = Option<(usize, &'n Node)>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("an object key")
    }

    fn visit_str<E>(self, key: &str) -> Result<Self::Value, E> {
        Ok(self.0.find(key))
    }
}

#[cfg(test)]
mod tests {
    use dqstream_sdk::{ObjectRequest, Value};

    use super::Extractor;

    fn values<'a>(extractor: &'a mut Extractor, payload: &'a [u8], count: usize) -> Vec<Value<'a>> {
        assert!(extractor.extract(payload));
        (0..count).map(|i| extractor.value(i, payload)).collect()
    }

    #[test]
    fn distinguishes_missing_null_and_types() {
        let mut extractor = Extractor::new(["$.p.a", "$.p.b", "$.p.c", "$.p.d", "$.p.e", "$.p"])
            .expect("valid rules");
        let payload = br#"{"other":[1,{"a":9}],"p":{"a":null,"b":-2,"c":"x","d":[1]}}"#;
        assert_eq!(
            values(&mut extractor, payload, 6),
            [
                Value::Null,
                Value::Integer(-2),
                Value::Text("x"),
                Value::Composite,
                Value::Missing,
                Value::Composite,
            ]
        );
    }

    #[test]
    fn reads_escaped_strings_and_keys() {
        let mut extractor = Extractor::new(["$.name", "$.b"]).expect("valid rules");
        let payload = br#"{"name":"a\"b","b":true}"#;
        assert_eq!(
            values(&mut extractor, payload, 2),
            [Value::Text("a\"b"), Value::Bool(true)]
        );
    }

    #[test]
    fn a_path_through_a_value_that_is_not_an_object_is_missing() {
        let mut extractor = Extractor::new(["$.p.a"]).expect("valid rules");
        for payload in [&br#"{"p":1}"#[..], b"[1,2]", b"7"] {
            assert_eq!(values(&mut extractor, payload, 1), [Value::Missing]);
        }
    }

    #[test]
    fn nothing_is_left_over_from_the_previous_record() {
        let mut extractor = Extractor::new(["$.a"]).expect("valid rules");
        assert_eq!(
            values(&mut extractor, br#"{"a":1}"#, 1),
            [Value::Integer(1)]
        );
        assert_eq!(values(&mut extractor, b"{}", 1), [Value::Missing]);
    }

    #[test]
    fn the_last_of_two_equal_keys_counts_also_for_longer_paths() {
        let mut extractor = Extractor::new(["$.p.a", "$.p.b.c"]).expect("valid rules");
        for (payload, expected) in [
            (
                &br#"{"p":{"a":1,"b":{"c":2}},"p":{}}"#[..],
                [Value::Missing, Value::Missing],
            ),
            (br#"{"p":{"a":1},"p":5}"#, [Value::Missing, Value::Missing]),
            (
                br#"{"p":{"a":1,"b":{"c":2}},"p":{"a":3}}"#,
                [Value::Integer(3), Value::Missing],
            ),
            (
                br#"{"p":{"b":{"c":2},"b":null}}"#,
                [Value::Missing, Value::Missing],
            ),
        ] {
            assert_eq!(values(&mut extractor, payload, 2), expected);
        }
    }

    #[test]
    fn finds_many_siblings_given_in_any_order() {
        // 7 is coprime with 20, so this visits every key once, out of order.
        let keys: Vec<String> = (0..20).map(|i| format!("k{}", i * 7 % 20)).collect();
        let rules: Vec<String> = keys.iter().map(|k| format!("$.o.{k}")).collect();
        let mut extractor = Extractor::new(rules.iter().map(String::as_str)).expect("valid rules");
        let fields: Vec<String> = keys
            .iter()
            .rev()
            .map(|k| format!(r#""{k}":"{k}""#))
            .collect();
        // k3 is given twice, an escaped k5 once more, and an unknown key sits among them.
        let payload = format!(
            r#"{{"o":{{{},"k3":null,"\u006b5":1,"zz":2}}}}"#,
            fields.join(",")
        );
        let found = values(&mut extractor, payload.as_bytes(), 20);
        for (i, key) in keys.iter().enumerate() {
            let expected = match key.as_str() {
                "k3" => Value::Null,
                "k5" => Value::Integer(1),
                _ => Value::Text(key),
            };
            assert_eq!(found[i], expected, "{key}");
        }
    }

    #[test]
    fn whole_numbers_are_exact_and_others_are_doubles() {
        let mut extractor = Extractor::new(["$.a"]).expect("valid rules");
        for (number, expected) in [
            ("9007199254740993", Value::Integer(9_007_199_254_740_993)),
            ("-9223372036854775808", Value::Integer(i128::from(i64::MIN))),
            ("18446744073709551615", Value::Integer(i128::from(u64::MAX))),
            // One more than 64 bits hold.
            (
                "18446744073709551616",
                Value::Number(18_446_744_073_709_551_616.0),
            ),
            ("5.0", Value::Number(5.0)),
            ("5e0", Value::Number(5.0)),
        ] {
            let payload = format!(r#"{{"a":{number}}}"#);
            let found = values(&mut extractor, payload.as_bytes(), 1);
            assert_eq!(found, [expected], "{number}");
        }
    }

    #[test]
    fn skips_the_schema_id_in_front_of_json() {
        let mut extractor = Extractor::new(["$.a", "$.b"]).expect("valid rules");
        // The id is `{"a"`, to show that it is not read as JSON.
        let payload = b"\0{\"a\"{\"a\":\"text\",\"b\":7}";
        assert_eq!(
            values(&mut extractor, payload, 2),
            [Value::Text("text"), Value::Integer(7)]
        );
        for payload in [
            &b"\0"[..],
            b"\0\0\0\0",
            b"\0\0\0\0\x01",
            b"\x01\0\0\0\x01{}",
        ] {
            assert!(!extractor.extract(payload), "{payload:?}");
        }
    }

    #[test]
    fn reports_invalid_json() {
        let mut extractor = Extractor::new(["$.a"]).expect("valid rules");
        for payload in [&b""[..], b"{", br#"{"a":1} x"#, b"\xff"] {
            assert!(!extractor.extract(payload), "{payload:?}");
        }
    }

    #[test]
    fn a_long_name_with_escapes_is_counted_but_not_copied() {
        let objects = [ObjectRequest::new("$.p", &[], true)];
        let mut extractor = Extractor::with_objects(["$.id"], &objects).expect("valid");
        let long = "x".repeat(256);
        // With its escape the first name is one byte too long, the second just fits.
        let payload = format!(
            r#"{{"p":{{"\u0061{long}":1,"\u0061{}":2,"{long}y":3}}}}"#,
            &long[1..]
        );
        assert!(extractor.extract(payload.as_bytes()));
        let found = extractor.object(0, payload.as_bytes(), |keys| {
            let lengths: Vec<_> = keys.names.iter().map(|name| name.len()).collect();
            (keys.unexpected, lengths)
        });
        assert_eq!(found, Some((3, vec![256, 257])));
    }

    #[test]
    fn half_of_a_surrogate_pair_in_a_key_is_refused_only_if_the_keys_are_compared() {
        let payload = br#"{"p":{"\ud800":1},"id":1}"#;
        let mut plain = Extractor::with_objects(["$.id"], &[]).expect("valid");
        assert!(plain.extract(payload));
        let objects = [ObjectRequest::new("$.p", &[], false)];
        let mut watching = Extractor::with_objects(["$.id"], &objects).expect("valid");
        assert!(!watching.extract(payload));
    }

    #[test]
    fn a_repeated_object_forgets_what_is_read_below_it() {
        let names = ["a".to_string(), "b".to_string(), "d".to_string()];
        let below = ["c".to_string()];
        let objects = [
            ObjectRequest::new("$.p", &names, true),
            ObjectRequest::new("$.p.d", &below, true),
        ];
        let mut extractor = Extractor::with_objects(["$.p.a", "$.p.b.c"], &objects).expect("valid");
        let payload = br#"{"p":{"a":1,"b":{"c":2},"d":{"c":3},"x":4},"p":{"b":5}}"#;
        assert_eq!(
            values(&mut extractor, payload, 2),
            [Value::Missing, Value::Missing]
        );
        let keys = |index| {
            extractor.object(index, payload, |keys| {
                (
                    keys.present,
                    keys.seen[0],
                    keys.unexpected,
                    keys.names.len(),
                )
            })
        };
        assert_eq!(keys(0), Some((true, 0b010, 0, 0)));
        assert_eq!(keys(1), Some((false, 0, 0, 0)));
    }

    #[test]
    fn refuses_objects_it_cannot_compare() {
        let names: Vec<String> = (0..=1_000).map(|n| n.to_string()).collect();
        let twice = ["a".to_string(), "a".to_string()];
        let object = |path, names| ObjectRequest::new(path, names, false);
        for (objects, message) in [
            (&[object("payload", &[])][..], "neither $"),
            (&[object("$.a[0]", &[])], "neither $"),
            (&[object("$", &names)], "at most 1000"),
            (&[object("$", &twice)], "'a' is listed twice"),
            (&[object("$.a", &[]), object("$.a", &[])], "only one can"),
        ] {
            let refused = Extractor::with_objects([], objects).expect_err(message);
            assert!(refused.to_string().contains(message), "{refused}");
        }
        let objects = [object("$", &names[..1_000]), object("$.a", &[])];
        let extractor = Extractor::with_objects([], &objects).expect("valid objects");
        assert_eq!(extractor.object(2, b"", |_| ()), None);
    }

    #[test]
    fn rejects_rules_it_cannot_follow() {
        for rule in ["amount", "$", "$.", "$.a..b", "$.a[0]"] {
            assert!(Extractor::new([rule]).is_err(), "{rule}");
        }
    }
}
