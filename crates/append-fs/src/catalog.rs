//! Ordered metadata catalog, transactions over it, and its checkpoint pages.
//!
//! The catalog is a sorted map split into copy-on-write leaves. Splits and
//! merges depend only on the edits, so every gateway that replays a journal
//! derives the same leaves and the same checkpoint root.

use crate::frame::{self, Digest, PAGE};
use anyhow::{bail, ensure, Context, Result};
use minicbor::{Decoder, Encoder};
use std::{
    collections::BTreeMap,
    ops::Bound,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, OnceLock,
    },
};

/// Cheaply cloned immutable bytes.
pub type Blob = Arc<[u8]>;

const LEAF_ROWS: usize = 256;
const LEAF_BYTES: usize = 64 * 1024;
/// Index pages end at a pseudorandom child, so one split moves few boundaries.
const INDEX_CHILDREN: usize = 1024;

#[derive(Default)]
struct Leaf {
    rows: Vec<(Blob, Blob)>,
    bytes: usize,
    page: OnceLock<Digest>,
    stored: AtomicBool,
}

impl Clone for Leaf {
    // Cloning precedes an edit, so the copy has no page yet.
    fn clone(&self) -> Self {
        Self {
            rows: self.rows.clone(),
            bytes: self.bytes,
            page: OnceLock::new(),
            stored: AtomicBool::new(false),
        }
    }
}

impl Leaf {
    fn find(&self, key: &[u8]) -> Result<usize, usize> {
        self.rows.binary_search_by(|(k, _)| k.as_ref().cmp(key))
    }

    fn encode(&self) -> Vec<u8> {
        let mut out = Encoder::new(Vec::with_capacity(self.bytes + self.rows.len() * 6 + 16));
        let encoded = (|| {
            out.array(2)?.u8(0)?.array(self.rows.len() as u64 * 2)?;
            for (key, value) in &self.rows {
                out.bytes(key)?.bytes(value)?;
            }
            Ok::<_, minicbor::encode::Error<std::convert::Infallible>>(())
        })();
        encoded.expect("encoding into memory");
        frame::encode(PAGE, &out.into_writer())
    }

    fn digest(&self) -> Digest {
        *self.page.get_or_init(|| frame::digest(&self.encode()))
    }
}

#[derive(Clone)]
pub struct Catalog {
    // Each key is the leaf's inclusive lower bound. The first is empty.
    leaves: BTreeMap<Blob, Arc<Leaf>>,
}

impl Default for Catalog {
    fn default() -> Self {
        Self {
            leaves: [(Blob::from([]), Arc::default())].into(),
        }
    }
}

impl Catalog {
    fn leaf(&self, key: &[u8]) -> (&Blob, &Arc<Leaf>) {
        self.leaves
            .range::<[u8], _>((Bound::Unbounded, Bound::Included(key)))
            .next_back()
            .expect("the first leaf covers every key")
    }

    pub fn get(&self, key: &[u8]) -> Option<&Blob> {
        let leaf = self.leaf(key).1;
        leaf.find(key).ok().map(|index| &leaf.rows[index].1)
    }

    /// Rows in `low..high`, in either direction.
    pub fn range<'a>(
        &'a self,
        low: &'a [u8],
        high: &'a [u8],
    ) -> impl DoubleEndedIterator<Item = (&'a Blob, &'a Blob)> + 'a {
        let first = self.leaf(low).0.as_ref();
        let bounds = (Bound::Included(first), Bound::Excluded(high.max(first)));
        // An empty interval would exclude the only candidate leaf when both
        // bounds fall inside the first one, so include it explicitly.
        let bounds = if high <= first {
            (Bound::Included(first), Bound::Included(first))
        } else {
            bounds
        };
        self.leaves
            .range::<[u8], _>(bounds)
            .flat_map(move |(_, leaf)| {
                let start = leaf.rows.partition_point(|(key, _)| key.as_ref() < low);
                let end = leaf.rows.partition_point(|(key, _)| key.as_ref() < high);
                leaf.rows[start..end.max(start)].iter()
            })
            .map(|(key, value)| (key, value))
    }

    pub fn put(&mut self, key: Blob, value: Blob) {
        let bound = self.leaf(&key).0.clone();
        let leaf = Arc::make_mut(self.leaves.get_mut(&bound).expect("covering leaf"));
        leaf.page = OnceLock::new();
        leaf.stored = AtomicBool::new(false);
        match leaf.find(&key) {
            Ok(index) => {
                leaf.bytes = leaf.bytes - leaf.rows[index].1.len() + value.len();
                leaf.rows[index].1 = value;
            }
            Err(index) => {
                leaf.bytes += key.len() + value.len();
                leaf.rows.insert(index, (key, value));
            }
        }
        if leaf.rows.len() > 1 && (leaf.rows.len() > LEAF_ROWS || leaf.bytes > LEAF_BYTES) {
            // Sequential inserts land in the last leaf. Keep the full part whole.
            let last = bound.as_ref() == self.leaves.keys().next_back().unwrap().as_ref();
            let leaf = Arc::get_mut(self.leaves.get_mut(&bound).unwrap()).expect("just copied");
            let at = if last {
                leaf.rows.len() * 7 / 8
            } else {
                leaf.rows.len() / 2
            };
            let rows = leaf.rows.split_off(at.max(1));
            let bytes = rows.iter().map(|(k, v)| k.len() + v.len()).sum();
            leaf.bytes -= bytes;
            let right = Leaf {
                bytes,
                rows,
                ..Leaf::default()
            };
            self.leaves.insert(right.rows[0].0.clone(), right.into());
        }
    }

    pub fn remove(&mut self, key: &[u8]) {
        let bound = self.leaf(key).0.clone();
        let Ok(index) = self.leaves[&bound].find(key) else {
            return;
        };
        let leaf = Arc::make_mut(self.leaves.get_mut(&bound).expect("covering leaf"));
        leaf.page = OnceLock::new();
        leaf.stored = AtomicBool::new(false);
        let (key, value) = leaf.rows.remove(index);
        leaf.bytes -= key.len() + value.len();
        if leaf.rows.len() >= LEAF_ROWS / 8 || bound.is_empty() {
            return;
        }
        let (rows, bytes) = (leaf.rows.len(), leaf.bytes);
        let (_, previous) = self
            .leaves
            .range_mut::<[u8], _>((Bound::Unbounded, Bound::Excluded(bound.as_ref())))
            .next_back()
            .expect("a leaf precedes every nonempty bound");
        if rows == 0
            || (previous.rows.len() + rows <= LEAF_ROWS / 2
                && previous.bytes + bytes <= LEAF_BYTES / 2)
        {
            if rows > 0 {
                let previous = Arc::make_mut(previous);
                previous.page = OnceLock::new();
                previous.stored = AtomicBool::new(false);
                previous.bytes += bytes;
                let tail = self.leaves.remove(&bound).expect("covering leaf");
                let tail_rows = tail.rows.clone();
                let previous = self
                    .leaves
                    .range_mut::<[u8], _>((Bound::Unbounded, Bound::Excluded(bound.as_ref())))
                    .next_back()
                    .expect("previous leaf")
                    .1;
                Arc::get_mut(previous)
                    .expect("just copied")
                    .rows
                    .extend(tail_rows);
            } else {
                self.leaves.remove(&bound);
            }
        }
    }

    pub fn remove_range(&mut self, low: &[u8], high: &[u8]) {
        let keys: Vec<_> = self.range(low, high).map(|(key, _)| key.clone()).collect();
        for key in keys {
            self.remove(&key);
        }
    }

    pub fn len(&self) -> usize {
        self.leaves.values().map(|leaf| leaf.rows.len()).sum()
    }

    /// Pages describing this catalog, leaves first and the root last. Pages
    /// known to be stored are left out, except for the index.
    pub fn pages(&self) -> Pages {
        let mut leaves = Vec::new();
        let mut children = Vec::with_capacity(self.leaves.len());
        for (bound, leaf) in &self.leaves {
            children.push((bound.clone(), leaf.digest()));
            if !leaf.stored.load(Ordering::Acquire) {
                leaves.push(StoredLeaf(leaf.clone()));
            }
        }
        let mut index = Vec::new();
        while children.len() > 1 {
            let mut parents = Vec::new();
            let mut start = 0;
            for end in 1..=children.len() {
                let count = end - start;
                let boundary = children[end - 1].1[0] == 0 && count > 1;
                if end == children.len() || count == INDEX_CHILDREN || boundary {
                    let page = encode_index(&children[start..end]);
                    let digest = frame::digest(&page);
                    parents.push((children[start].0.clone(), digest));
                    index.push((digest, page));
                    start = end;
                }
            }
            children = parents;
        }
        Pages {
            root: children[0].1,
            leaves,
            index,
        }
    }

    /// Record that a confirmed checkpoint holds every leaf of this snapshot.
    pub fn mark_stored(&self) {
        for leaf in self.leaves.values() {
            leaf.stored.store(true, Ordering::Release);
        }
    }

    /// Rebuild a catalog from decoded leaf pages in key order.
    pub fn from_leaves(pages: Vec<LeafPage>) -> Result<Self> {
        ensure!(
            pages.first().is_some_and(|(bound, ..)| bound.is_empty()),
            "checkpoint does not start at the first key"
        );
        let mut leaves = BTreeMap::new();
        let mut previous: Option<Blob> = None;
        for (bound, digest, rows) in pages {
            for (key, _) in &rows {
                ensure!(
                    previous.as_ref().is_none_or(|p| p < key) && *key >= bound,
                    "checkpoint keys are out of order"
                );
                previous = Some(key.clone());
            }
            let leaf = Leaf {
                bytes: rows.iter().map(|(k, v)| k.len() + v.len()).sum(),
                rows,
                page: digest.into(),
                stored: AtomicBool::new(true),
            };
            ensure!(
                leaves.insert(bound, Arc::new(leaf)).is_none(),
                "checkpoint repeats a leaf"
            );
        }
        Ok(Self { leaves })
    }
}

/// A leaf's lower bound, page digest and rows.
pub type LeafPage = (Blob, Digest, Vec<(Blob, Blob)>);

pub struct Pages {
    pub root: Digest,
    pub leaves: Vec<StoredLeaf>,
    pub index: Vec<(Digest, Vec<u8>)>,
}

/// A leaf whose page still needs to be uploaded.
pub struct StoredLeaf(Arc<Leaf>);

impl StoredLeaf {
    pub fn page(&self) -> (Digest, Vec<u8>) {
        (self.0.digest(), self.0.encode())
    }

    pub fn mark_stored(&self) {
        self.0.stored.store(true, Ordering::Release);
    }
}

fn encode_index(children: &[(Blob, Digest)]) -> Vec<u8> {
    let mut out = Encoder::new(Vec::new());
    let encoded = (|| {
        out.array(2)?.u8(1)?.array(children.len() as u64 * 2)?;
        for (bound, digest) in children {
            out.bytes(bound)?.bytes(digest)?;
        }
        Ok::<_, minicbor::encode::Error<std::convert::Infallible>>(())
    })();
    encoded.expect("encoding into memory");
    frame::encode(PAGE, &out.into_writer())
}

pub enum Page {
    Leaf(Vec<(Blob, Blob)>),
    Index(Vec<(Blob, Digest)>),
}

pub fn decode_page(page: &[u8], digest: &Digest) -> Result<Page> {
    ensure!(frame::digest(page) == *digest, "checkpoint page is damaged");
    let (kind, payload) = frame::decode(page)?;
    ensure!(kind == PAGE, "expected a checkpoint page");
    let mut input = Decoder::new(payload);
    ensure!(input.array()? == Some(2), "invalid checkpoint page");
    let level = input.u8()?;
    let fields = input.array()?.context("invalid checkpoint page")?;
    ensure!(
        fields.is_multiple_of(2) && fields as usize <= payload.len(),
        "invalid checkpoint page"
    );
    match level {
        0 => {
            let mut rows = Vec::with_capacity(fields as usize / 2);
            for _ in 0..fields / 2 {
                rows.push((input.bytes()?.into(), input.bytes()?.into()));
            }
            Ok(Page::Leaf(rows))
        }
        1 => {
            let mut children = Vec::with_capacity(fields as usize / 2);
            for _ in 0..fields / 2 {
                children.push((input.bytes()?.into(), input.bytes()?.try_into()?));
            }
            Ok(Page::Index(children))
        }
        _ => bail!("unknown checkpoint page level"),
    }
}

/// The net effect of a transaction: range deletions, then individual rows.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Edits {
    pub ranges: Vec<(Blob, Blob)>,
    pub rows: Vec<(Blob, Option<Blob>)>,
}

impl Edits {
    pub fn is_empty(&self) -> bool {
        self.ranges.is_empty() && self.rows.is_empty()
    }

    pub fn apply(&self, catalog: &mut Catalog) {
        for (low, high) in &self.ranges {
            catalog.remove_range(low, high);
        }
        for (key, value) in &self.rows {
            match value {
                Some(value) => catalog.put(key.clone(), value.clone()),
                None => catalog.remove(key),
            }
        }
    }
}

/// Uncommitted edits layered over a committed catalog.
pub struct Txn<'a> {
    base: &'a Catalog,
    rows: BTreeMap<Blob, Option<Blob>>,
    ranges: Vec<(Blob, Blob)>,
    undo: Vec<(Blob, Option<Option<Blob>>)>,
    bytes: usize,
}

impl<'a> Txn<'a> {
    pub fn new(base: &'a Catalog) -> Self {
        Self {
            base,
            rows: BTreeMap::new(),
            ranges: Vec::new(),
            undo: Vec::new(),
            bytes: 0,
        }
    }

    pub fn get(&self, key: &[u8]) -> Option<&Blob> {
        match self.rows.get(key) {
            Some(row) => row.as_ref(),
            None => self.base.get(key),
        }
    }

    fn set(&mut self, key: Blob, value: Option<Blob>) {
        self.bytes += key.len() + value.as_ref().map_or(0, |v| v.len()) + 8;
        let old = self.rows.insert(key.clone(), value);
        self.undo.push((key, old));
    }

    pub fn put(&mut self, key: impl Into<Blob>, value: impl Into<Blob>) {
        self.set(key.into(), Some(value.into()));
    }

    pub fn remove(&mut self, key: &[u8]) {
        if self.get(key).is_some() {
            self.set(key.into(), None);
        }
    }

    pub fn remove_range(&mut self, low: &[u8], high: &[u8]) {
        let keys: Vec<Blob> = self.range(low, high).map(|(key, _)| key.clone()).collect();
        if keys.is_empty() {
            return;
        }
        // The range itself is journaled, so its tombstones cost no space there.
        let bytes = self.bytes;
        for key in keys {
            self.set(key, None);
        }
        self.bytes = bytes + low.len() + high.len();
        self.ranges.push((low.into(), high.into()));
    }

    /// Visible rows in `low..high`, in ascending order.
    pub fn range<'b>(
        &'b self,
        low: &'b [u8],
        high: &'b [u8],
    ) -> impl Iterator<Item = (&'b Blob, &'b Blob)> + 'b {
        let mut base = self.base.range(low, high).peekable();
        let bounds = (Bound::Included(low), Bound::Excluded(high.max(low)));
        let mut rows = (low < high)
            .then(|| self.rows.range::<[u8], _>(bounds))
            .into_iter()
            .flatten()
            .peekable();
        std::iter::from_fn(move || loop {
            let order = match (base.peek(), rows.peek()) {
                (Some((a, _)), Some((b, _))) => a.cmp(b),
                (Some(_), None) => std::cmp::Ordering::Less,
                (None, Some(_)) => std::cmp::Ordering::Greater,
                (None, None) => return None,
            };
            if order.is_lt() {
                return base.next();
            }
            if order.is_eq() {
                base.next();
            }
            let (key, value) = rows.next().expect("peeked");
            if let Some(value) = value {
                return Some((key, value));
            }
        })
    }

    /// The last visible row in `low..high`.
    pub fn last(&self, low: &[u8], high: &[u8]) -> Option<(Blob, Blob)> {
        if low >= high {
            return None;
        }
        let bounds = (Bound::Included(low), Bound::Excluded(high));
        let changed = self
            .rows
            .range::<[u8], _>(bounds)
            .rev()
            .find_map(|(key, value)| value.as_ref().map(|value| (key, value)));
        let base = self
            .base
            .range(low, high)
            .rev()
            .find(|(key, _)| !self.rows.contains_key(*key));
        changed
            .into_iter()
            .chain(base)
            .max_by(|a, b| a.0.cmp(b.0))
            .map(|(key, value)| (key.clone(), value.clone()))
    }

    /// Encoded size of the edits so far, within a small constant factor.
    pub fn bytes(&self) -> usize {
        self.bytes
    }

    pub fn savepoint(&mut self) -> Savepoint {
        self.undo.clear();
        Savepoint {
            ranges: self.ranges.len(),
            bytes: self.bytes,
        }
    }

    /// Discard everything since the most recent savepoint.
    pub fn rollback(&mut self, point: Savepoint) {
        for (key, old) in self.undo.drain(..).rev() {
            match old {
                Some(row) => self.rows.insert(key, row),
                None => self.rows.remove(&key),
            };
        }
        self.ranges.truncate(point.ranges);
        self.bytes = point.bytes;
    }

    pub fn finish(self) -> Edits {
        let covered = |key: &Blob| {
            self.ranges
                .iter()
                .any(|(low, high)| low <= key && key < high)
        };
        let rows = self
            .rows
            .into_iter()
            .filter(|(key, value)| match value {
                Some(value) => self.base.get(key) != Some(value) || covered(key),
                None => self.base.get(key).is_some() && !covered(key),
            })
            .collect();
        Edits {
            rows,
            ranges: self.ranges,
        }
    }
}

pub struct Savepoint {
    ranges: usize,
    bytes: usize,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(n: u32) -> Blob {
        n.to_be_bytes().as_slice().into()
    }

    /// Small deterministic generator, so failures reproduce.
    fn random(state: &mut u64) -> u32 {
        *state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (*state >> 33) as u32
    }

    #[test]
    fn transactions_match_a_sorted_map_and_replicas_share_a_root() {
        let mut model = BTreeMap::<Blob, Blob>::new();
        let (mut writer, mut replica) = (Catalog::default(), Catalog::default());
        let mut seed = 7;
        for round in 0..400 {
            let mut txn = Txn::new(&writer);
            for _ in 0..40 {
                let before = model.clone();
                let point = txn.savepoint();
                for _ in 0..3 {
                    let a = random(&mut seed) % 5000;
                    match random(&mut seed) % 8 {
                        0..5 => {
                            let value: Blob =
                                vec![round as u8; random(&mut seed) as usize % 90].into();
                            txn.put(key(a), value.clone());
                            model.insert(key(a), value);
                        }
                        5 | 6 => {
                            txn.remove(&key(a));
                            model.remove(&key(a));
                        }
                        _ => {
                            let b = a + random(&mut seed) % 200;
                            txn.remove_range(&key(a), &key(b));
                            model.retain(|k, _| *k < key(a) || *k >= key(b));
                        }
                    }
                }
                if random(&mut seed).is_multiple_of(4) {
                    txn.rollback(point);
                    model = before;
                }
            }
            let (low, high) = (key(random(&mut seed) % 5000), key(random(&mut seed) % 5000));
            let expected: Vec<_> = model
                .iter()
                .filter(|(k, _)| **k >= low && **k < high)
                .collect();
            assert_eq!(txn.range(&low, &high).collect::<Vec<_>>(), expected);
            assert_eq!(
                txn.last(&low, &high),
                expected.last().map(|(k, v)| ((*k).clone(), (*v).clone()))
            );
            let edits = txn.finish();
            // A live snapshot forces the copy-on-write path on one side only.
            let snapshot = (round % 3 == 0).then(|| writer.clone());
            edits.apply(&mut writer);
            edits.apply(&mut replica);
            drop(snapshot);
            assert!(writer.range(&[], &[255; 5]).eq(model.iter()));
            if round % 50 == 0 {
                assert_eq!(writer.pages().root, replica.pages().root);
            }
        }
    }

    #[test]
    fn a_checkpoint_reloads_and_uploads_only_changed_leaves() {
        let mut catalog = Catalog::default();
        for n in 0..20_000 {
            catalog.put(key(n), vec![1; 40].into());
        }
        let pages = catalog.pages();
        let mut store: BTreeMap<_, _> = pages.leaves.iter().map(StoredLeaf::page).collect();
        store.extend(pages.index);
        catalog.mark_stored();
        let mut leaves = Vec::new();
        let mut queue = vec![(Blob::from([]), pages.root)];
        while let Some((bound, digest)) = queue.pop() {
            match decode_page(&store[&digest], &digest).unwrap() {
                Page::Leaf(rows) => leaves.push((bound, digest, rows)),
                Page::Index(children) => queue.extend(children.into_iter().rev()),
            }
        }
        let mut loaded = Catalog::from_leaves(leaves).unwrap();
        for catalog in [&mut catalog, &mut loaded] {
            catalog.put(key(9_000), vec![2; 40].into());
            assert_eq!(catalog.pages().leaves.len(), 1);
        }
        assert_eq!(catalog.pages().root, loaded.pages().root);
        let mut damaged = store[&pages.root].clone();
        damaged[20] ^= 1;
        assert!(decode_page(&damaged, &pages.root).is_err());
    }
}
