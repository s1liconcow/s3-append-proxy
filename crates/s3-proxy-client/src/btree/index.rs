use bytes::Bytes;
use std::{ops::Bound, sync::Arc};

const MAX_ITEMS: usize = 32;
const MIN_ITEMS: usize = MAX_ITEMS / 2;

#[derive(Clone)]
pub(crate) struct Record {
    pub key: Bytes,
    pub value: Bytes,
}

#[derive(Clone)]
struct Child {
    first: Bytes,
    node: Arc<Node>,
}

impl Child {
    fn new(node: Arc<Node>) -> Self {
        Self {
            first: node.first().clone(),
            node,
        }
    }

    fn update_first(&mut self) {
        self.first = self.node.first().clone();
    }
}

#[derive(Clone)]
enum Node {
    Leaf(Vec<Record>),
    Branch(Vec<Child>),
}

/// Branches contain only separators. All records live in same-depth leaves.
/// Editing a snapshot copies only the nodes along the affected paths.
#[derive(Clone)]
pub(crate) struct Index {
    root: Arc<Node>,
}

impl Default for Index {
    fn default() -> Self {
        Self {
            root: Arc::new(Node::Leaf(Vec::new())),
        }
    }
}

impl Index {
    pub fn get(&self, key: &[u8]) -> Option<&Record> {
        let mut node = self.root.as_ref();
        loop {
            match node {
                Node::Leaf(records) => {
                    return search(records, key).ok().map(|index| &records[index]);
                }
                Node::Branch(children) => node = &children[child_index(children, key)].node,
            }
        }
    }

    pub fn insert(&mut self, key: Bytes, value: Bytes) {
        if let Some(right) = Arc::make_mut(&mut self.root).insert(Record { key, value }) {
            self.root = Arc::new(Node::Branch(vec![
                Child::new(self.root.clone()),
                Child::new(Arc::new(right)),
            ]));
        }
    }

    pub fn remove(&mut self, key: &[u8]) -> bool {
        if !Arc::make_mut(&mut self.root).remove(key) {
            return false;
        }
        if let Node::Branch(children) = self.root.as_ref() {
            if let [only] = children.as_slice() {
                self.root = only.node.clone();
            }
        }
        true
    }

    pub fn scan(&self, start: Bound<&[u8]>, end: Bound<&[u8]>, limit: usize) -> Vec<Record> {
        let mut records = Vec::new();
        self.root.scan(start, end, limit, &mut records);
        records
    }
}

impl Node {
    fn first(&self) -> &Bytes {
        match self {
            Self::Leaf(records) => &records[0].key,
            Self::Branch(children) => &children[0].first,
        }
    }

    fn len(&self) -> usize {
        match self {
            Self::Leaf(records) => records.len(),
            Self::Branch(children) => children.len(),
        }
    }

    fn insert(&mut self, record: Record) -> Option<Self> {
        match self {
            Self::Leaf(records) => {
                match search(records, &record.key) {
                    Ok(index) => records[index].value = record.value,
                    Err(index) => records.insert(index, record),
                }
                split(records).map(Self::Leaf)
            }
            Self::Branch(children) => {
                let index = child_index(children, &record.key);
                let child = &mut children[index];
                let right = Arc::make_mut(&mut child.node).insert(record);
                child.update_first();
                if let Some(right) = right {
                    children.insert(index + 1, Child::new(Arc::new(right)));
                }
                split(children).map(Self::Branch)
            }
        }
    }

    fn remove(&mut self, key: &[u8]) -> bool {
        match self {
            Self::Leaf(records) => {
                let Ok(index) = search(records, key) else {
                    return false;
                };
                records.remove(index);
            }
            Self::Branch(children) => {
                let index = child_index(children, key);
                let child = &mut children[index];
                if !Arc::make_mut(&mut child.node).remove(key) {
                    return false;
                }
                if child.node.len() < MIN_ITEMS {
                    repair(children, index);
                } else {
                    child.update_first();
                }
            }
        }
        true
    }

    fn scan(&self, start: Bound<&[u8]>, end: Bound<&[u8]>, limit: usize, result: &mut Vec<Record>) {
        match self {
            Self::Leaf(records) => {
                let first = records.partition_point(|record| match start {
                    Bound::Included(start) => record.key.as_ref() < start,
                    Bound::Excluded(start) => record.key.as_ref() <= start,
                    Bound::Unbounded => false,
                });
                let remaining = limit - result.len();
                result.extend(
                    records[first..]
                        .iter()
                        .take(remaining)
                        .take_while(|record| within_end(&record.key, end))
                        .cloned(),
                );
            }
            Self::Branch(children) => {
                let first = match start {
                    Bound::Included(start) | Bound::Excluded(start) => child_index(children, start),
                    Bound::Unbounded => 0,
                };
                for child in &children[first..] {
                    if result.len() == limit || !within_end(&child.first, end) {
                        break;
                    }
                    child.node.scan(start, end, limit, result);
                }
            }
        }
    }
}

fn search(records: &[Record], key: &[u8]) -> Result<usize, usize> {
    records.binary_search_by(|record| record.key.as_ref().cmp(key))
}

fn child_index(children: &[Child], key: &[u8]) -> usize {
    children
        .partition_point(|child| child.first.as_ref() <= key)
        .saturating_sub(1)
}

fn split<T>(items: &mut Vec<T>) -> Option<Vec<T>> {
    (items.len() > MAX_ITEMS).then(|| items.split_off(items.len() / 2))
}

fn repair(children: &mut Vec<Child>, index: usize) {
    let left_index = index.saturating_sub(1);
    let right_index = left_index + 1;
    if children[left_index].node.len() + children[right_index].node.len() <= MAX_ITEMS {
        let right = children.remove(right_index);
        let left = &mut children[left_index];
        match (Arc::make_mut(&mut left.node), right.node.as_ref()) {
            (Node::Leaf(left), Node::Leaf(right)) => left.extend_from_slice(right),
            (Node::Branch(left), Node::Branch(right)) => left.extend_from_slice(right),
            _ => unreachable!("siblings have the same depth"),
        }
        left.update_first();
    } else {
        let (prefix, suffix) = children.split_at_mut(right_index);
        let left = &mut prefix[left_index];
        let right = &mut suffix[0];
        match (
            Arc::make_mut(&mut left.node),
            Arc::make_mut(&mut right.node),
        ) {
            (Node::Leaf(left), Node::Leaf(right)) => borrow_one(left, right),
            (Node::Branch(left), Node::Branch(right)) => borrow_one(left, right),
            _ => unreachable!("siblings have the same depth"),
        }
        left.update_first();
        right.update_first();
    }
}

fn borrow_one<T>(left: &mut Vec<T>, right: &mut Vec<T>) {
    if left.len() < MIN_ITEMS {
        left.push(right.remove(0));
    } else {
        right.insert(0, left.pop().expect("left sibling can lend an item"));
    }
}

fn within_end(key: &[u8], end: Bound<&[u8]>) -> bool {
    match end {
        Bound::Included(end) => key <= end,
        Bound::Excluded(end) => key < end,
        Bound::Unbounded => true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    fn verify_structure(node: &Node, root: bool) -> usize {
        assert!(node.len() <= MAX_ITEMS);
        if !root {
            assert!(node.len() >= MIN_ITEMS);
        }
        match node {
            Node::Leaf(records) => {
                assert!(records.windows(2).all(|pair| pair[0].key < pair[1].key));
                0
            }
            Node::Branch(children) => {
                assert!(children.len() > 1);
                assert!(children
                    .windows(2)
                    .all(|pair| pair[0].first < pair[1].first));
                let depth = verify_structure(&children[0].node, false);
                for child in children {
                    assert_eq!(&child.first, child.node.first());
                    assert_eq!(verify_structure(&child.node, false), depth);
                }
                depth + 1
            }
        }
    }

    fn rows(index: &Index) -> Vec<(Bytes, Bytes)> {
        index
            .scan(Bound::Unbounded, Bound::Unbounded, usize::MAX)
            .into_iter()
            .map(|record| (record.key, record.value))
            .collect()
    }

    #[test]
    fn split_merge_and_range_scans_match_an_ordered_map() {
        let mut index = Index::default();
        let mut reference = BTreeMap::new();
        for i in 0..4096u32 {
            let key = Bytes::copy_from_slice(&((i * 1597) % 4096).to_be_bytes());
            let value = Bytes::copy_from_slice(&i.to_be_bytes());
            index.insert(key.clone(), value.clone());
            reference.insert(key, value);
        }
        assert!(verify_structure(&index.root, true) >= 2);
        assert_eq!(
            rows(&index),
            reference.clone().into_iter().collect::<Vec<_>>()
        );

        let snapshot = index.clone();
        let original = reference.clone();
        let start = 249u32.to_be_bytes();
        let end = 400u32.to_be_bytes();
        let expected: Vec<_> = reference
            .iter()
            .filter(|(key, _)| key.as_ref() > start.as_slice() && key.as_ref() <= end.as_slice())
            .take(70)
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        let range: Vec<_> = index
            .scan(Bound::Excluded(&start), Bound::Included(&end), 70)
            .into_iter()
            .map(|record| (record.key, record.value))
            .collect();
        assert_eq!(range, expected);

        for i in 0..4096u32 {
            let key = ((i * 2017) % 4096).to_be_bytes();
            assert_eq!(
                index.get(&key).map(|record| &record.value),
                reference.get(&key[..])
            );
            assert!(index.remove(&key));
            assert!(!index.remove(&key));
            reference.remove(&key[..]);
            if i % 128 == 0 {
                verify_structure(&index.root, true);
                assert_eq!(
                    rows(&index),
                    reference.clone().into_iter().collect::<Vec<_>>()
                );
            }
        }
        assert_eq!(verify_structure(&index.root, true), 0);
        assert!(rows(&index).is_empty());
        assert_eq!(rows(&snapshot), original.into_iter().collect::<Vec<_>>());
    }
}
