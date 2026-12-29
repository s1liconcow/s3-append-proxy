//! Where each block of a volume is stored. Copies share what they have in common, so
//! that every reader can keep the map it began with.
use std::sync::Arc;

const LEAF: usize = 512;

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Place {
    pub object: u32,
    pub offset: u32,
}

const NONE: Place = Place {
    object: u32::MAX,
    offset: 0,
};

#[derive(Clone, Default)]
pub struct Map(Vec<Option<Arc<[Place; LEAF]>>>);

impl Map {
    pub fn get(&self, block: u32) -> Option<Place> {
        let leaf = self.0.get(block as usize / LEAF)?.as_ref()?;
        Some(leaf[block as usize % LEAF]).filter(|place| *place != NONE)
    }

    pub fn insert(&mut self, block: u32, place: Place) {
        let i = block as usize / LEAF;
        if self.0.len() <= i {
            self.0.resize(i + 1, None);
        }
        let leaf = self.0[i].get_or_insert_with(|| Arc::new([NONE; LEAF]));
        Arc::make_mut(leaf)[block as usize % LEAF] = place;
    }

    /// Forget all blocks from `end`.
    pub fn truncate(&mut self, end: u32) {
        let end = end as usize;
        self.0.truncate(end.div_ceil(LEAF));
        if let (Some(Some(leaf)), 1..) = (self.0.get_mut(end / LEAF), end % LEAF) {
            Arc::make_mut(leaf)[end % LEAF..].fill(NONE);
        }
    }

    /// The blocks from `first`, in order.
    pub fn iter_from(&self, first: u32) -> impl Iterator<Item = (u32, Place)> + '_ {
        let start = first as usize / LEAF;
        let leaves = self.0.iter().enumerate().skip(start);
        let leaves = leaves.filter_map(|(i, leaf)| Some((i, leaf.as_ref()?)));
        leaves
            .flat_map(|(i, leaf)| (0..).zip(leaf.iter()).map(move |(j, p)| (i * LEAF + j, *p)))
            .map(|(block, place)| (block as u32, place))
            .filter(move |&(block, place)| block >= first && place != NONE)
    }

    pub fn iter(&self) -> impl Iterator<Item = (u32, Place)> + '_ {
        self.iter_from(0)
    }

    pub fn update(&mut self, change: impl Fn(&mut Place)) {
        for leaf in self.0.iter_mut().flatten() {
            let places = Arc::make_mut(leaf).iter_mut();
            places.filter(|place| **place != NONE).for_each(&change);
        }
    }
}

/// A set of block numbers.
#[derive(Clone, Default)]
pub struct Blocks(Vec<u64>);

impl Blocks {
    pub fn insert(&mut self, block: u32) {
        let i = block as usize / 64;
        if self.0.len() <= i {
            self.0.resize(i + 1, 0);
        }
        self.0[i] |= 1 << (block % 64);
    }

    pub fn contains(&self, block: u32) -> bool {
        let word = self.0.get(block as usize / 64);
        word.is_some_and(|word| word >> (block % 64) & 1 == 1)
    }

    pub fn clear(&mut self) {
        self.0.clear();
    }

    pub fn iter(&self) -> impl Iterator<Item = u32> + '_ {
        (0u32..).zip(&self.0).flat_map(|(i, &word)| {
            let rest = std::iter::successors(Some(word), |word| Some(word & word.wrapping_sub(1)));
            rest.take_while(|&word| word != 0)
                .map(move |word| i * 64 + word.trailing_zeros())
        })
    }

    /// First block and number of blocks of each stretch.
    pub fn runs(&self) -> Vec<(u32, u32)> {
        let mut runs: Vec<(u32, u32)> = Vec::new();
        for block in self.iter() {
            match runs.last_mut() {
                Some((first, n)) if *first + *n == block => *n += 1,
                _ => runs.push((block, 1)),
            }
        }
        runs
    }

    pub fn from_runs(runs: &[(u32, u32)]) -> Self {
        let mut blocks = Self::default();
        for &(first, n) in runs {
            (first..first.saturating_add(n)).for_each(|block| blocks.insert(block));
        }
        blocks
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn copies_do_not_change() {
        let place = |object| Place { object, offset: 5 };
        let mut map = Map::default();
        for block in [0, 511, 512, 1500, 1536] {
            map.insert(block, place(block));
        }
        let copy = map.clone();
        map.insert(511, place(9));
        map.truncate(1500);
        map.update(|place| place.object += 1);
        let list = |map: &Map, first| -> Vec<_> {
            let places = map.iter_from(first);
            places.map(|(block, place)| (block, place.object)).collect()
        };
        assert_eq!(list(&map, 1), [(511, 10), (512, 513)]);
        assert_eq!(list(&copy, 511).len(), 4);
        assert_eq!((copy.get(511), copy.get(1)), (Some(place(511)), None));
        map.truncate(512);
        assert_eq!(list(&map, 0), [(0, 1), (511, 10)]);
    }

    #[test]
    fn runs_describe_a_set() {
        let mut blocks = Blocks::default();
        for block in [63, 64, 65, 3, 200] {
            blocks.insert(block);
        }
        let runs = blocks.runs();
        assert_eq!(runs, [(3, 1), (63, 3), (200, 1)]);
        assert!(Blocks::from_runs(&runs).iter().eq([3, 63, 64, 65, 200]));
    }
}
