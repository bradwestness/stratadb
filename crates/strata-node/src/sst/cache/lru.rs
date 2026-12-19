use std::{collections::VecDeque, sync::Arc};

struct Entry<K, V> {
    key: K,
    value: Arc<V>,
    weight: usize,
}

/// Least recently used entries are at the front of the bounded queue.
pub(super) struct Lru<K, V> {
    entries: VecDeque<Entry<K, V>>,
    weight: usize,
    max_entries: usize,
    max_weight: usize,
}

impl<K: Eq, V> Lru<K, V> {
    pub(super) fn new(max_entries: usize, max_weight: usize) -> Self {
        Self {
            entries: VecDeque::new(),
            weight: 0,
            max_entries,
            max_weight,
        }
    }

    pub(super) fn get(&mut self, key: &K) -> Option<Arc<V>> {
        let index = self.entries.iter().position(|entry| &entry.key == key)?;
        let entry = self.entries.remove(index)?;
        let value = Arc::clone(&entry.value);
        self.entries.push_back(entry);
        Some(value)
    }

    pub(super) fn insert(&mut self, key: K, value: Arc<V>, weight: usize) {
        let Some(remaining) = self.max_weight.checked_sub(weight) else {
            return;
        };
        if self.max_entries == 0 || self.get(&key).is_some() {
            return;
        }
        while self.entries.len() >= self.max_entries || self.weight > remaining {
            let Some(evicted) = self.entries.pop_front() else {
                break;
            };
            self.weight -= evicted.weight;
        }
        self.entries.push_back(Entry { key, value, weight });
        self.weight += weight;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn evicts_untouched_entries_to_stay_within_both_limits() {
        let mut cache = Lru::new(2, 5);
        cache.insert(1, Arc::new("first"), 2);
        cache.insert(2, Arc::new("second"), 2);
        assert!(cache.get(&1).is_some());
        cache.insert(3, Arc::new("third"), 1);
        assert!(cache.get(&2).is_none());
        assert_eq!(cache.weight, 3);

        cache.insert(4, Arc::new("fourth"), 5);
        assert!(cache.get(&1).is_none());
        assert!(cache.get(&3).is_none());
        assert_eq!(cache.weight, 5);
    }

    #[test]
    fn oversized_and_duplicate_insertions_preserve_existing_entries() {
        let mut cache = Lru::new(2, 3);
        cache.insert(1, Arc::new("first"), 1);
        cache.insert(2, Arc::new("second"), 2);
        cache.insert(3, Arc::new("oversized"), 4);
        cache.insert(1, Arc::new("duplicate"), 3);
        assert_eq!(*cache.get(&1).unwrap(), "first");
        assert!(cache.get(&2).is_some());
        assert!(cache.get(&3).is_none());
        assert_eq!(cache.weight, 3);
    }
}
