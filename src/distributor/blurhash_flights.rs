//! Coordinate only currently running calculations for the same cache key.

use crate::distributor::blurhash_cache::CoverMetadata;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, Weak},
};

type Value = CoverMetadata;
type Calculation = tokio::sync::Mutex<Option<Value>>;

#[derive(Default)]
pub(crate) struct Flights {
    entries: Mutex<HashMap<String, Weak<Calculation>>>,
}

pub(crate) struct Lease {
    key: String,
    flights: Arc<Flights>,
    pub(crate) calculation: Arc<Calculation>,
}

impl Flights {
    pub(crate) fn acquire(self: &Arc<Self>, key: &str) -> Lease {
        let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        let calculation = entries.get(key).and_then(Weak::upgrade).unwrap_or_else(|| {
            let calculation = Arc::new(tokio::sync::Mutex::new(None));
            entries.insert(key.to_owned(), Arc::downgrade(&calculation));
            calculation
        });
        Lease {
            key: key.to_owned(),
            flights: self.clone(),
            calculation,
        }
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        let mut entries = self
            .flights
            .entries
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if Arc::strong_count(&self.calculation) == 1
            && entries
                .get(&self.key)
                .is_some_and(|entry| entry.ptr_eq(&Arc::downgrade(&self.calculation)))
        {
            entries.remove(&self.key);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn different_keys_do_not_block_and_leases_are_removed() {
        let flights = Arc::new(Flights::default());
        let first = flights.acquire("first");
        let same = flights.acquire("first");
        assert!(Arc::ptr_eq(&first.calculation, &same.calculation));
        let lock = first.calculation.lock().await;
        let second = flights.acquire("second");
        let second_lock =
            tokio::time::timeout(Duration::from_millis(100), second.calculation.lock())
                .await
                .unwrap();
        drop(second_lock);
        drop(second);
        drop(lock);
        drop(first);
        assert_eq!(flights.entries.lock().unwrap().len(), 1);
        drop(same);
        assert!(flights.entries.lock().unwrap().is_empty());
    }
}
