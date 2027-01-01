//! Live counters belong to one worker attempt. Reading them does no I/O.
//! Durable state (including retries) always comes from the queue.
use crate::loader::dedup::commit::WriteProgress;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};
use uuid::Uuid;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Phase {
    #[default]
    Restoring,
    Checking,
    Unpacking,
    CheckingJar,
    Preparing,
    Storing,
    Waiting,
    Retrying,
    Publishing,
}

#[derive(Clone, Copy, Default, serde::Serialize)]
pub(super) struct Work {
    pub phase: Phase,
    pub attempt: u32,
    pub elapsed_seconds: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub processed_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub files: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub verified_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub write_bytes: Option<u64>,
}

#[derive(Default)]
pub(super) struct Registry(Mutex<HashMap<Uuid, Meter>>);

#[derive(Clone, Default)]
pub(super) struct Meter {
    current: Arc<Mutex<Work>>,
    pub writes: WriteProgress,
}

impl Meter {
    pub fn report(&self, phase: Phase, bytes: Option<u64>, files: Option<u64>) {
        let mut work = self.current.lock().unwrap_or_else(|e| e.into_inner());
        work.phase = phase;
        work.processed_bytes = bytes;
        work.files = files;
    }

    pub fn storing(&self) {
        let mut work = self.current.lock().unwrap_or_else(|e| e.into_inner());
        work.phase = Phase::Storing;
        work.processed_bytes = None;
    }
}

pub(super) struct Registration {
    registry: Arc<Registry>,
    id: Uuid,
    pub meter: Meter,
}

impl Drop for Registration {
    fn drop(&mut self) {
        let mut jobs = self.registry.0.lock().unwrap_or_else(|e| e.into_inner());
        if jobs
            .get(&self.id)
            .is_some_and(|m| Arc::ptr_eq(&m.current, &self.meter.current))
        {
            jobs.remove(&self.id);
        }
    }
}

impl Registry {
    pub fn start(self: &Arc<Self>, id: Uuid, attempt: u32) -> Registration {
        let meter = Meter {
            current: Arc::new(Mutex::new(Work {
                attempt,
                ..Work::default()
            })),
            writes: WriteProgress::default(),
        };
        self.0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(id, meter.clone());
        Registration {
            id,
            meter,
            registry: self.clone(),
        }
    }

    pub fn meter(&self, id: Uuid) -> Option<Meter> {
        self.0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&id)
            .cloned()
    }

    pub fn snapshot(&self, id: Uuid, attempt: u32) -> Option<Work> {
        let meter = self.meter(id)?;
        let mut work = *meter.current.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(bytes) = meter.writes.snapshot() {
            work.phase = Phase::Storing;
            work.verified_bytes = Some(bytes.verified);
            work.write_bytes = Some(bytes.total);
        }
        (attempt == work.attempt).then_some(work)
    }
}

#[cfg(test)]
#[path = "../../../../tests/unit/loader/work_progress.rs"]
mod tests;
