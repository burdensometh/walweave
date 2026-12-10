use std::sync::atomic::{AtomicBool, Ordering};

use crate::{Error, Result};

pub(super) struct Health {
    uncertain: AtomicBool,
}

impl Health {
    pub(super) fn initial() -> Self {
        Self { uncertain: AtomicBool::new(false) }
    }

    pub(super) fn available(&self) -> bool {
        !self.uncertain.load(Ordering::Acquire)
    }

    pub(super) fn ensure(&self) -> Result<()> {
        if self.available() {
            Ok(())
        } else {
            Err(Error::Unavailable("store needs reopening after a persistence error".into()))
        }
    }

    pub(super) fn write<T>(&self, operation: impl FnOnce() -> Result<T>) -> Result<T> {
        self.ensure()?;
        let result = operation();
        // Only durability or integrity failures leave the in-memory view
        // uncertain. Deterministic rejections (invalid, missing, conflict,
        // limit) leave the store consistent and usable.
        if result.as_ref().is_err_and(|error| error.is_persistence()) {
            self.uncertain.store(true, Ordering::Release);
        }
        result
    }
}
