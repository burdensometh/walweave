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
        if result.is_err() {
            self.uncertain.store(true, Ordering::Release);
        }
        result
    }
}
