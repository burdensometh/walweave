use std::fmt;
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::{Error, Result};

pub const BOUNDARY_EXIT_STATUS: i32 = 86;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Boundary {
    ValuesSynced,
    WalSynced,
    RunSynced,
    CatalogPublished,
    RelocationValuesSynced,
    RelocationWalSynced,
    BeforeSegmentDelete,
    SegmentDeleted,
}

impl Boundary {
    pub const ALL: [Self; 8] = [
        Self::ValuesSynced,
        Self::WalSynced,
        Self::RunSynced,
        Self::CatalogPublished,
        Self::RelocationValuesSynced,
        Self::RelocationWalSynced,
        Self::BeforeSegmentDelete,
        Self::SegmentDeleted,
    ];

    pub const fn name(self) -> &'static str {
        match self {
            Self::ValuesSynced => "values-synced",
            Self::WalSynced => "wal-synced",
            Self::RunSynced => "run-synced",
            Self::CatalogPublished => "catalog-published",
            Self::RelocationValuesSynced => "relocation-values-synced",
            Self::RelocationWalSynced => "relocation-wal-synced",
            Self::BeforeSegmentDelete => "before-segment-delete",
            Self::SegmentDeleted => "segment-deleted",
        }
    }
}

impl fmt::Display for Boundary {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

impl FromStr for Boundary {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        Self::ALL
            .into_iter()
            .find(|boundary| boundary.name() == value)
            .ok_or_else(|| Error::invalid(format!("unknown persistence boundary {value}")))
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StopAt(pub Boundary);

pub(super) struct Control {
    stop: Option<StopAt>,
    entered: AtomicBool,
}

impl Control {
    pub(super) fn new(stop: Option<StopAt>) -> Self {
        Self { stop, entered: AtomicBool::new(false) }
    }

    pub(super) fn arrive(&self, boundary: Boundary) {
        if self.stop == Some(StopAt(boundary)) && !self.entered.swap(true, Ordering::AcqRel) {
            eprintln!("walweave: exiting at persistence boundary {boundary}");
            std::process::exit(BOUNDARY_EXIT_STATUS);
        }
    }
}
