//! Outcome type shared by object removal actors.
// Rust guideline compliant 2026-02-21

/// Result of attempting to delete one exact object.
#[cfg(feature = "remote")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LocalRemovalOutcome {
    /// Object was verified and deleted.
    Deleted,
    /// Object was already absent at the target path.
    Absent,
}
