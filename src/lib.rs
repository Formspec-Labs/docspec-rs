// Rust guideline compliant 2026-02-21
//! Recoverable dataset operations backed by an injected Iceberg catalog.
//!
//! Lifecycle records live in Iceberg. The catalog database contains only native
//! catalog bookkeeping. Application selection is distinct from native table heads.

pub mod budget;
pub mod catalog;
mod disjoint_set;
pub mod engine;
pub mod error;
pub mod evidence;
pub mod export;
pub mod http;
pub mod job;
pub mod json_admission;
pub mod leaf_anchors;
pub mod model;
pub mod nquads;
pub mod owner_worker;
mod progress;
mod query;
pub mod restore;
pub mod storage;

#[doc(inline)]
pub use catalog::LifecycleCompactionResult;
#[doc(inline)]
pub use engine::BackendCapability;
#[doc(inline)]
pub use engine::Engine;
#[doc(inline)]
pub use error::{Error, ErrorKind, Result};
#[doc(inline)]
pub use model::{
    AggregateField, AggregateFunction, AggregateTransform, AggregationDefinition, BinaryOp,
    CaseWhen, ComparisonOp, JoinCardinality, JoinDefinition, JoinField, JoinKey, JoinKind,
    JoinSide, JoinTransform, LiteralValue, NullMatching, NullOrdering, Predicate, RefreshMode,
    RefreshPolicy, RefreshSpec, RefreshTransform, ScalarExpr, SortColumn, SortDirection,
    UpdateMergeSpec, UpdateMergeStrategy, UpdateSpec,
};
