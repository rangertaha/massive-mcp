//! Core of `massive`: configuration, the Flat Files client, CSV -> Parquet
//! conversion, the on-disk lake, sync orchestration and the DataFusion engine.
//!
//! Module map:
//! - [`config`]    config file + env overrides
//! - [`catalog`]   dataset definitions (table name, S3 prefix, schema)
//! - [`flatfiles`] S3 listing / download
//! - [`convert`]   csv.gz -> sorted zstd Parquet
//! - [`lake`]      on-disk layout + manifest
//! - [`live`]      WebSocket feeds ingested into the lake (`massive live`)
//! - [`news`]      news articles from the REST API, as the `news` table
//! - [`remote`]    the lake in cloud object storage (S3, GCS, Azure)
//! - [`backup`]    incremental mirror to/from external drives
//! - [`sync`]      plan/run with bounded concurrency and progress events
//! - [`export`]    copy tables / date ranges to a directory (e.g. external drive)
//! - [`engine`]    DataFusion session, read-only SQL, exports

pub mod access;
pub mod analysis;
pub mod analytics;
pub mod backup;
pub mod catalog;
pub mod config;
pub mod convert;
pub mod doctor;
pub mod engine;
pub mod export;
pub mod flatfiles;
pub mod format;
pub mod lake;
pub mod live;
pub mod news;
pub mod prune;
pub mod remote;
pub mod screens;
pub mod sync;
pub mod verify;

pub use datafusion;

pub use config::Config;
pub use engine::{Engine, QueryResult};
pub use sync::{SyncRequest, Syncer};
