//! Linear algebra, 3D geometry, text analysis and machine learning, as plain
//! Rust functions and as DataFusion SQL functions.
//!
//! In SQL a vector is a list (`[1, 2, 3]`) and a matrix a list of rows
//! (`[[1, 2], [3, 4]]`). `array_agg([x, y] ORDER BY date)` turns query rows
//! into a matrix. A NULL argument, or a result that doesn't exist (the
//! inverse of a singular matrix), is NULL.

pub mod calculus;
pub mod geometry;
pub mod linalg;
pub mod model;
pub mod nn;
pub mod probability;
pub mod series;
pub mod sql;
pub mod text;

pub use model::{Model, Spec, Store};
