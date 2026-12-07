//! `parquet-resize`: rewrite an ordered run of Parquet files into files of a target size.
//!
//! The design is `docs/spec.md`. In outline: read every input's footer ([`footers`]), plan which
//! files are kept and where the others are cut ([`plan`]), re-encode what must be re-encoded
//! into staging ([`normalize`]), assemble the outputs by byte copy ([`assemble`]), verify them
//! ([`verify`]), and rename them into place all at once. [`limits`] discovers the memory and
//! CPU limits that re-encoding budgets against.

pub mod assemble;
pub mod footers;
pub mod limits;
pub mod normalize;
pub mod plan;
pub mod verify;
