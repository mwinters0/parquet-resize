//! Pass 1: re-encoding the row groups that must change (a codec change, or row-group resizing
//! when asked for) into staging files, with column settings that mirror the inputs
//! (`docs/spec.md`, "Re-encoding").
