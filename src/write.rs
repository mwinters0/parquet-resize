//! `write`, end to end (`docs/spec.md`, "Writing", "Verifying" and "Memory and threads" on free
//! space): the checks before anything is written, then each output in order (a kept file
//! placed, or a rewritten one assembled), each verified as soon as it is written, the order
//! across outputs, and the rename into place, all or nothing.
//!
//! Every file the run creates is tracked by a [`TempFiles`], so an error or a stop removes them
//! all, and nothing has a final name until every output is verified. Pass 1 (re-encoding into
//! staging) is not implemented yet: a plan that needs it is refused before anything is
//! touched.

use std::os::unix::fs::MetadataExt;
use std::path::PathBuf;
use std::time::Instant;

use crate::assemble::{OutputMetadata, Reader, Sources, assemble};
use crate::error::{Error, Result};
use crate::files::{SpaceNeed, TempFiles, check_free_space, place_kept, temp_name};
use crate::footers::Inputs;
use crate::limits::Limits;
use crate::manifest::{How, Manifest};
use crate::options::{Options, WriteOptions};
use crate::plan::{OutputKind, Plan, UnitSource, union};
use crate::signals::Stop;
use crate::sort::Bounds;
use crate::verify::{check_order, verify_kept, verify_rewritten};

/// One output, written and verified: what the progress line reports.
#[derive(Debug, Clone, PartialEq)]
pub struct Progress<'a> {
    /// The output's 0-based index.
    pub index: usize,
    pub name: &'a str,
    pub how: How,
    pub row_groups: usize,
    /// The file's size.
    pub bytes: u64,
    pub seconds: f64,
}

impl std::fmt::Display for Progress<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let how = match self.how {
            How::Rewritten => "rewritten",
            How::Kept => "kept",
            How::Hardlink => "kept, hard link",
            How::Reflink => "kept, reflink",
            How::Copy => "kept, copy",
        };
        write!(
            f,
            "wrote {} ({how}): {} row group(s), {} bytes, {:.2}s",
            self.name, self.row_groups, self.bytes, self.seconds
        )
    }
}

/// Writes, verifies and renames into place every output of `plan`, and returns the manifest
/// with exact figures. Calls `progress` once per output, after it is written and verified.
/// Checks `stop` between outputs and at every chunk. On any error nothing is left under a final
/// name, and every temp file is removed.
pub fn write(
    inputs: &Inputs,
    options: &Options,
    write: &WriteOptions,
    plan: &Plan,
    limits: &Limits,
    stop: &Stop,
    progress: &mut dyn FnMut(&Progress),
) -> Result<Manifest> {
    let mut manifest = Manifest::from_plan(plan, inputs, options, limits);
    if plan
        .units
        .iter()
        .any(|u| matches!(u.source, UnitSource::Staged { .. }))
    {
        return Err(Error::NotImplemented("re-encoding (pass 1)"));
    }
    if plan.outputs.is_empty() {
        return Ok(manifest);
    }
    let rewriting = plan
        .outputs
        .iter()
        .any(|o| matches!(o.kind, OutputKind::Rewritten { .. }));
    let metadata = rewriting.then(|| OutputMetadata::new(inputs)).transpose()?;
    let names: Vec<String> = (1..=plan.outputs.len())
        .map(|k| write.name.render(k))
        .collect();
    preflight(inputs, write, plan, &names)?;
    stop.check()?;

    let schema = &inputs.file_level.schema;
    let properties = metadata.as_ref().map(OutputMetadata::properties);
    let sources = Sources::new(inputs, plan.classification.decode_runs.len());
    let mut reader = Reader::new();
    let mut temps = TempFiles::new();
    let mut renames: Vec<(PathBuf, PathBuf)> = Vec::with_capacity(names.len());
    let mut bounds: Vec<(String, Bounds)> = Vec::new();
    for (k, output) in plan.outputs.iter().enumerate() {
        stop.check()?;
        let started = Instant::now();
        let name = &names[k];
        let temp = write.out_dir.join(temp_name(name));
        let (how, row_groups, bytes, output_bounds) = match &output.kind {
            OutputKind::Kept { input } => {
                reader.close();
                let file = &inputs.files[*input];
                let placement = place_kept(&file.path, &temp, &mut temps, stop)?;
                verify_kept(name, &file.path, &temp, placement, stop)?;
                let how = match placement {
                    crate::files::Placement::Hardlink => How::Hardlink,
                    crate::files::Placement::Reflink => How::Reflink,
                    crate::files::Placement::Copy(_) => How::Copy,
                };
                let b = file
                    .row_groups
                    .iter()
                    .filter_map(|rg| rg.first_sort.clone())
                    .reduce(|a, b| union(&a, &b));
                (how, file.row_groups.len(), file.bytes, b)
            }
            OutputKind::Rewritten { units } => {
                let metadata = metadata.as_ref().expect("built when rewriting");
                let file = temps.create(&temp)?;
                let written = assemble(
                    &file,
                    &temp,
                    &plan.units[units.clone()],
                    &sources,
                    &mut reader,
                    schema,
                    properties.clone().expect("built when rewriting"),
                    stop,
                )?;
                file.sync_all()
                    .map_err(|e| Error::io("can't fsync", &temp, e))?;
                drop(file);
                let b = verify_rewritten(
                    &temp,
                    name,
                    &written,
                    metadata,
                    schema,
                    inputs.order.as_ref(),
                    stop,
                )?;
                (How::Rewritten, written.row_groups.len(), written.bytes, b)
            }
        };
        if let Some(b) = output_bounds {
            bounds.push((name.clone(), b));
        }
        manifest.set_written(k, how, bytes);
        progress(&Progress {
            index: k,
            name,
            how,
            row_groups,
            bytes,
            seconds: started.elapsed().as_secs_f64(),
        });
        renames.push((temp, write.out_dir.join(name)));
    }
    reader.close();
    if let Some(order) = &inputs.order {
        check_order(&bounds, order)?;
    }
    stop.check()?;
    temps.commit(&renames, &write.out_dir)?;
    Ok(manifest)
}

/// The checks before anything is written: `--out-dir` is a directory, no output's final or
/// temp name exists in it (usage error, exit 2), and there is room for what is written
/// (exit 5).
fn preflight(inputs: &Inputs, write: &WriteOptions, plan: &Plan, names: &[String]) -> Result<()> {
    let dir = &write.out_dir;
    let meta = std::fs::metadata(dir).map_err(|e| Error::io("can't use --out-dir", dir, e))?;
    if !meta.is_dir() {
        return Err(Error::Usage(format!(
            "--out-dir {} is not a directory",
            dir.display()
        )));
    }
    let exists = |name: &str| std::fs::symlink_metadata(dir.join(name)).is_ok();
    let taken: Vec<&String> = names.iter().filter(|n| exists(n)).collect();
    if let Some(first) = taken.first() {
        return Err(Error::Usage(format!(
            "{} output name(s) already exist in --out-dir {}, e.g. {first}; the tool never \
             replaces a file. Remove them, or choose another --out-dir or --name",
            taken.len(),
            dir.display()
        )));
    }
    if let Some(stale) = names.iter().map(|n| temp_name(n)).find(|t| exists(t)) {
        return Err(Error::Usage(format!(
            "temp file {stale} already exists in --out-dir {}: another run is writing there, \
             or one was killed before it could remove it, in which case remove it",
            dir.display()
        )));
    }

    // Rewritten outputs, and kept files on another filesystem, which are copied.
    let mut out_bytes = 0u64;
    for output in &plan.outputs {
        let bytes = match &output.kind {
            OutputKind::Rewritten { .. } => output.bytes,
            OutputKind::Kept { input } => {
                let path = &inputs.files[*input].path;
                let dev = std::fs::metadata(path)
                    .map_err(|e| Error::io("can't stat", path, e))?
                    .dev();
                if dev == meta.dev() { 0 } else { output.bytes }
            }
        };
        out_bytes = out_bytes.saturating_add(bytes);
    }
    check_free_space(&[SpaceNeed {
        dir: dir.clone(),
        option: "--out-dir",
        bytes: out_bytes,
    }])
}
