//! `write`, end to end (`docs/spec.md`, "Writing", "Verifying" and "Memory and threads" on free
//! space): the checks before anything is written, pass 1 (re-encoding into staging), the plan
//! again over the exact staged row groups, then each output in order (a kept file placed, or a
//! rewritten one assembled), each verified as soon as it is written, the order across outputs,
//! and the rename into place, all or nothing.
//!
//! Every file the run creates is tracked by a [`TempFiles`], so an error or a stop removes them
//! all, and nothing has a final name until every output is verified. A staging file is removed
//! as soon as pass 2 has copied its last row group. Row-group resizing is not implemented yet:
//! a plan that needs it is refused before anything is touched.

use std::os::unix::fs::MetadataExt;
use std::path::PathBuf;
use std::time::Instant;

use crate::assemble::{OutputMetadata, Reader, Sources, assemble};
use crate::error::{Error, Result};
use crate::files::{SpaceNeed, TempFiles, check_free_space, place_kept, temp_name};
use crate::footers::Inputs;
use crate::limits::Limits;
use crate::manifest::{How, Manifest};
use crate::normalize::{self, Staged};
use crate::options::{Options, WriteOptions};
use crate::plan::{DecodeKind, OutputKind, Plan, UnitSource, union};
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

/// What `write` reports as it goes: each decode run staged, then each output written.
#[derive(Debug, Clone, PartialEq)]
pub enum Event<'a> {
    Staged(Staged<'a>),
    Wrote(Progress<'a>),
}

impl std::fmt::Display for Event<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Event::Staged(s) => s.fmt(f),
            Event::Wrote(p) => p.fmt(f),
        }
    }
}

/// Writes, verifies and renames into place every output of `plan`, and returns the manifest
/// with exact figures. Pass 1 stages the plan's decode runs first, and the outputs are planned
/// again over what it staged. Calls `progress` once per decode run staged and once per output,
/// after it is written and verified. Checks `stop` between outputs, at every chunk, and in pass
/// 1 at every batch and page. On any error nothing is left under a final name, and every temp
/// and staging file is removed.
pub fn write(
    inputs: &Inputs,
    options: &Options,
    write: &WriteOptions,
    plan: &Plan,
    limits: &Limits,
    stop: &Stop,
    progress: &mut dyn FnMut(&Event),
) -> Result<Manifest> {
    let decode_runs = &plan.classification.decode_runs;
    if decode_runs
        .iter()
        .any(|r| matches!(r.kind, DecodeKind::Resize { .. }))
    {
        return Err(Error::NotImplemented("row-group resizing (pass 1)"));
    }
    normalize::check_codecs(inputs, &plan.classification, options)?;
    if plan.outputs.is_empty() {
        return Ok(Manifest::from_plan(plan, inputs, options, limits));
    }
    let rewriting = plan
        .outputs
        .iter()
        .any(|o| matches!(o.kind, OutputKind::Rewritten { .. }));
    let metadata = rewriting.then(|| OutputMetadata::new(inputs)).transpose()?;
    let names = render_names(write, plan);
    check_names(write, &names)?;
    let staging = normalize::staging_bytes(inputs, &plan.classification, options);
    check_space(inputs, write, plan, staging)?;
    normalize::check_reencodable(inputs, &plan.classification)?;
    normalize::check_pages(inputs, &plan.classification, limits.memory_budget)?;
    stop.check()?;

    let mut temps = TempFiles::new();
    let staged = normalize::normalize(
        inputs,
        &plan.classification,
        options,
        &write.staging_dir,
        limits,
        &mut temps,
        stop,
        &mut |s| progress(&Event::Staged(s.clone())),
    )?;
    let replanned;
    let (plan, names) = if staged.is_empty() {
        (plan, names)
    } else {
        replanned = Plan::new(
            inputs,
            options,
            plan.classification.clone(),
            staged.iter().map(|s| s.units.clone()).collect(),
            false,
        );
        let names = render_names(write, &replanned);
        check_names(write, &names)?;
        check_space(inputs, write, &replanned, 0)?;
        (&replanned, names)
    };
    let staging_paths: Vec<String> = staged
        .iter()
        .map(|s| s.path.to_string_lossy().into_owned())
        .collect();
    let mut manifest = Manifest::from_plan_staged(plan, inputs, options, limits, &staging_paths);
    stop.check()?;

    let schema = &inputs.file_level.schema;
    let properties = metadata.as_ref().map(OutputMetadata::properties);
    let mut sources = Sources::new(inputs, decode_runs.len());
    // Per decode run: its staging file, and the index of the last unit copied from it.
    let mut pending: Vec<Option<(PathBuf, usize)>> = vec![None; decode_runs.len()];
    for (r, s) in staged.into_iter().enumerate() {
        sources.set_staging(r, s.source);
        let last = plan
            .units
            .iter()
            .rposition(|u| matches!(u.source, UnitSource::Staged { run, .. } if run == r));
        pending[r] = last.map(|l| (s.path, l));
    }
    let mut reader = Reader::new();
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
                // Staging files whose last row group this output copied are done with.
                for slot in &mut pending {
                    if slot.as_ref().is_some_and(|(_, last)| *last < units.end) {
                        let (path, _) = slot.take().expect("checked");
                        reader.close();
                        temps.remove(&path)?;
                    }
                }
                (How::Rewritten, written.row_groups.len(), written.bytes, b)
            }
        };
        if let Some(b) = output_bounds {
            bounds.push((name.clone(), b));
        }
        manifest.set_written(k, how, bytes);
        progress(&Event::Wrote(Progress {
            index: k,
            name,
            how,
            row_groups,
            bytes,
            seconds: started.elapsed().as_secs_f64(),
        }));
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

/// Each output's name, in order.
fn render_names(write: &WriteOptions, plan: &Plan) -> Vec<String> {
    (1..=plan.outputs.len())
        .map(|k| write.name.render(k))
        .collect()
}

/// Refuses (usage error, exit 2) if `--out-dir` is not a directory, or any output's final or
/// temp name exists in it.
fn check_names(write: &WriteOptions, names: &[String]) -> Result<()> {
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
    Ok(())
}

/// Refuses (out of space, exit 5) if there is no room for what is written: the rewritten
/// outputs and the kept files on another filesystem (which are copied) in `--out-dir`, and
/// `staging` bytes in `--staging-dir`.
fn check_space(inputs: &Inputs, write: &WriteOptions, plan: &Plan, staging: u64) -> Result<()> {
    let dir = &write.out_dir;
    let out_dev = std::fs::metadata(dir)
        .map_err(|e| Error::io("can't use --out-dir", dir, e))?
        .dev();
    let mut out_bytes = 0u64;
    for output in &plan.outputs {
        let bytes = match &output.kind {
            OutputKind::Rewritten { .. } => output.bytes,
            OutputKind::Kept { input } => {
                let path = &inputs.files[*input].path;
                let dev = std::fs::metadata(path)
                    .map_err(|e| Error::io("can't stat", path, e))?
                    .dev();
                if dev == out_dev { 0 } else { output.bytes }
            }
        };
        out_bytes = out_bytes.saturating_add(bytes);
    }
    let mut needs = vec![SpaceNeed {
        dir: dir.clone(),
        option: "--out-dir",
        bytes: out_bytes,
    }];
    if staging > 0 {
        needs.push(SpaceNeed {
            dir: write.staging_dir.clone(),
            option: "--staging-dir",
            bytes: staging,
        });
    }
    check_free_space(&needs)
}
