//! `write` end to end (`docs/spec.md`, "Writing", "Metadata" and "Verifying"): outputs read
//! back as the inputs, with the inputs' metadata; kept files hard-linked; reruns byte-identical;
//! verification catching corruption; and failures, stops and refusals leaving nothing behind.

mod common;

use std::collections::HashMap;
use std::fs::File;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use arrow_array::RecordBatch;
use arrow_schema::DataType;
use arrow_select::concat::concat_batches;
use clap::Parser;
use common::{Fixture, ascending, events, events_file, events_nulls, leaf};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::bloom_filter::Sbbf;
use parquet::file::metadata::{
    PageIndexPolicy, ParquetMetaData, ParquetMetaDataReader, ParquetMetaDataWriter,
};
use parquet::file::properties::{DEFAULT_CREATED_BY, WriterVersion};
use parquet_resize::assemble::{
    OutputMetadata, Reader, SOURCE_CREATED_BY_KEY, Sources, assemble, full_metadata,
};
use parquet_resize::cli::Cli;
use parquet_resize::error::{Error, Signal};
use parquet_resize::footers::{read_inputs, read_inputs_bounding_pages};
use parquet_resize::limits::Limits;
use parquet_resize::manifest::{How, Manifest};
use parquet_resize::options::Mode;
use parquet_resize::plan::{OutputKind, Plan};
use parquet_resize::signals::Stop;
use parquet_resize::verify::verify_rewritten;
use parquet_resize::write::{Event, Progress, write};
use parquet_resize::{Options, Result};

const NAME: &str = "out{:02}.parquet";

/// Timestamps `start..end`, one per row.
fn ts(start: i64, end: i64) -> Vec<i64> {
    (start..end).collect()
}

fn sorted() -> common::FileBuilder {
    events_file().sorting(ascending(&[leaf::TS]))
}

fn options(out: &Path, args: &[&str], inputs: &[PathBuf]) -> Options {
    let mut argv: Vec<String> = ["parquet-resize", "write", "--out-dir"]
        .iter()
        .map(|s| s.to_string())
        .collect();
    argv.push(out.to_str().unwrap().into());
    argv.extend(["--name".into(), NAME.into()]);
    argv.extend(args.iter().map(|s| s.to_string()));
    argv.extend(inputs.iter().map(|p| p.to_str().unwrap().to_owned()));
    Cli::try_parse_from(argv).unwrap().into_options().unwrap()
}

/// Runs `write` as the command line would, with an 8 GiB memory limit and one thread unless
/// the options say otherwise, calling `progress` for each output written.
fn run(options: &Options, stop: &Stop, progress: &mut dyn FnMut(&Progress)) -> Result<Manifest> {
    run_events(options, stop, &mut |e| {
        if let Event::Wrote(p) = e {
            progress(p)
        }
    })
}

/// [`run`], calling `events` for each decode run staged and each output written.
fn run_events(options: &Options, stop: &Stop, events: &mut dyn FnMut(&Event)) -> Result<Manifest> {
    let limits = Limits::discover(
        Some(options.memory_limit.unwrap_or(8 << 30)),
        Some(options.threads.map_or(1, |t| t.get())),
    )
    .unwrap();
    let inputs = read_inputs_bounding_pages(
        &options.inputs,
        &options.sort,
        limits.memory_budget,
        options.compression.map(|c| c.codec),
    )?;
    let plan = Plan::estimate(&inputs, options);
    let Mode::Write(w) = &options.mode else {
        unreachable!()
    };
    write(&inputs, options, w, &plan, &limits, stop, events)
}

fn write_ok(out: &Path, args: &[&str], inputs: &[PathBuf]) -> Manifest {
    std::fs::create_dir_all(out).unwrap();
    run(&options(out, args, inputs), &Stop::new(), &mut |_| {}).unwrap()
}

/// The names in `dir`, sorted.
fn listing(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

fn output_paths(out: &Path, manifest: &Manifest) -> Vec<PathBuf> {
    manifest
        .outputs
        .iter()
        .map(|o| out.join(o.name.as_ref().unwrap()))
        .collect()
}

/// Every row of `paths`, in order, read with the Arrow reader. The schema's metadata (every
/// key-value entry but `ARROW:schema`) is dropped: outputs add one entry.
fn rows(paths: &[PathBuf]) -> RecordBatch {
    let mut batches = Vec::new();
    let mut schema = None;
    for p in paths {
        let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(p).unwrap()).unwrap();
        let plain = Arc::new(
            builder
                .schema()
                .as_ref()
                .clone()
                .with_metadata(HashMap::new()),
        );
        for batch in builder.build().unwrap() {
            batches.push(batch.unwrap().with_schema(plain.clone()).unwrap());
        }
        schema = Some(plain);
    }
    concat_batches(&schema.unwrap(), &batches).unwrap()
}

/// A file's footer and page index, with the page encoding statistics in full.
fn footer(path: &Path) -> ParquetMetaData {
    ParquetMetaDataReader::new()
        .with_page_index_policy(PageIndexPolicy::Optional)
        .with_metadata_options(Some(full_metadata()))
        .parse_and_finish(&File::open(path).unwrap())
        .unwrap()
}

/// A file's bytes and modification time.
fn snapshot(path: &Path) -> (Vec<u8>, i64, i64) {
    let m = std::fs::metadata(path).unwrap();
    (std::fs::read(path).unwrap(), m.mtime(), m.mtime_nsec())
}

#[test]
fn outputs_read_back_as_the_inputs_with_their_metadata() {
    let fx = Fixture::new();
    let with_bloom = || sorted().bloom_filter("id");
    let a = fx.write(
        "a.parquet",
        with_bloom()
            .row_group(events_nulls(&ts(0, 100), 0))
            .row_group(events_nulls(&ts(100, 200), 100)),
    );
    // No page index: chunk statistics only, and no offset index.
    let b = fx.write(
        "b.parquet",
        with_bloom()
            .page_index(false)
            .row_group(events_nulls(&ts(200, 300), 200)),
    );
    let c = fx.write(
        "c.parquet",
        with_bloom()
            .empty_row_group()
            .row_group(events_nulls(&ts(300, 400), 300)),
    );
    let inputs = [a.clone(), b.clone(), c.clone()];
    let out = fx.path("out");
    let manifest = write_ok(&out, &["--file-target", "1GiB"], &inputs);

    assert_eq!(manifest.outputs.len(), 1);
    let o = &manifest.outputs[0];
    let path = out.join(o.name.as_ref().unwrap());
    assert_eq!(listing(&out), [o.name.clone().unwrap()]);
    assert_eq!(o.how, How::Rewritten);
    assert!(!o.estimated);
    assert_eq!(o.bytes, std::fs::metadata(&path).unwrap().len());
    assert_eq!((o.rows, o.row_groups), (400, 4));

    // Every row, in order, with the Arrow types `ARROW:schema` gives.
    let got = rows(std::slice::from_ref(&path));
    assert_eq!(got, rows(&inputs));
    assert_eq!(got.num_rows(), 400);
    assert!(got.column(2).null_count() > 0, "the fixture has nulls");
    assert_eq!(
        got.schema().field_with_name("body").unwrap().data_type(),
        &DataType::Utf8View
    );

    let md = footer(&path);
    let fm = md.file_metadata();
    let source = footer(&a);
    let sfm = source.file_metadata();
    assert_eq!(
        fm.created_by(),
        Some(format!("parquet-resize version {}", env!("CARGO_PKG_VERSION")).as_str())
    );
    let kv = fm.key_value_metadata().unwrap();
    let skv = sfm.key_value_metadata().unwrap();
    assert_eq!(
        kv[..skv.len()],
        skv[..],
        "the inputs' entries, verbatim and first"
    );
    assert!(skv.iter().any(|e| e.key == "ARROW:schema"));
    assert_eq!(kv.len(), skv.len() + 1);
    assert_eq!(kv[skv.len()].key, SOURCE_CREATED_BY_KEY);
    assert_eq!(
        kv[skv.len()].value.as_deref(),
        Some(
            serde_json::to_string(&[DEFAULT_CREATED_BY])
                .unwrap()
                .as_str()
        )
    );
    assert_eq!(fm.version(), sfm.version());
    assert_eq!(fm.column_orders(), sfm.column_orders());

    // Each row group against its source row group.
    let sources = [(&a, 0), (&a, 1), (&b, 0), (&c, 1)];
    let out_file = File::open(&path).unwrap();
    for (r, (src_path, sr)) in sources.into_iter().enumerate() {
        let src = footer(src_path);
        let src_file = File::open(src_path).unwrap();
        let (rg, srg) = (md.row_group(r), src.row_group(sr));
        assert_eq!(rg.sorting_columns(), Some(&ascending(&[leaf::TS])));
        assert_eq!(rg.num_rows(), srg.num_rows());
        assert_eq!(rg.total_byte_size(), srg.total_byte_size());
        for c in 0..rg.num_columns() {
            let (col, scol) = (rg.column(c), srg.column(c));
            assert_eq!(col.statistics(), scol.statistics(), "rg {r} col {c}");
            assert!(col.statistics().is_some());
            let pi = |m: &ParquetMetaData, r| {
                let p = m.page_index();
                (
                    p.and_then(|p| p.column_index(r, c)).cloned(),
                    p.and_then(|p| p.offset_index(r, c)).is_some(),
                )
            };
            let ((ci, oi), (sci, soi)) = (pi(&md, r), pi(&src, sr));
            assert_eq!(ci, sci, "rg {r} col {c}");
            assert_eq!(oi, soi, "rg {r} col {c}");
            assert_eq!(oi, src_path != &b, "only b has no offset index");
        }
        // The bloom filter on `id` is carried, and answers as its source's does.
        let bloom = Sbbf::read_from_column_chunk(rg.column(leaf::ID as usize), &out_file)
            .unwrap()
            .expect("a bloom filter");
        let src_bloom = Sbbf::read_from_column_chunk(srg.column(leaf::ID as usize), &src_file)
            .unwrap()
            .unwrap();
        let first = r as i64 * 100;
        for id in first..first + 100 {
            assert!(bloom.check(&id));
        }
        for probe in -1000i64..1000 {
            assert_eq!(bloom.check(&probe), src_bloom.check(&probe));
        }
        assert!(
            rg.column(leaf::TS as usize).bloom_filter_offset().is_none(),
            "no bloom filter where the source had none"
        );
    }
}

#[test]
fn the_writer_version_is_2_only_if_every_input_is() {
    let fx = Fixture::new();
    let v2 = || sorted().writer_version(WriterVersion::PARQUET_2_0);
    let a = fx.write("a.parquet", v2().row_group(events(&ts(0, 10), 0)));
    let b = fx.write("b.parquet", v2().row_group(events(&ts(10, 20), 10)));
    let c = fx.write("c.parquet", sorted().row_group(events(&ts(20, 30), 20)));
    let target = ["--file-target", "1GiB"];
    let out = fx.path("v2");
    let m = write_ok(&out, &target, &[a.clone(), b.clone()]);
    assert_eq!(
        footer(&output_paths(&out, &m)[0]).file_metadata().version(),
        2
    );
    let out = fx.path("mixed");
    let m = write_ok(&out, &target, &[a, b, c]);
    assert_eq!(
        footer(&output_paths(&out, &m)[0]).file_metadata().version(),
        1
    );
}

#[test]
fn kept_files_are_hard_links_and_inputs_are_untouched() {
    let fx = Fixture::new();
    let a = fx.write("a.parquet", sorted().row_group(events(&ts(0, 300), 0)));
    // b is too large to keep: it is cut at its row groups.
    let b = fx.write(
        "b.parquet",
        sorted()
            .row_groups((0..4).map(|k| events(&ts(300 + k * 300, 600 + k * 300), 300 + k * 300))),
    );
    let sa = std::fs::metadata(&a).unwrap().len();
    let range = [
        "--file-min".to_owned(),
        (sa / 2).to_string(),
        "--file-target".to_owned(),
        sa.to_string(),
        "--file-max".to_owned(),
        (sa * 2).to_string(),
    ];
    let range: Vec<&str> = range.iter().map(String::as_str).collect();
    let before = [snapshot(&a), snapshot(&b)];
    let out = fx.path("out");
    let m = write_ok(&out, &range, &[a.clone(), b.clone()]);

    assert_eq!(m.outputs[0].how, How::Hardlink);
    assert!(m.outputs.len() >= 3, "{:?}", m.outputs);
    assert!(m.outputs[1..].iter().all(|o| o.how == How::Rewritten));
    let paths = output_paths(&out, &m);
    let (ia, io) = (
        std::fs::metadata(&a).unwrap(),
        std::fs::metadata(&paths[0]).unwrap(),
    );
    assert_eq!((ia.dev(), ia.ino()), (io.dev(), io.ino()));
    assert_eq!(m.outputs[0].bytes, sa);
    assert_eq!([snapshot(&a), snapshot(&b)], before);
    assert_eq!(rows(&paths), rows(&[a, b]));
    let mut names: Vec<String> = m.outputs.iter().map(|o| o.name.clone().unwrap()).collect();
    names.sort();
    assert_eq!(listing(&out), names);
}

#[test]
fn kept_files_on_another_filesystem_are_copied_and_hashed() {
    let fx = Fixture::new();
    let a = fx.write("a.parquet", sorted().row_group(events(&ts(0, 300), 0)));
    // The build's target directory, which may be on another filesystem than the temp dir.
    let target = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
    let out = target.path().join("out");
    let before = snapshot(&a);
    let sa = std::fs::metadata(&a).unwrap().len().to_string();
    let m = write_ok(&out, &["--file-target", &sa], std::slice::from_ref(&a));
    assert_eq!(m.outputs.len(), 1);
    let path = &output_paths(&out, &m)[0];
    let (ia, io) = (
        std::fs::metadata(&a).unwrap(),
        std::fs::metadata(path).unwrap(),
    );
    if ia.dev() == io.dev() {
        assert_eq!(m.outputs[0].how, How::Hardlink);
    } else {
        assert!(
            matches!(m.outputs[0].how, How::Copy | How::Reflink),
            "{:?}",
            m.outputs[0].how
        );
        assert_ne!(ia.ino(), io.ino());
    }
    assert_eq!(std::fs::read(path).unwrap(), before.0);
    assert_eq!(snapshot(&a), before);
}

#[test]
fn a_rerun_over_its_own_outputs_records_the_same_writers() {
    let fx = Fixture::new();
    let a = fx.write("a.parquet", sorted().row_group(events(&ts(0, 300), 0)));
    let b = fx.write("b.parquet", sorted().row_group(events(&ts(300, 310), 300)));
    let c = fx.write("c.parquet", sorted().row_group(events(&ts(310, 320), 310)));
    let d = fx.write("d.parquet", sorted().row_group(events(&ts(320, 620), 320)));
    let sa = std::fs::metadata(&a).unwrap().len();
    let range = [
        "--file-min".to_owned(),
        (sa / 2).to_string(),
        "--file-target".to_owned(),
        sa.to_string(),
    ];
    let range: Vec<&str> = range.iter().map(String::as_str).collect();
    // a and d are kept; b and c, too small alone, merge into one of them.
    let first = fx.path("first");
    let m = write_ok(&first, &range, &[a, b, c, d]);
    let hows: Vec<How> = m.outputs.iter().map(|o| o.how).collect();
    assert!(
        hows.contains(&How::Hardlink) && hows.contains(&How::Rewritten),
        "{hows:?}"
    );
    let record = |path: &Path| {
        footer(path)
            .file_metadata()
            .key_value_metadata()
            .and_then(|kv| kv.iter().find(|e| e.key == SOURCE_CREATED_BY_KEY).cloned())
            .and_then(|e| e.value)
    };
    let writers = Some(serde_json::to_string(&[DEFAULT_CREATED_BY]).unwrap());
    let outputs = output_paths(&first, &m);
    // Kept files keep their metadata; rewritten ones record the inputs' writer.
    for (o, path) in m.outputs.iter().zip(&outputs) {
        let expected = if o.how == How::Rewritten {
            writers.clone()
        } else {
            None
        };
        assert_eq!(record(path), expected, "{path:?}");
    }

    // A rerun over the mix: the record differs between inputs and is not compared, and the
    // tool itself is not recorded as a source writer.
    let second = fx.path("second");
    let m2 = write_ok(&second, &["--file-target", "1GiB"], &outputs);
    let path = &output_paths(&second, &m2)[0];
    assert_eq!(record(path), writers);
    assert_eq!(rows(std::slice::from_ref(path)), rows(&outputs));
}

#[test]
fn a_rerun_writes_the_same_bytes() {
    let fx = Fixture::new();
    let a = fx.write(
        "a.parquet",
        sorted()
            .bloom_filter("id")
            .row_group(events_nulls(&ts(0, 50), 0))
            .row_group(events_nulls(&ts(50, 100), 50)),
    );
    let b = fx.write(
        "b.parquet",
        sorted().row_group(events_nulls(&ts(100, 150), 100)),
    );
    let inputs = [a, b];
    let (one, two) = (fx.path("one"), fx.path("two"));
    let m1 = write_ok(&one, &["--file-target", "1GiB"], &inputs);
    let m2 = write_ok(&two, &["--file-target", "1GiB"], &inputs);
    assert_eq!(m1, m2);
    for (x, y) in output_paths(&one, &m1).iter().zip(output_paths(&two, &m2)) {
        assert_eq!(std::fs::read(x).unwrap(), std::fs::read(y).unwrap());
    }
}

#[test]
fn an_existing_final_name_refuses_the_run() {
    let fx = Fixture::new();
    let a = fx.write("a.parquet", sorted().row_group(events(&ts(0, 10), 0)));
    let out = fx.path("out");
    std::fs::create_dir(&out).unwrap();
    std::fs::write(out.join("out01.parquet"), b"theirs").unwrap();
    let before = snapshot(&a);
    let err = run(
        &options(&out, &[], std::slice::from_ref(&a)),
        &Stop::new(),
        &mut |_| {},
    )
    .unwrap_err();
    assert_eq!(err.exit_code(), 2, "{err}");
    assert!(err.to_string().contains("already exist"), "{err}");
    assert_eq!(listing(&out), ["out01.parquet"]);
    assert_eq!(std::fs::read(out.join("out01.parquet")).unwrap(), b"theirs");
    assert_eq!(snapshot(&a), before);
}

/// Two unsorted inputs of four equal row groups each, and file-size options under which neither
/// is kept and each output holds two row groups: four outputs, the third the first from `b`.
fn four_outputs(fx: &Fixture) -> (Vec<PathBuf>, Vec<String>) {
    let file = |first: i64| {
        events_file().row_groups(
            (0..4).map(|k| events(&ts(first + k * 100, first + (k + 1) * 100), first + k * 100)),
        )
    };
    let a = fx.write("a.parquet", file(0));
    let b = fx.write("b.parquet", file(400));
    let inputs = vec![a, b];
    let summary = read_inputs(&inputs, &parquet_resize::options::SortRequest::Unordered).unwrap();
    let rg = summary.files[0].row_groups[0].compressed_bytes;
    let args = vec![
        "--file-min".to_owned(),
        rg.to_string(),
        "--file-target".to_owned(),
        (2 * rg).to_string(),
        "--file-max".to_owned(),
        (3 * rg).to_string(),
    ];
    (inputs, args)
}

#[test]
fn a_failure_part_way_leaves_nothing_behind() {
    let fx = Fixture::new();
    let (inputs, args) = four_outputs(&fx);
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let out = fx.path("out");
    std::fs::create_dir(&out).unwrap();
    let opts = options(&out, &args, &inputs);
    let plan = Plan::estimate(&read_inputs(&inputs, &opts.sort).unwrap(), &opts);
    let first_from_b = plan
        .outputs
        .iter()
        .position(|o| match &o.kind {
            OutputKind::Rewritten { units } => plan.units[units.start].input == 1,
            OutputKind::Kept { input } => *input == 1,
        })
        .unwrap();
    assert!(first_from_b >= 1, "{:?}", plan.outputs);

    // Once the last output from `a` is written, `b` can't be read.
    let b = inputs[1].clone();
    let mut written = Vec::new();
    let err = run(&opts, &Stop::new(), &mut |p| {
        written.push(p.index);
        if p.index + 1 == first_from_b {
            std::fs::set_permissions(&b, std::fs::Permissions::from_mode(0o000)).unwrap();
        }
    })
    .unwrap_err();
    std::fs::set_permissions(&b, std::fs::Permissions::from_mode(0o644)).unwrap();
    assert_eq!(err.exit_code(), 5, "{err}");
    assert_eq!(written, (0..first_from_b).collect::<Vec<_>>());
    assert!(listing(&out).is_empty(), "{:?}", listing(&out));
}

#[test]
fn a_rename_that_fails_undoes_the_others() {
    let fx = Fixture::new();
    let (inputs, args) = four_outputs(&fx);
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let out = fx.path("out");
    std::fs::create_dir(&out).unwrap();
    // Someone else's file appears under the last output's name while the run writes.
    let dir = out.clone();
    let err = run(&options(&out, &args, &inputs), &Stop::new(), &mut |p| {
        if p.index == 0 {
            std::fs::write(dir.join("out04.parquet"), b"theirs").unwrap();
        }
    })
    .unwrap_err();
    assert_eq!(err.exit_code(), 5, "{err}");
    assert_eq!(listing(&out), ["out04.parquet"]);
    assert_eq!(std::fs::read(out.join("out04.parquet")).unwrap(), b"theirs");
}

#[test]
fn a_signal_stops_the_run_and_leaves_nothing_behind() {
    let fx = Fixture::new();
    let (inputs, args) = four_outputs(&fx);
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let out = fx.path("out");
    std::fs::create_dir(&out).unwrap();
    let opts = options(&out, &args, &inputs);
    let stop = Stop::new();
    let err = run(&opts, &stop, &mut |p| {
        if p.index == 0 {
            stop.request(Signal::Terminate);
        }
    })
    .unwrap_err();
    assert!(
        matches!(err, Error::Interrupted(Signal::Terminate)),
        "{err}"
    );
    assert_eq!(err.exit_code(), 143);
    assert!(listing(&out).is_empty());

    let stop = Stop::new();
    stop.request(Signal::Interrupt);
    let err = run(&opts, &stop, &mut |_| {}).unwrap_err();
    assert_eq!(err.exit_code(), 130);
    assert!(listing(&out).is_empty());
}

#[test]
fn verification_catches_a_flipped_byte_and_a_moved_offset() {
    let fx = Fixture::new();
    let a = fx.write(
        "a.parquet",
        sorted()
            .page_index(false)
            .row_group(events(&ts(0, 100), 0))
            .row_group(events(&ts(100, 200), 100)),
    );
    let opts = options(
        fx.dir(),
        &["--file-target", "1GiB"],
        std::slice::from_ref(&a),
    );
    let inputs = read_inputs(&opts.inputs, &opts.sort).unwrap();
    let plan = Plan::estimate(&inputs, &opts);
    let metadata = OutputMetadata::new(&inputs).unwrap();
    let schema = &inputs.file_level.schema;
    let sources = Sources::new(&inputs, plan.classification.decode_runs.len());
    let stop = Stop::new();
    let path = fx.path("o.parquet");
    let file = File::create(&path).unwrap();
    let written = assemble(
        &file,
        &path,
        &plan.units,
        &sources,
        &mut Reader::new(),
        schema,
        metadata.properties(),
        &stop,
    )
    .unwrap();
    drop(file);
    let verify =
        |p: &Path, w| verify_rewritten(p, "o", w, &metadata, schema, inputs.order.as_ref(), &stop);
    let bounds = verify(&path, &written).unwrap().unwrap();
    assert_eq!(
        (bounds.min.clone(), bounds.max.clone()),
        (
            parquet_resize::sort::SortValue::Int(0),
            parquet_resize::sort::SortValue::Int(199)
        )
    );

    // A flipped byte in a chunk.
    let original = std::fs::read(&path).unwrap();
    let md = footer(&path);
    let (start, len) = md.row_group(1).column(leaf::BODY as usize).byte_range();
    let mut flipped = original.clone();
    flipped[(start + len / 2) as usize] ^= 0xff;
    let bad = fx.path("flipped.parquet");
    std::fs::write(&bad, &flipped).unwrap();
    let err = verify(&bad, &written).unwrap_err();
    assert_eq!(err.exit_code(), 4);
    let msg = err.to_string();
    assert!(
        msg.contains("row group 1, column `body`") && msg.contains("hash"),
        "{msg}"
    );

    // A footer whose data page offset is one byte off.
    let mut row_groups = md.row_groups().to_vec();
    let mut columns = row_groups[0].columns().to_vec();
    let id = &columns[leaf::ID as usize];
    columns[leaf::ID as usize] = id
        .clone()
        .into_builder()
        .set_data_page_offset(id.data_page_offset() + 1)
        .build()
        .unwrap();
    row_groups[0] = row_groups[0]
        .clone()
        .into_builder()
        .set_column_metadata(columns)
        .build()
        .unwrap();
    let moved = ParquetMetaData::new(md.file_metadata().clone(), row_groups);
    let n = original.len();
    let footer_len = u32::from_le_bytes(original[n - 8..n - 4].try_into().unwrap()) as usize;
    let mut tampered = original[..n - 8 - footer_len].to_vec();
    ParquetMetaDataWriter::new(&mut tampered, &moved)
        .finish()
        .unwrap();
    let bad = fx.path("moved.parquet");
    std::fs::write(&bad, &tampered).unwrap();
    let mut expected = written.clone();
    expected.bytes = tampered.len() as u64;
    let err = verify(&bad, &expected).unwrap_err();
    assert_eq!(err.exit_code(), 4);
    let msg = err.to_string();
    assert!(
        msg.contains("row group 0, column `id`: its page offsets"),
        "{msg}"
    );
}

#[test]
fn thousands_of_tiny_row_groups_make_one_output_quickly() {
    let fx = Fixture::new();
    let a = fx.write(
        "a.parquet",
        sorted().row_groups((0..2000).map(|i| events(&[i], i))),
    );
    let out = fx.path("out");
    let started = Instant::now();
    let m = write_ok(&out, &["--file-target", "1GiB"], std::slice::from_ref(&a));
    let took = started.elapsed();
    assert_eq!(m.outputs.len(), 1);
    assert_eq!(m.outputs[0].row_groups, 2000);
    let path = &output_paths(&out, &m)[0];
    assert_eq!(footer(path).num_row_groups(), 2000);
    assert_eq!(rows(std::slice::from_ref(path)).num_rows(), 2000);
    assert!(took.as_secs_f64() < 60.0, "took {took:?}");
}

#[test]
fn empty_inputs_write_nothing() {
    let fx = Fixture::new();
    let a = fx.write("a.parquet", sorted().empty_row_group());
    let b = fx.write("b.parquet", sorted());
    let out = fx.path("out");
    let m = write_ok(&out, &[], &[a, b]);
    assert!(m.outputs.is_empty());
    assert!(listing(&out).is_empty());
    assert!(m.to_json().contains("\"outputs\": []"));
}

#[test]
fn a_plan_that_resizes_writes_its_row_groups_and_verifies() {
    let fx = Fixture::new();
    let a = fx.write("a.parquet", sorted().row_group(events(&ts(0, 10), 0)));
    let out = fx.path("out");
    std::fs::create_dir(&out).unwrap();
    // Far below the row group's size: it is split, one row per row group.
    let m = run(
        &options(
            &out,
            &["--row-group-target", "4B", "--row-group-min", "1"],
            std::slice::from_ref(&a),
        ),
        &Stop::new(),
        &mut |_| {},
    )
    .unwrap();
    assert_eq!(m.outputs.len(), 1);
    assert_eq!(m.outputs[0].row_groups, 10);
    let paths = output_paths(&out, &m);
    assert_eq!(rows(&paths), rows(&[a]));
}
