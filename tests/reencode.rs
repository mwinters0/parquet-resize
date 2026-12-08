//! Pass 1, a codec change (`docs/spec.md`, "Re-encoding", "Metadata", "Memory and threads" and
//! "Verifying"): outputs read back as the inputs with the requested codec and the inputs'
//! metadata; `mismatch` mixing copies and re-encodes; byte-identical outputs whatever the
//! thread count and batch size; the page check; and failures, stops and refusals leaving
//! nothing behind, staging files included.

mod common;

use std::collections::{BTreeSet, HashMap};
use std::fs::File;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::DataType;
use arrow_select::concat::concat_batches;
use clap::Parser;
use common::{Fixture, ascending, events, events_file, events_nulls, leaf, with_bodies};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::{Compression, CompressionCodec, Encoding, ZstdLevel};
use parquet::bloom_filter::Sbbf;
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaData, ParquetMetaDataReader};
use parquet_resize::assemble::full_metadata;
use parquet_resize::cli::Cli;
use parquet_resize::error::{Error, Signal};
use parquet_resize::footers::read_inputs_bounding_pages;
use parquet_resize::limits::Limits;
use parquet_resize::manifest::{How, Manifest, Mode as SourceMode};
use parquet_resize::options::Mode;
use parquet_resize::plan::Plan;
use parquet_resize::signals::Stop;
use parquet_resize::write::{Event, write};
use parquet_resize::{Options, Result};

const NAME: &str = "out{:02}.parquet";

fn ts(start: i64, end: i64) -> Vec<i64> {
    (start..end).collect()
}

fn sorted() -> common::FileBuilder {
    events_file().sorting(ascending(&[leaf::TS]))
}

fn zstd(level: i32) -> Compression {
    Compression::ZSTD(ZstdLevel::try_new(level).unwrap())
}

/// `write` options: `--out-dir out --staging-dir staging --name NAME`, then `args`, then the
/// inputs.
fn options(out: &Path, staging: &Path, args: &[&str], inputs: &[PathBuf]) -> Options {
    let mut argv: Vec<String> = ["parquet-resize", "write", "--out-dir"]
        .iter()
        .map(|s| s.to_string())
        .collect();
    argv.push(out.to_str().unwrap().into());
    argv.extend(["--staging-dir".into(), staging.to_str().unwrap().into()]);
    argv.extend(["--name".into(), NAME.into()]);
    argv.extend(args.iter().map(|s| s.to_string()));
    argv.extend(inputs.iter().map(|p| p.to_str().unwrap().to_owned()));
    Cli::try_parse_from(argv).unwrap().into_options().unwrap()
}

/// Runs `write` as the command line does, with an 8 GiB memory limit and one thread unless the
/// options say otherwise.
fn run(options: &Options, stop: &Stop, events: &mut dyn FnMut(&Event)) -> Result<Manifest> {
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
    parquet_resize::normalize::check_codecs(&inputs, &plan.classification, options)?;
    let Mode::Write(w) = &options.mode else {
        unreachable!()
    };
    write(&inputs, options, w, &plan, &limits, stop, events)
}

/// The output and staging directories of a run named `name`, created.
fn dirs(fx: &Fixture, name: &str) -> (PathBuf, PathBuf) {
    let (out, staging) = (
        fx.path(&format!("{name}-out")),
        fx.path(&format!("{name}-staging")),
    );
    std::fs::create_dir_all(&out).unwrap();
    std::fs::create_dir_all(&staging).unwrap();
    (out, staging)
}

fn write_ok(fx: &Fixture, name: &str, args: &[&str], inputs: &[PathBuf]) -> (PathBuf, Manifest) {
    let (out, staging) = dirs(fx, name);
    let m = run(
        &options(&out, &staging, args, inputs),
        &Stop::new(),
        &mut |_| {},
    )
    .unwrap();
    assert!(
        listing(&staging).is_empty(),
        "staging left: {:?}",
        listing(&staging)
    );
    (out, m)
}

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

/// Every row of `paths`, in order, with the schema's metadata dropped (outputs add an entry).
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

fn footer(path: &Path) -> ParquetMetaData {
    ParquetMetaDataReader::new()
        .with_page_index_policy(PageIndexPolicy::Optional)
        .with_metadata_options(Some(full_metadata()))
        .parse_and_finish(&File::open(path).unwrap())
        .unwrap()
}

/// The data pages' (page type, encoding) pairs of a chunk, without their counts.
fn page_encodings(md: &ParquetMetaData, r: usize, c: usize) -> BTreeSet<String> {
    md.row_group(r)
        .column(c)
        .page_encoding_stats()
        .into_iter()
        .flatten()
        .map(|s| format!("{:?}/{:?}", s.page_type, s.encoding))
        .collect()
}

/// Three inputs with every feature a re-encode carries: `a` snappy with a page index, a bloom
/// filter on `id` and `body` in `DELTA_BYTE_ARRAY` without a dictionary, over two row groups;
/// `b` uncompressed without a page index; `c` zstd(3), an empty row group first. All with
/// nulls, a list and a struct, `string_view` bodies, and declared sorted on `ts`.
fn three_inputs(fx: &Fixture) -> Vec<PathBuf> {
    let a = fx.write(
        "a.parquet",
        sorted()
            .compression(Compression::SNAPPY)
            .bloom_filter("id")
            .encoding("body", Encoding::DELTA_BYTE_ARRAY)
            .row_group(events_nulls(&ts(0, 300), 0))
            .row_group(events_nulls(&ts(300, 600), 300)),
    );
    let b = fx.write(
        "b.parquet",
        sorted()
            .page_index(false)
            .bloom_filter("id")
            .row_group(events_nulls(&ts(600, 900), 600)),
    );
    let c = fx.write(
        "c.parquet",
        sorted()
            .compression(zstd(3))
            .empty_row_group()
            .row_group(events_nulls(&ts(900, 1200), 900)),
    );
    vec![a, b, c]
}

#[test]
fn a_codec_change_reencodes_row_groups_one_to_one_with_their_metadata() {
    let fx = Fixture::new();
    let inputs = three_inputs(&fx);
    for recompress in ["always", "mismatch"] {
        let args = [
            "--file-target",
            "1GiB",
            "--compression",
            "zstd(15)",
            "--recompress",
            recompress,
        ];
        let (out, m) = write_ok(&fx, recompress, &args, &inputs);
        assert_eq!(m.outputs.len(), 1);
        let o = &m.outputs[0];
        assert_eq!(o.how, How::Rewritten);
        assert!(!o.estimated);
        let path = &output_paths(&out, &m)[0];
        assert_eq!(listing(&out), [o.name.clone().unwrap()]);
        assert_eq!(o.bytes, std::fs::metadata(path).unwrap().len());
        // a and b are re-encoded either way; c is zstd already, which `mismatch` keeps.
        let modes: Vec<(usize, SourceMode, bool)> = o
            .sources
            .iter()
            .map(|s| (s.input, s.mode, s.staging.is_some()))
            .collect();
        let c_mode = if recompress == "always" {
            (2, SourceMode::Reencoded, true)
        } else {
            (2, SourceMode::Copied, false)
        };
        assert_eq!(
            modes,
            [
                (0, SourceMode::Reencoded, true),
                (1, SourceMode::Reencoded, true),
                c_mode
            ]
        );

        // Every row, in order, with the Arrow types `ARROW:schema` gives.
        let got = rows(std::slice::from_ref(path));
        assert_eq!(got, rows(&inputs));
        assert!(got.column(2).null_count() > 0 && got.column(4).null_count() > 0);
        assert_eq!(
            got.schema().field_with_name("body").unwrap().data_type(),
            &DataType::Utf8View
        );

        let md = footer(path);
        let skv = footer(&inputs[0])
            .file_metadata()
            .key_value_metadata()
            .cloned();
        let kv = md.file_metadata().key_value_metadata().unwrap();
        assert_eq!(kv[..skv.as_ref().unwrap().len()], skv.unwrap()[..]);
        // Row group by row group against its source: the boundaries are the source's.
        let sources = [(0, 0), (0, 1), (1, 0), (2, 1)];
        assert_eq!(md.num_row_groups(), sources.len());
        for (r, (i, sr)) in sources.into_iter().enumerate() {
            let src = footer(&inputs[i]);
            let (rg, srg) = (md.row_group(r), src.row_group(sr));
            assert_eq!(rg.num_rows(), srg.num_rows());
            assert_eq!(rg.sorting_columns(), Some(&ascending(&[leaf::TS])));
            for c in 0..rg.num_columns() {
                let (col, scol) = (rg.column(c), srg.column(c));
                let at = format!("{recompress}: row group {r}, column {c}");
                assert_eq!(col.compression_codec(), CompressionCodec::ZSTD, "{at}");
                assert_eq!(col.statistics(), scol.statistics(), "{at}");
                assert_eq!(
                    col.encodings().collect::<Vec<_>>(),
                    scol.encodings().collect::<Vec<_>>(),
                    "{at}"
                );
                assert_eq!(
                    col.dictionary_page_offset().is_some(),
                    scol.dictionary_page_offset().is_some(),
                    "{at}"
                );
                assert_eq!(
                    page_encodings(&md, r, c),
                    page_encodings(&src, sr, c),
                    "{at}"
                );
                assert!(!page_encodings(&md, r, c).is_empty(), "{at}");
                let pi = |m: &ParquetMetaData, r| {
                    let p = m.page_index();
                    (
                        p.and_then(|p| p.column_index(r, c)).is_some(),
                        p.and_then(|p| p.offset_index(r, c)).is_some(),
                    )
                };
                assert_eq!(pi(&md, r), pi(&src, sr), "{at}");
                assert_eq!(
                    pi(&md, r),
                    (i != 1, i != 1),
                    "{at}: only b has no page index"
                );
                assert_eq!(
                    col.bloom_filter_offset().is_some(),
                    scol.bloom_filter_offset().is_some(),
                    "{at}"
                );
            }
            // `body` keeps its encoding, without a dictionary, in a.
            if i == 0 {
                let body = rg.column(leaf::BODY as usize);
                assert!(body.encodings().any(|e| e == Encoding::DELTA_BYTE_ARRAY));
                assert!(body.dictionary_page_offset().is_none());
            }
            // The bloom filter on `id` is the source's, at its new place, and answers as it
            // did.
            if i != 2 {
                let out_file = File::open(path).unwrap();
                let bloom = Sbbf::read_from_column_chunk(rg.column(leaf::ID as usize), &out_file)
                    .unwrap()
                    .expect("a bloom filter");
                let src_bloom = Sbbf::read_from_column_chunk(
                    srg.column(leaf::ID as usize),
                    &File::open(&inputs[i]).unwrap(),
                )
                .unwrap()
                .unwrap();
                for probe in -100i64..1300 {
                    assert_eq!(bloom.check(&probe), src_bloom.check(&probe), "{probe}");
                }
                let first = r as i64 * 300;
                assert!((first..first + 300).all(|id| bloom.check(&id)));
            }
        }
    }
}

#[test]
fn mismatch_keeps_files_with_the_codec_and_copies_matching_row_groups() {
    let fx = Fixture::new();
    // a has the codec and is in range: kept. b doesn't: re-encoded. c has it but is too small
    // alone: copied, in one output with b.
    let a = fx.write(
        "a.parquet",
        sorted()
            .compression(zstd(3))
            .row_group(events(&ts(0, 400), 0)),
    );
    let b = fx.write(
        "b.parquet",
        sorted()
            .compression(Compression::SNAPPY)
            .row_group(events(&ts(400, 600), 400)),
    );
    let c = fx.write(
        "c.parquet",
        sorted()
            .compression(zstd(3))
            .row_group(events(&ts(600, 800), 600)),
    );
    let sa = std::fs::metadata(&a).unwrap().len();
    let (min, target, max) = ((sa / 2).to_string(), sa.to_string(), (sa * 2).to_string());
    let args = [
        "--file-min",
        &min,
        "--file-target",
        &target,
        "--file-max",
        &max,
        "--compression",
        "zstd(3)",
        "--recompress",
        "mismatch",
    ];
    let inputs = vec![a.clone(), b.clone(), c.clone()];
    let (out, m) = write_ok(&fx, "mismatch", &args, &inputs);
    assert_eq!(m.outputs.len(), 2, "{:#?}", m.outputs);
    assert_eq!(m.outputs[0].how, How::Hardlink);
    let o = &m.outputs[1];
    let modes: Vec<(usize, SourceMode)> = o.sources.iter().map(|s| (s.input, s.mode)).collect();
    assert_eq!(modes, [(1, SourceMode::Reencoded), (2, SourceMode::Copied)]);
    let paths = output_paths(&out, &m);
    assert_eq!(rows(&paths), rows(&inputs));
    let md = footer(&paths[1]);
    assert!(
        md.row_groups()
            .iter()
            .flat_map(|rg| rg.columns())
            .all(|c| c.compression_codec() == CompressionCodec::ZSTD)
    );
    // c's row group is c's bytes: the same sizes and statistics, copied.
    let src = footer(&c);
    for (col, scol) in md
        .row_group(1)
        .columns()
        .iter()
        .zip(src.row_group(0).columns())
    {
        assert_eq!(col.compressed_size(), scol.compressed_size());
        assert_eq!(col.statistics(), scol.statistics());
    }
    assert!(m.inputs[0].kept && !m.inputs[1].kept && !m.inputs[2].kept);
}

#[test]
fn outputs_are_byte_identical_whatever_the_thread_count_and_memory_limit() {
    let fx = Fixture::new();
    let inputs = three_inputs(&fx);
    let common = ["--file-target", "1GiB", "--compression", "zstd(9)"];
    // Each run's output, and each decode run's threads and batch bytes.
    type Staging = Vec<(usize, u64)>;
    let mut results: Vec<(Vec<u8>, Staging)> = Vec::new();
    // One thread, eight threads (twice), and a smaller memory limit that still holds a full
    // batch.
    let runs: [&[&str]; 4] = [
        &["--threads", "1"],
        &["--threads", "8"],
        &["--threads", "8"],
        &["--threads", "8", "--memory-limit", "2GiB"],
    ];
    for (k, extra) in runs.iter().enumerate() {
        let (out, staging) = dirs(&fx, &format!("run{k}"));
        let args: Vec<&str> = common.iter().chain(extra.iter()).copied().collect();
        let mut staged = Vec::new();
        let m = run(
            &options(&out, &staging, &args, &inputs),
            &Stop::new(),
            &mut |e| {
                if let Event::Staged(s) = e {
                    staged.push((s.threads, s.batch_bytes));
                }
            },
        )
        .unwrap();
        assert!(listing(&staging).is_empty());
        let bytes = std::fs::read(&output_paths(&out, &m)[0]).unwrap();
        results.push((bytes, staged));
    }
    let full = parquet_resize::normalize::BATCH_MAX;
    assert!(results[0].1.iter().all(|&(t, b)| t == 1 && b == full));
    for r in &results[1..] {
        assert!(r.1.iter().all(|&(t, b)| t == 8 && b == full), "{:?}", r.1);
    }
    for (k, r) in results.iter().enumerate().skip(1) {
        assert!(r.0 == results[0].0, "run {k}'s output differs from run 0's");
    }
}

#[test]
fn a_budget_too_small_for_a_full_batch_decodes_row_by_row_and_round_trips() {
    let fx = Fixture::new();
    let inputs = three_inputs(&fx);
    let (out, staging) = dirs(&fx, "tiny");
    // A budget of 12 MiB: the column writers alone are estimated above it (each holds 2.25
    // MiB of page, dictionary and spill buffer before its codec's state), so every batch is one
    // row, and one thread encodes.
    let args = [
        "--file-target",
        "1GiB",
        "--compression",
        "zstd(9)",
        "--memory-limit",
        "396MiB",
        "--threads",
        "8",
    ];
    let mut staged = Vec::new();
    let m = run(
        &options(&out, &staging, &args, &inputs),
        &Stop::new(),
        &mut |e| {
            if let Event::Staged(s) = e {
                staged.push((s.threads, s.batch_bytes));
            }
        },
    )
    .unwrap();
    assert!(staged.iter().all(|&s| s == (1, 0)), "{staged:?}");
    assert_eq!(rows(&output_paths(&out, &m)), rows(&inputs));
    assert!(listing(&staging).is_empty());
}

/// An input with one `body` of `big` bytes among small ones, snappy-compressed.
fn big_value_input(fx: &Fixture, name: &str, big: usize) -> PathBuf {
    let batch = events(&ts(0, 50), 0);
    let bodies: Vec<Option<String>> = (0..50)
        .map(|i| {
            Some(if i == 20 {
                "v".repeat(big)
            } else {
                format!("body {i}")
            })
        })
        .collect();
    fx.write(
        name,
        sorted()
            .compression(Compression::SNAPPY)
            .row_group(with_bodies(&batch, bodies)),
    )
}

#[test]
fn a_page_too_large_for_the_budget_is_refused_before_anything_is_written() {
    let fx = Fixture::new();
    // A 6 MiB value, scaled down from the workload's 450 MB: at 400 MiB the budget is 16 MiB,
    // and decoding it takes 18.
    let a = big_value_input(&fx, "a.parquet", 6 << 20);
    let (out, staging) = dirs(&fx, "small");
    let args = ["--compression", "zstd(3)", "--memory-limit", "400MiB"];
    let err = run(
        &options(&out, &staging, &args, std::slice::from_ref(&a)),
        &Stop::new(),
        &mut |_| {},
    )
    .unwrap_err();
    assert_eq!(err.exit_code(), 3, "{err}");
    let msg = err.to_string();
    assert!(
        msg.contains("input 0") && msg.contains("row group 0") && msg.contains("column `body`"),
        "{msg}"
    );
    assert!(msg.contains("from its page headers"), "{msg}");
    assert!(listing(&out).is_empty() && listing(&staging).is_empty());

    // With a budget that holds it, it round-trips.
    let args = ["--compression", "zstd(3)", "--memory-limit", "512MiB"];
    let (out, m) = write_ok(&fx, "large", &args, std::slice::from_ref(&a));
    assert_eq!(rows(&output_paths(&out, &m)), rows(&[a]));
}

#[test]
fn a_run_too_large_to_hold_its_bytes_once_read_is_staged_alone_from_its_input() {
    let fx = Fixture::new();
    let a = fx.write(
        "a.parquet",
        sorted()
            .compression(Compression::SNAPPY)
            .row_group(events(&ts(0, 50), 0)),
    );
    // b's 24 MiB value is its page, and its chunk's size bounds it closely; snappy shrinks it
    // to about a MiB.
    let batch = events(&ts(50, 100), 50);
    let bodies = (0..50)
        .map(|i| {
            Some(if i == 20 {
                "v".repeat(24 << 20)
            } else {
                format!("body {i}")
            })
        })
        .collect();
    let b = fx.write(
        "b.parquet",
        sorted()
            .compression(Compression::SNAPPY)
            .row_group(with_bodies(&batch, bodies)),
    );
    let c = fx.write(
        "c.parquet",
        sorted()
            .compression(Compression::SNAPPY)
            .row_group(events(&ts(100, 150), 100)),
    );
    let inputs = [a, b, c];
    // At 480 MiB the budget is 96 MiB: it decodes b's page (3 × 24 MiB), and holds b's bytes
    // beside the least a run can be planned to hold (its writers, 6 × 3.25 MiB, and a thread),
    // so b is read into memory; but not beside its plan with its exact page, 5 × 24 MiB and
    // more. So b drops its bytes, waits until a is staged, and is staged alone from its input.
    let budget = Limits::discover(Some(480 << 20), Some(4))
        .unwrap()
        .memory_budget;
    assert_eq!(budget, 96 << 20);
    let mut results = Vec::new();
    for threads in ["4", "1"] {
        let (out, staging) = dirs(&fx, &format!("threads{threads}"));
        let args = [
            "--compression",
            "lz4_raw",
            "--memory-limit",
            "480MiB",
            "--threads",
            threads,
        ];
        let mut planned = Vec::new();
        let m = run(
            &options(&out, &staging, &args, &inputs),
            &Stop::new(),
            &mut |e| {
                if let Event::Staged(s) = e {
                    planned.push((s.run, s.planned_memory, s.batch_bytes));
                }
            },
        )
        .unwrap();
        planned.sort();
        assert_eq!(planned.len(), 3, "{planned:?}");
        assert!(planned[1].1 > budget && planned[1].2 == 0, "{planned:?}");
        assert!(
            planned[0].1 < budget && planned[2].1 < budget,
            "{planned:?}"
        );
        assert!(listing(&staging).is_empty());
        let paths = output_paths(&out, &m);
        assert_eq!(rows(&paths), rows(&inputs));
        results.push(
            paths
                .iter()
                .map(|p| std::fs::read(p).unwrap())
                .collect::<Vec<_>>(),
        );
    }
    assert!(results[0] == results[1], "the outputs differ");
}

#[test]
fn page_headers_bound_chunks_too_large_to_bound_by_their_size() {
    let fx = Fixture::new();
    // 2,000 bodies of 4 KiB: an 8 MiB chunk of pages of about 1 MiB.
    let batch = events(&ts(0, 2000), 0);
    let bodies = (0..2000)
        .map(|i| Some(format!("{i:04}").repeat(1024)))
        .collect();
    let a = fx.write("a.parquet", sorted().row_group(with_bodies(&batch, bodies)));
    let budget = 16u64 << 20;
    let inputs = read_inputs_bounding_pages(
        &[a],
        &parquet_resize::options::SortRequest::Declared,
        budget,
        None,
    )
    .unwrap();
    let body = inputs.files[0].row_groups[0].chunks[leaf::BODY as usize];
    assert!(body.uncompressed_bytes * 3 > budget);
    assert!(body.max_page_from_headers);
    assert!(
        body.max_page < body.uncompressed_bytes / 4 && body.max_page > 4096,
        "{body:?}"
    );
    let id = inputs.files[0].row_groups[0].chunks[leaf::ID as usize];
    assert!(!id.max_page_from_headers);
    assert_eq!(id.max_page, id.uncompressed_bytes);
}

#[test]
fn a_chunk_whose_size_would_cut_the_batch_is_bounded_by_its_pages() {
    use parquet_resize::normalize::{BATCH_MAX, settings::codec_memory, spill::SPILL_BUFFER};
    let fx = Fixture::new();
    // 2,000 bodies of 4 KiB: an 8 MiB chunk of pages of about 1 MiB, as above.
    let batch = events(&ts(0, 2000), 0);
    let bodies = (0..2000)
        .map(|i| Some(format!("{i:04}").repeat(1024)))
        .collect();
    let a = fx.write(
        "a.parquet",
        sorted()
            .compression(Compression::SNAPPY)
            .row_group(with_bodies(&batch, bodies)),
    );
    // A budget that holds the column writers, a full batch and five 1 MiB pages, but not five
    // times the whole chunk, though three times it fits: so the chunk's size alone wouldn't be
    // refused, but would cut the batch (as a 717 MB chunk of small pages did under 4 GiB).
    let leaves = footer(&a).file_metadata().schema_descr().num_columns() as u64;
    let per_column = (2 << 20) + SPILL_BUFFER as u64 + codec_memory(Compression::SNAPPY, u64::MAX);
    let wanted = leaves * per_column + 4 * BATCH_MAX + (20 << 20);
    // Above 640 MiB the budget is 80% of the limit less 256 MiB.
    let limit = (wanted + (256 << 20)).div_ceil(80) * 100;
    let budget = Limits::discover(Some(limit), Some(1))
        .unwrap()
        .memory_budget;
    assert!((wanted..wanted + (1 << 20)).contains(&budget), "{budget}");
    let (out, staging) = dirs(&fx, "tight");
    let limit = limit.to_string();
    let args = ["--compression", "snappy", "--memory-limit", &limit];
    let mut batches = Vec::new();
    let m = run(
        &options(&out, &staging, &args, std::slice::from_ref(&a)),
        &Stop::new(),
        &mut |e| {
            if let Event::Staged(s) = e {
                batches.push(s.batch_bytes);
            }
        },
    )
    .unwrap();
    let body = footer(&a)
        .row_group(0)
        .column(leaf::BODY as usize)
        .uncompressed_size() as u64;
    assert!(body * 3 < budget && body * 5 + wanted - (20 << 20) > budget);
    assert_eq!(
        batches,
        [BATCH_MAX],
        "the batch was cut for a page the chunk doesn't have"
    );
    assert!(
        m.outputs[0].max_page_uncompressed < body / 4,
        "{} of {body}",
        m.outputs[0].max_page_uncompressed
    );
    // The same bytes as with room to spare.
    let (roomy, r) = write_ok(&fx, "roomy", &["--compression", "snappy"], &[a]);
    assert_eq!(
        std::fs::read(&output_paths(&out, &m)[0]).unwrap(),
        std::fs::read(&output_paths(&roomy, &r)[0]).unwrap()
    );
}

/// Two inputs needing a codec change, so two decode runs.
fn two_runs(fx: &Fixture) -> Vec<PathBuf> {
    let a = fx.write(
        "a.parquet",
        sorted()
            .compression(Compression::SNAPPY)
            .row_group(events(&ts(0, 100), 0)),
    );
    let b = fx.write(
        "b.parquet",
        sorted()
            .compression(Compression::SNAPPY)
            .row_group(events(&ts(100, 200), 100)),
    );
    vec![a, b]
}

#[test]
fn a_failure_in_pass_1_leaves_nothing_behind() {
    let fx = Fixture::new();
    let inputs = two_runs(&fx);
    let (out, staging) = dirs(&fx, "fail");
    let args = ["--compression", "zstd(3)"];
    let b = inputs[1].clone();
    let mut staged = 0;
    let err = run(
        &options(&out, &staging, &args, &inputs),
        &Stop::new(),
        &mut |e| {
            if let Event::Staged(s) = e {
                staged += 1;
                assert!(s.path.exists());
                // Once a is staged, b can't be read.
                std::fs::set_permissions(&b, std::fs::Permissions::from_mode(0o000)).unwrap();
            }
        },
    )
    .unwrap_err();
    std::fs::set_permissions(&b, std::fs::Permissions::from_mode(0o644)).unwrap();
    assert_eq!(err.exit_code(), 5, "{err}");
    assert_eq!(staged, 1);
    assert!(listing(&out).is_empty(), "{:?}", listing(&out));
    assert!(listing(&staging).is_empty(), "{:?}", listing(&staging));
}

#[test]
fn a_corrupt_page_header_is_refused_as_its_run_is_admitted() {
    let fx = Fixture::new();
    let inputs = two_runs(&fx);
    // b's `id` chunk begins with a page header whose first field has an unknown type. Nothing
    // reads it before pass 1 walks the run's page headers to plan its memory.
    let b = &inputs[1];
    let (start, _) = footer(b)
        .row_group(0)
        .column(leaf::ID as usize)
        .byte_range();
    let mut bytes = std::fs::read(b).unwrap();
    assert_eq!(
        bytes[start as usize],
        (1 << 4) | 5,
        "the page type's field header"
    );
    bytes[start as usize] = (1 << 4) | 15;
    std::fs::write(b, &bytes).unwrap();
    let (out, staging) = dirs(&fx, "corrupt");
    let mut staged = 0;
    let err = run(
        &options(&out, &staging, &["--compression", "zstd(3)"], &inputs),
        &Stop::new(),
        &mut |e| {
            if let Event::Staged(_) = e {
                staged += 1;
            }
        },
    )
    .unwrap_err();
    assert_eq!(err.exit_code(), 3, "{err}");
    let message = err.to_string();
    assert!(
        message.contains("row group 0, column `id`")
            && message.contains(&format!("the page header at offset {start} is corrupt")),
        "{message}"
    );
    assert_eq!(
        staged, 1,
        "a was staged before b was admitted, with one thread"
    );
    assert!(listing(&out).is_empty() && listing(&staging).is_empty());
    assert!(std::fs::read(b).unwrap() == bytes, "b changed");
}

#[test]
fn a_stop_in_pass_1_leaves_nothing_behind() {
    let fx = Fixture::new();
    let inputs = two_runs(&fx);
    let (out, staging) = dirs(&fx, "stop");
    let stop = Stop::new();
    let err = run(
        &options(&out, &staging, &["--compression", "zstd(3)"], &inputs),
        &stop,
        &mut |e| {
            if let Event::Staged(_) = e {
                stop.request(Signal::Interrupt);
            }
        },
    )
    .unwrap_err();
    assert!(
        matches!(err, Error::Interrupted(Signal::Interrupt)),
        "{err}"
    );
    assert_eq!(err.exit_code(), 130);
    assert!(listing(&out).is_empty() && listing(&staging).is_empty());
}

#[test]
fn staging_files_go_as_soon_as_their_rows_are_copied() {
    let fx = Fixture::new();
    let inputs = two_runs(&fx);
    // One output per input, so a's staging file is done with once the first is written.
    let summary = read_inputs_bounding_pages(
        &inputs,
        &parquet_resize::options::SortRequest::Declared,
        1 << 30,
        None,
    )
    .unwrap();
    let rg = summary.files[0].row_groups[0].compressed_bytes;
    let (min, target) = ((rg / 4).to_string(), (rg / 2).to_string());
    let (out, staging) = dirs(&fx, "gone");
    let args = [
        "--compression",
        "zstd(3)",
        "--file-min",
        &min,
        "--file-target",
        &target,
    ];
    let mut seen = Vec::new();
    let m = run(
        &options(&out, &staging, &args, &inputs),
        &Stop::new(),
        &mut |e| {
            if let Event::Wrote(p) = e {
                seen.push((p.index, listing(&staging).len()));
            }
        },
    )
    .unwrap();
    assert_eq!(m.outputs.len(), 2);
    assert_eq!(seen, [(0, 1), (1, 0)]);
}

#[test]
fn an_unknown_level_is_a_usage_error_at_planning() {
    let fx = Fixture::new();
    let a = fx.write(
        "a.parquet",
        sorted()
            .compression(zstd(3))
            .row_group(events(&ts(0, 10), 0)),
    );
    let (out, staging) = dirs(&fx, "level");
    // Resizing re-encodes the row group, and nothing says at which zstd level.
    let args = ["--row-group-target", "4B", "--row-group-min", "1"];
    let err = run(
        &options(&out, &staging, &args, &[a]),
        &Stop::new(),
        &mut |_| {},
    )
    .unwrap_err();
    assert_eq!(err.exit_code(), 2, "{err}");
    assert!(err.to_string().contains("pass --compression"), "{err}");
    assert!(listing(&out).is_empty() && listing(&staging).is_empty());
}
