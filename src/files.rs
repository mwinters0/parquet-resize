//! Files on disk (`docs/spec.md`, "Writing", "Memory and threads" on free space): checking free
//! space, placing kept files, the temp files a run creates, and renaming them into place all at
//! once.
//!
//! [`TempFiles`] tracks every file the run creates. Dropping it removes each one still tracked,
//! so an error or a signal, however it returns, leaves none behind. [`TempFiles::commit`]
//! renames the outputs to their final names, refusing to replace a file, and fsyncs the
//! directory. If any step fails it undoes the renames already done, so a failed run leaves no
//! final name.
//!
//! The system calls `std` lacks (`linkat` following symlinks, `FICLONE`, `renameat2` with
//! `RENAME_NOREPLACE`, `statvfs`) go through `rustix`, since this crate forbids `unsafe`.

use std::fs::{File, OpenOptions};
use std::io::{self, BufReader, BufWriter, Write};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use rustix::fs::{AtFlags, CWD, RenameFlags};
use rustix::io::Errno;

use crate::error::{Error, Result};
use crate::hash::{COPY_BUFFER, Digest, Hasher, HashingRead};
use crate::options::format_size;
use crate::signals::Stop;

/// The temp name of output `name`: `.<name>.tmp`, in the same directory.
pub fn temp_name(name: &str) -> String {
    format!(".{name}.tmp")
}

/// Space needed on one directory's filesystem.
#[derive(Debug, Clone)]
pub struct SpaceNeed {
    /// The directory, e.g. `--out-dir`.
    pub dir: PathBuf,
    /// How the option naming it reads in messages, e.g. `--out-dir`.
    pub option: &'static str,
    /// Bytes the run writes there.
    pub bytes: u64,
}

/// Refuses (out of space, exit 5) if any filesystem has less free space than the needs on it.
/// Needs on directories of the same filesystem add up.
pub fn check_free_space(needs: &[SpaceNeed]) -> Result<()> {
    let mut by_device: Vec<(u64, u64, Vec<&SpaceNeed>)> = Vec::new();
    for need in needs {
        let dev = std::fs::metadata(&need.dir)
            .map_err(|e| Error::io(&format!("can't stat {}", need.option), &need.dir, e))?
            .dev();
        match by_device.iter_mut().find(|(d, _, _)| *d == dev) {
            Some((_, bytes, list)) => {
                *bytes = bytes.saturating_add(need.bytes);
                list.push(need);
            }
            None => by_device.push((dev, need.bytes, vec![need])),
        }
    }
    for (_, bytes, list) in by_device {
        let dir = &list[0].dir;
        let free = free_bytes(dir).map_err(|e| {
            Error::io(
                &format!("can't check free space in {}", list[0].option),
                dir,
                e,
            )
        })?;
        if free < bytes {
            let options: Vec<&str> = list.iter().map(|n| n.option).collect();
            return Err(Error::Io {
                context: format!(
                    "{} {}: out of space: the run needs about {} ({bytes} bytes) there, and {} \
                     ({free} bytes) is free",
                    options.join(" and "),
                    dir.display(),
                    format_size(bytes),
                    format_size(free),
                ),
                error: io::Error::from(io::ErrorKind::StorageFull),
            });
        }
    }
    Ok(())
}

/// The bytes an unprivileged process may still write on `dir`'s filesystem.
pub fn free_bytes(dir: &Path) -> io::Result<u64> {
    let st = rustix::fs::statvfs(dir)?;
    Ok(st.f_bavail.saturating_mul(st.f_frsize))
}

/// How a kept file was placed in `--out-dir`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Placement {
    /// A hard link to the input.
    Hardlink,
    /// A reflink copy, sharing the input's extents.
    Reflink,
    /// A byte copy, with the digest of the bytes copied.
    Copy(Digest),
}

/// Whether a failed link or clone means "not here; try the next way" rather than a real error.
fn unsupported(e: Errno) -> bool {
    [
        Errno::XDEV,
        Errno::PERM,
        Errno::MLINK,
        Errno::OPNOTSUPP,
        Errno::NOSYS,
        Errno::INVAL,
        Errno::NOTTY,
    ]
    .contains(&e)
}

/// Places kept input `input` at `temp`: a hard link, else a reflink, else a byte copy that is
/// hashed as it is read. The input is only read. `temp` is tracked in `temps` as soon as it
/// exists.
pub fn place_kept(
    input: &Path,
    temp: &Path,
    temps: &mut TempFiles,
    stop: &Stop,
) -> Result<Placement> {
    // Follow a symlinked input, so the output is the file and not the link.
    let linked = if crate::test_hooks::no_hardlink() {
        Err(Errno::PERM)
    } else {
        rustix::fs::linkat(CWD, input, CWD, temp, AtFlags::SYMLINK_FOLLOW)
    };
    match linked {
        Ok(()) => {
            temps.track(temp.to_owned());
            return Ok(Placement::Hardlink);
        }
        Err(e) if unsupported(e) => {}
        Err(e) => return Err(Error::io("can't hard-link a kept file to", temp, e.into())),
    }
    let source = File::open(input).map_err(|e| Error::io("can't open kept input", input, e))?;
    let target = temps.create(temp)?;
    let cloned = if crate::test_hooks::no_reflink() {
        Err(Errno::OPNOTSUPP)
    } else {
        rustix::fs::ioctl_ficlone(&target, &source)
    };
    match cloned {
        Ok(()) => {
            target
                .sync_all()
                .map_err(|e| Error::io("can't fsync", temp, e))?;
            return Ok(Placement::Reflink);
        }
        Err(e) if unsupported(e) => {}
        Err(e) => return Err(Error::io("can't reflink a kept file to", temp, e.into())),
    }
    let hasher = Arc::new(Mutex::new(Hasher::new()));
    let mut read = HashingRead::new(
        BufReader::with_capacity(COPY_BUFFER, source),
        Arc::clone(&hasher),
        stop.clone(),
    );
    let mut write = BufWriter::with_capacity(COPY_BUFFER, &target);
    io::copy(&mut read, &mut write)
        .and_then(|_| write.flush())
        .map_err(|e| stop.explain(Error::io("can't copy a kept file to", temp, e)))?;
    drop(write);
    target
        .sync_all()
        .map_err(|e| Error::io("can't fsync", temp, e))?;
    let digest = hasher.lock().expect("never poisoned").digest();
    Ok(Placement::Copy(digest))
}

/// Every file the run has created and not yet renamed into place. Dropping it removes them.
#[derive(Debug, Default)]
pub struct TempFiles {
    paths: Vec<PathBuf>,
}

impl TempFiles {
    pub fn new() -> Self {
        TempFiles::default()
    }

    /// Creates `path` for writing, failing if it exists, and tracks it.
    pub fn create(&mut self, path: &Path) -> Result<File> {
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(path)
            .map_err(|e| Error::io("can't create", path, e))?;
        self.track(path.to_owned());
        Ok(file)
    }

    /// Tracks `path`, which the run has just created.
    pub fn track(&mut self, path: PathBuf) {
        self.paths.push(path);
    }

    /// Stops tracking `path` and removes it, e.g. a staging file once copied from.
    pub fn remove(&mut self, path: &Path) -> Result<()> {
        self.paths.retain(|p| p != path);
        std::fs::remove_file(path).map_err(|e| Error::io("can't remove", path, e))
    }

    /// Renames each `(temp, final)` in order, never replacing an existing file, then fsyncs
    /// `dir`, the directory they are in. If any step fails, the renames done so far are undone
    /// (renamed back, or removed if that fails too), and every tracked file is removed when
    /// `self` drops. Files still tracked and not renamed (staging) are removed either way.
    pub fn commit(mut self, renames: &[(PathBuf, PathBuf)], dir: &Path) -> Result<()> {
        let mut done: Vec<&(PathBuf, PathBuf)> = Vec::with_capacity(renames.len());
        let mut failure = None;
        for pair in renames {
            match rename_noreplace(&pair.0, &pair.1) {
                Ok(()) => done.push(pair),
                Err(e) => {
                    failure = Some(Error::io(
                        &format!("can't rename {} to", pair.0.display()),
                        &pair.1,
                        e,
                    ));
                    break;
                }
            }
        }
        if failure.is_none() {
            match fsync_dir(dir) {
                Ok(()) => {
                    for (temp, _) in renames {
                        self.paths.retain(|p| p != temp);
                    }
                    return Ok(());
                }
                Err(e) => failure = Some(Error::io("can't fsync directory", dir, e)),
            }
        }
        for (temp, final_name) in done.into_iter().rev() {
            if rename_noreplace(final_name, temp).is_err() {
                // The temp is tracked, but now lives under the final name: remove it there.
                let _ = std::fs::remove_file(final_name);
            }
        }
        Err(failure.expect("a failure was recorded"))
    }
}

impl Drop for TempFiles {
    fn drop(&mut self) {
        for path in &self.paths {
            match std::fs::remove_file(path) {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => eprintln!(
                    "parquet-resize: warning: can't remove temp file {}: {e}",
                    path.display()
                ),
            }
        }
    }
}

/// Renames `from` to `to`, failing with `AlreadyExists` if `to` exists. Uses
/// `RENAME_NOREPLACE`; on a filesystem without it, checks first and renames.
pub fn rename_noreplace(from: &Path, to: &Path) -> io::Result<()> {
    match rustix::fs::renameat_with(CWD, from, CWD, to, RenameFlags::NOREPLACE) {
        Ok(()) => Ok(()),
        Err(Errno::INVAL | Errno::NOSYS | Errno::OPNOTSUPP) => {
            if std::fs::symlink_metadata(to).is_ok() {
                return Err(io::Error::from(io::ErrorKind::AlreadyExists));
            }
            std::fs::rename(from, to)
        }
        Err(e) => Err(e.into()),
    }
}

/// Fsyncs directory `dir`, so the names in it are durable.
pub fn fsync_dir(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dropping_removes_what_was_created() {
        let dir = tempfile::tempdir().unwrap();
        let a = dir.path().join(".a.tmp");
        {
            let mut temps = TempFiles::new();
            temps.create(&a).unwrap();
            assert!(a.exists());
            // An existing file is never taken over.
            assert!(temps.create(&a).is_err());
        }
        assert!(!a.exists());
    }

    #[test]
    fn a_failed_commit_undoes_its_renames() {
        let dir = tempfile::tempdir().unwrap();
        let d = dir.path();
        let mut temps = TempFiles::new();
        for n in ["a", "b"] {
            temps.create(&d.join(temp_name(n))).unwrap();
        }
        // Someone else's file under the second final name.
        std::fs::write(d.join("b"), b"theirs").unwrap();
        let renames = vec![
            (d.join(temp_name("a")), d.join("a")),
            (d.join(temp_name("b")), d.join("b")),
        ];
        let err = temps.commit(&renames, d).unwrap_err();
        assert_eq!(err.exit_code(), 5);
        assert!(!d.join("a").exists());
        assert!(!d.join(temp_name("a")).exists());
        assert!(!d.join(temp_name("b")).exists());
        assert_eq!(std::fs::read(d.join("b")).unwrap(), b"theirs");
    }

    #[test]
    fn a_commit_renames_everything() {
        let dir = tempfile::tempdir().unwrap();
        let d = dir.path();
        let mut temps = TempFiles::new();
        temps.create(&d.join(temp_name("a"))).unwrap();
        temps.create(&d.join("staging")).unwrap();
        let renames = vec![(d.join(temp_name("a")), d.join("a"))];
        temps.commit(&renames, d).unwrap();
        assert!(d.join("a").exists());
        assert!(!d.join(temp_name("a")).exists());
        assert!(!d.join("staging").exists(), "staging files are removed");
    }

    #[test]
    fn kept_files_are_hard_linked_on_one_filesystem() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in");
        std::fs::write(&input, b"data").unwrap();
        let link = dir.path().join("in-link");
        std::os::unix::fs::symlink(&input, &link).unwrap();
        let temp = dir.path().join(temp_name("out"));
        let mut temps = TempFiles::new();
        let how = place_kept(&link, &temp, &mut temps, &Stop::new()).unwrap();
        assert_eq!(how, Placement::Hardlink);
        let (a, b) = (
            std::fs::metadata(&input).unwrap(),
            std::fs::symlink_metadata(&temp).unwrap(),
        );
        assert!(b.is_file(), "the link is to the file, not the symlink");
        assert_eq!((a.dev(), a.ino()), (b.dev(), b.ino()));
    }

    #[test]
    fn free_space_is_checked_per_filesystem() {
        let dir = tempfile::tempdir().unwrap();
        let free = free_bytes(dir.path()).unwrap();
        let need = |bytes| SpaceNeed {
            dir: dir.path().to_owned(),
            option: "--out-dir",
            bytes,
        };
        check_free_space(&[need(1)]).unwrap();
        // Each need fits alone and the two together don't, with a wide margin: other tests
        // create and delete files on the same filesystem while this one runs.
        let each = free - free / 4;
        check_free_space(&[need(each)]).unwrap();
        let err = check_free_space(&[need(each), need(each)]).unwrap_err();
        assert_eq!(err.exit_code(), 5);
        assert!(err.to_string().contains("out of space"), "{err}");
    }
}
