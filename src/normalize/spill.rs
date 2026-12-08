//! A [`PageStore`] that spills finished pages to a file in `--staging-dir`, so a column writer
//! holds at most [`SPILL_BUFFER`] of its row group's pages in memory (`docs/spec.md`,
//! "Encoding").
//!
//! Each column chunk gets its own store. Pages are appended to a buffer, which is written to
//! the store's file whenever the next page wouldn't fit; a page larger than the buffer is
//! written directly. The file is created on the first spill, so a chunk that fits in the buffer
//! never touches the disk. It is an unnamed file (`O_TMPFILE`), or where the filesystem lacks
//! that, a named one removed as soon as it is open, so nothing is left behind however the run
//! ends. At the row-group flush the writer takes the pages back in order, one at a time.
//!
//! Every `put` checks the stop flag, so a signal, or another decode run's failure, stops an
//! encoder within one page.

use std::fs::{File, OpenOptions};
use std::io;
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use parquet::arrow::arrow_writer::{PageKey, PageStore, PageStoreArgs, PageStoreFactory};
use parquet::errors::{ParquetError, Result};
use rustix::fs::{Mode, OFlags};

use crate::signals::Stop;

/// The most of a chunk's finished pages a store holds in memory.
pub const SPILL_BUFFER: usize = 256 << 10;

/// Creates a [`SpillStore`] for each column chunk, spilling into `dir`.
#[derive(Debug)]
pub struct SpillFactory {
    dir: PathBuf,
    stop: Stop,
}

impl SpillFactory {
    pub fn new(dir: PathBuf, stop: Stop) -> Self {
        SpillFactory { dir, stop }
    }
}

impl PageStoreFactory for SpillFactory {
    fn create(&self, _args: &PageStoreArgs<'_>) -> Result<Box<dyn PageStore>> {
        Ok(Box::new(SpillStore {
            dir: self.dir.clone(),
            stop: self.stop.clone(),
            file: None,
            spilled: 0,
            pending: Vec::new(),
            pages: Vec::new(),
        }))
    }
}

/// One column chunk's pages: bytes `0..spilled` are in the file, the rest in `pending`.
pub struct SpillStore {
    dir: PathBuf,
    stop: Stop,
    file: Option<File>,
    spilled: u64,
    pending: Vec<u8>,
    /// Each page's offset and length, in the order put.
    pages: Vec<(u64, usize)>,
}

fn external(e: io::Error) -> ParquetError {
    ParquetError::External(Box::new(e))
}

impl SpillStore {
    fn file(&mut self) -> io::Result<&File> {
        if self.file.is_none() {
            self.file = Some(spill_file(&self.dir)?);
        }
        Ok(self.file.as_ref().expect("just created"))
    }

    /// Writes `bytes` at the end of the file.
    fn append(&mut self, bytes: &[u8]) -> io::Result<()> {
        let at = self.spilled;
        self.file()?.write_all_at(bytes, at)?;
        self.spilled += bytes.len() as u64;
        Ok(())
    }

    fn flush_pending(&mut self) -> io::Result<()> {
        if !self.pending.is_empty() {
            let pending = std::mem::take(&mut self.pending);
            self.append(&pending)?;
            self.pending = pending;
            self.pending.clear();
        }
        Ok(())
    }
}

impl PageStore for SpillStore {
    fn put(&mut self, value: Bytes) -> Result<PageKey> {
        if self.stop.stopping() {
            return Err(external(io::Error::other("stopped")));
        }
        let at = self.spilled + self.pending.len() as u64;
        if self.pending.len() + value.len() > SPILL_BUFFER {
            self.flush_pending().map_err(external)?;
        }
        if value.len() > SPILL_BUFFER {
            self.append(&value).map_err(external)?;
        } else {
            self.pending.extend_from_slice(&value);
        }
        self.pages.push((at, value.len()));
        Ok(PageKey::new(self.pages.len() as u64 - 1))
    }

    fn take(&mut self, key: PageKey) -> Result<Bytes> {
        let &(at, len) = usize::try_from(key.get())
            .ok()
            .and_then(|k| self.pages.get(k))
            .ok_or_else(|| ParquetError::General(format!("invalid page key {}", key.get())))?;
        if at >= self.spilled {
            let from = (at - self.spilled) as usize;
            return Ok(Bytes::copy_from_slice(&self.pending[from..from + len]));
        }
        let mut buf = vec![0u8; len];
        self.file
            .as_ref()
            .expect("spilled bytes have a file")
            .read_exact_at(&mut buf, at)
            .map_err(external)?;
        Ok(Bytes::from(buf))
    }

    fn memory_size(&self) -> usize {
        self.pending.capacity()
    }
}

/// A file in `dir` that no name refers to: `O_TMPFILE`, or a uniquely named file removed at
/// once.
fn spill_file(dir: &std::path::Path) -> io::Result<File> {
    match rustix::fs::open(
        dir,
        OFlags::RDWR | OFlags::TMPFILE | OFlags::CLOEXEC,
        Mode::RUSR | Mode::WUSR,
    ) {
        Ok(fd) => return Ok(File::from(fd)),
        Err(e) if e == rustix::io::Errno::OPNOTSUPP || e == rustix::io::Errno::ISDIR => {}
        Err(e) if e == rustix::io::Errno::INVAL || e == rustix::io::Errno::NOSYS => {}
        Err(e) => return Err(e.into()),
    }
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let name = format!(
        ".parquet-resize-{}-spill-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    );
    let path = dir.join(name);
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(&path)?;
    std::fs::remove_file(&path)?;
    Ok(file)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn store(dir: &std::path::Path, stop: &Stop) -> Box<dyn PageStore> {
        Box::new(SpillStore {
            dir: dir.to_owned(),
            stop: stop.clone(),
            file: None,
            spilled: 0,
            pending: Vec::new(),
            pages: Vec::new(),
        })
    }

    #[test]
    fn pages_come_back_whether_buffered_or_spilled() {
        let dir = tempfile::tempdir().unwrap();
        let stop = Stop::new();
        let mut s = store(dir.path(), &stop);
        let pages: Vec<Bytes> = [10usize, SPILL_BUFFER - 5, 3, SPILL_BUFFER * 2, 7]
            .iter()
            .enumerate()
            .map(|(i, &n)| Bytes::from(vec![i as u8 + 1; n]))
            .collect();
        let keys: Vec<PageKey> = pages.iter().map(|p| s.put(p.clone()).unwrap()).collect();
        assert!(s.memory_size() <= SPILL_BUFFER.next_power_of_two() * 2);
        for (k, p) in keys.iter().zip(&pages) {
            assert_eq!(&s.take(*k).unwrap(), p);
        }
        // Nothing is left under a name in the directory.
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    }

    #[test]
    fn a_stop_fails_the_next_put() {
        let dir = tempfile::tempdir().unwrap();
        let stop = Stop::new();
        let mut s = store(dir.path(), &stop);
        s.put(Bytes::from_static(b"a")).unwrap();
        stop.request(crate::error::Signal::Interrupt);
        assert!(s.put(Bytes::from_static(b"b")).is_err());
    }
}
