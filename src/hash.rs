//! Hashing bytes as they are copied, and hashing them again where they landed (`docs/spec.md`,
//! "Verifying").
//!
//! Every copy reads its source through a [`HashingRead`], which hashes (xxh3, 64-bit) exactly the
//! bytes it hands on, so the source is read once. Verification reads the copy back with
//! [`hash_range`] through a fixed buffer. Both check the [`Stop`] flag as they go, so a signal
//! stops a long copy within one buffer.

use std::fs::File;
use std::io::{self, Read};
use std::os::unix::fs::FileExt;
use std::sync::{Arc, Mutex};

use xxhash_rust::xxh3::Xxh3Default;

use crate::signals::Stop;

/// The size of the buffers copies and verification read through: the most a copy holds of a
/// chunk at once.
pub const COPY_BUFFER: usize = 1 << 20;

/// What a run of bytes hashed to, and how many there were.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Digest {
    pub hash: u64,
    pub bytes: u64,
}

/// A streaming xxh3 hash, with a byte count.
#[derive(Clone, Default)]
pub struct Hasher {
    state: Xxh3Default,
    bytes: u64,
}

impl Hasher {
    pub fn new() -> Self {
        Hasher::default()
    }

    pub fn update(&mut self, bytes: &[u8]) {
        self.state.update(bytes);
        self.bytes += bytes.len() as u64;
    }

    /// The digest of everything so far.
    pub fn digest(&self) -> Digest {
        Digest {
            hash: self.state.digest(),
            bytes: self.bytes,
        }
    }
}

/// The error a [`HashingRead`] returns once a stop is requested. The caller turns it into
/// [`crate::Error::Interrupted`] with [`Stop::explain`].
fn stopped() -> io::Error {
    io::Error::other("stopped by a signal")
}

/// A reader that hashes what it reads into a shared [`Hasher`], and fails once a stop is
/// requested.
pub struct HashingRead<R> {
    inner: R,
    hasher: Arc<Mutex<Hasher>>,
    stop: Stop,
}

impl<R: Read> HashingRead<R> {
    /// Reads `inner`, hashing into `hasher`.
    pub fn new(inner: R, hasher: Arc<Mutex<Hasher>>, stop: Stop) -> Self {
        HashingRead {
            inner,
            hasher,
            stop,
        }
    }
}

impl<R: Read> Read for HashingRead<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.stop.requested().is_some() {
            return Err(stopped());
        }
        let n = self.inner.read(buf)?;
        self.hasher
            .lock()
            .expect("the hasher is never poisoned")
            .update(&buf[..n]);
        Ok(n)
    }
}

/// Hashes `len` bytes of `file` from `start`, through `buf`. Fails with
/// [`io::ErrorKind::UnexpectedEof`] if the file ends first.
pub fn hash_range(
    file: &File,
    start: u64,
    len: u64,
    buf: &mut [u8],
    stop: &Stop,
) -> io::Result<Digest> {
    let mut hasher = Hasher::new();
    let mut at = start;
    let end = start + len;
    while at < end {
        if stop.requested().is_some() {
            return Err(stopped());
        }
        let n = usize::try_from(end - at).map_or(buf.len(), |left| left.min(buf.len()));
        file.read_exact_at(&mut buf[..n], at)?;
        hasher.update(&buf[..n]);
        at += n as u64;
    }
    Ok(hasher.digest())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hashing_reads_hash_what_they_return() {
        let data: Vec<u8> = (0..100_000u32).map(|i| (i % 251) as u8).collect();
        let hasher = Arc::new(Mutex::new(Hasher::new()));
        let mut read = HashingRead::new(&data[..], Arc::clone(&hasher), Stop::new());
        let mut out = Vec::new();
        io::copy(&mut (&mut read).take(60_000), &mut out).unwrap();
        let mut direct = Hasher::new();
        direct.update(&data[..60_000]);
        assert_eq!(hasher.lock().unwrap().digest(), direct.digest());
        assert_eq!(direct.digest().bytes, 60_000);
    }

    #[test]
    fn ranges_hash_like_streams() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("f");
        let data: Vec<u8> = (0..10_000u32).map(|i| (i % 13) as u8).collect();
        std::fs::write(&path, &data).unwrap();
        let file = File::open(&path).unwrap();
        let mut buf = vec![0; 1000];
        let got = hash_range(&file, 123, 5000, &mut buf, &Stop::new()).unwrap();
        let mut direct = Hasher::new();
        direct.update(&data[123..5123]);
        assert_eq!(got, direct.digest());
        let short = hash_range(&file, 9000, 2000, &mut buf, &Stop::new()).unwrap_err();
        assert_eq!(short.kind(), io::ErrorKind::UnexpectedEof);
    }

    #[test]
    fn a_stop_ends_a_read() {
        let stop = Stop::new();
        stop.request(crate::error::Signal::Terminate);
        let hasher = Arc::new(Mutex::new(Hasher::new()));
        let mut read = HashingRead::new(&b"abc"[..], hasher, stop);
        assert!(read.read(&mut [0; 3]).is_err());
    }
}
