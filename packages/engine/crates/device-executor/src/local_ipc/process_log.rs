//! Bounded process output and the device-owned, byte-addressable disk copy.

use std::{
    collections::VecDeque,
    fs::{self, File, Metadata},
    io,
    os::{
        fd::OwnedFd,
        unix::fs::{FileExt, MetadataExt},
    },
    path::{Path, PathBuf},
    time::{Duration, SystemTime},
};

#[cfg(target_os = "linux")]
use rustix::fs::fstat;
#[cfg(target_os = "macos")]
use rustix::fs::getpath;
use rustix::{
    fs::{AtFlags, CWD, FileType, Mode, OFlags, mkdirat, openat, unlinkat},
    io::Errno,
};
use sha2::{Digest, Sha256};

use crate::local_ipc::tree;

const LIVE_BYTES: usize = 1024 * 1024;
const DISK_BYTES: usize = 2 * LIVE_BYTES;
const HEAD_BYTES: usize = 256 * 1024;
const RETENTION: Duration = Duration::from_secs(7 * 24 * 60 * 60);
const DIRECTORY_BYTES: u64 = 200 * 1024 * 1024;
const MAX_OFFSET: u64 = 9_007_199_254_740_991;

#[derive(Default)]
pub(super) struct Window {
    head: Vec<u8>,
    tail: VecDeque<u8>,
    next: u64,
    live: bool,
}

pub(super) struct Chunk {
    pub(super) base: u64,
    pub(super) bytes: Vec<u8>,
}

impl Chunk {
    pub(super) fn next(&self) -> u64 {
        self.base + self.bytes.len() as u64
    }
}

impl Window {
    pub(super) fn append(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.next = self
            .next
            .checked_add(bytes.len() as u64)
            .filter(|next| *next <= MAX_OFFSET)
            .ok_or(io::ErrorKind::FileTooLarge)?;
        let head = (HEAD_BYTES - self.head.len()).min(bytes.len());
        self.head.extend_from_slice(&bytes[..head]);
        let capacity = if self.live { LIVE_BYTES } else { DISK_BYTES };
        let bytes = &bytes[bytes.len().saturating_sub(capacity)..];
        let remove = (self.tail.len() + bytes.len()).saturating_sub(capacity);
        self.tail.drain(..remove);
        self.tail.extend(bytes);
        Ok(())
    }

    pub(super) fn retain_live(&mut self) {
        self.live = true;
        self.tail
            .drain(..self.tail.len().saturating_sub(LIVE_BYTES));
        self.tail.shrink_to(LIVE_BYTES);
    }

    pub(super) fn next(&self) -> u64 {
        self.next
    }

    pub(super) fn base(&self) -> u64 {
        self.next.saturating_sub(LIVE_BYTES as u64)
    }

    pub(super) fn read(&self, offset: u64, limit: usize) -> Chunk {
        let base = offset.clamp(self.base(), self.next);
        let start = self.tail.len() - (self.next - base) as usize;
        Chunk {
            base,
            bytes: self.tail.range(start..).take(limit).copied().collect(),
        }
    }

    fn all(&self) -> impl Iterator<Item = u8> + '_ {
        self.tail.iter().copied()
    }

    fn compacted(&self) -> Compacted {
        let tail = self
            .tail
            .range(self.tail.len().saturating_sub(LIVE_BYTES)..)
            .copied()
            .collect::<Vec<_>>();
        let omitted = self
            .next
            .saturating_sub((self.head.len() + tail.len()) as u64);
        Compacted {
            head: self.head.clone(),
            tail,
            next: self.next,
            omitted,
        }
    }
}

pub(super) struct Compacted {
    head: Vec<u8>,
    tail: Vec<u8>,
    next: u64,
    omitted: u64,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct Inode(u64, u64);

impl Inode {
    fn of(facts: &Metadata) -> Self {
        Self(facts.dev(), facts.ino())
    }
    fn of_stat(facts: &rustix::fs::Stat) -> Self {
        Self(facts.st_dev as u64, facts.st_ino)
    }
}

#[derive(Clone, Copy)]
struct Range {
    start: u64,
    file_offset: u64,
    length: usize,
}

impl Range {
    fn end(self) -> u64 {
        self.start + self.length as u64
    }
}

pub(super) struct Sink {
    file: File,
    path: PathBuf,
    inode: Inode,
    file_len: usize,
    ranges: Vec<Range>,
    complete: bool,
}

impl Sink {
    pub(super) fn open(
        root: &Path,
        root_dir: &OwnedFd,
        id: &str,
        started: SystemTime,
        active: &[Inode],
        output: &Window,
    ) -> io::Result<Self> {
        if !descriptor_is(&root_dir, root)? {
            return Err(changed());
        }
        match mkdirat(root_dir, "process-logs", Mode::from_raw_mode(0o700)) {
            Ok(()) | Err(Errno::EXIST) => (),
            Err(error) => return Err(error.into()),
        }
        let path = root.join("process-logs");
        let directory = openat(
            root_dir,
            "process-logs",
            tree::DIRECTORY_FLAGS,
            Mode::empty(),
        )?;
        if !descriptor_is(&directory, &path)? {
            return Err(changed());
        }
        cleanup(&directory, active);
        let start_ms = started
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis();
        let name = format!("{id}-{start_ms}.log");
        let flags = OFlags::RDWR
            | OFlags::CREATE
            | OFlags::EXCL
            | OFlags::NOFOLLOW
            | OFlags::CLOEXEC
            | OFlags::NONBLOCK;
        let file = File::from(openat(
            &directory,
            name.as_str(),
            flags,
            Mode::from_raw_mode(0o600),
        )?);
        let path = path.join(name);
        let facts = file.metadata()?;
        if !facts.is_file()
            || facts.mode() & 0o077 != 0
            || !descriptor_is(&file, &path)?
            || path.to_str().is_none()
        {
            return Err(changed());
        }
        let mut sink = Self {
            file,
            path,
            inode: Inode::of(&facts),
            file_len: 0,
            ranges: vec![Range {
                start: 0,
                file_offset: 0,
                length: 0,
            }],
            complete: true,
        };
        if output.next() >= DISK_BYTES as u64 {
            sink.rewrite(output.compacted())?;
        } else {
            let initial = output.all().collect::<Vec<_>>();
            sink.append(&initial, None)?;
        }
        Ok(sink)
    }

    pub(super) fn path(&self) -> &Path {
        &self.path
    }
    pub(super) fn inode(&self) -> Inode {
        self.inode
    }
    pub(super) fn complete(&self) -> bool {
        self.complete
    }

    #[cfg(test)]
    pub(super) fn replace_writer_with_read_only_descriptor(&mut self) -> io::Result<()> {
        self.file = File::open(&self.path)?;
        Ok(())
    }

    pub(super) fn fold_with(&self, count: usize, window: &Window) -> Option<Compacted> {
        (self.file_len + count >= DISK_BYTES).then(|| window.compacted())
    }

    pub(super) fn append(&mut self, bytes: &[u8], fold: Option<Compacted>) -> io::Result<()> {
        if self.file.metadata()?.len() != self.file_len as u64 {
            return Err(changed());
        }
        if let Some(fold) = fold {
            return self.rewrite(fold);
        }
        self.file.write_all_at(bytes, self.file_len as u64)?;
        self.file_len += bytes.len();
        if let Some(last) = self.ranges.last_mut() {
            last.length += bytes.len();
        }
        Ok(())
    }

    fn rewrite(&mut self, fold: Compacted) -> io::Result<()> {
        // The ranges retain the cumulative gap for original-stream reads.
        // The file marker describes only the bytes removed by this rewrite.
        let previous_gap = match self.ranges.as_slice() {
            [head, tail] => tail.start - head.end(),
            _ => 0,
        };
        let newly_omitted = fold.omitted - previous_gap;
        let marker = format!("\n[... {newly_omitted} bytes omitted ...]\n");
        let tail_offset = fold.head.len() + marker.len();
        self.file.write_all_at(&fold.head, 0)?;
        self.file
            .write_all_at(marker.as_bytes(), fold.head.len() as u64)?;
        self.file.write_all_at(&fold.tail, tail_offset as u64)?;
        self.file_len = tail_offset + fold.tail.len();
        self.file.set_len(self.file_len as u64)?;
        self.ranges = vec![
            Range {
                start: 0,
                file_offset: 0,
                length: fold.head.len(),
            },
            Range {
                start: fold.next - fold.tail.len() as u64,
                file_offset: tail_offset as u64,
                length: fold.tail.len(),
            },
        ];
        self.complete = false;
        Ok(())
    }

    pub(super) fn seal(self, complete: bool) -> io::Result<Archive> {
        let before = Stamp::of(&self.file.metadata()?)?;
        let hash = content_hash(&self.file, self.file_len as u64)?;
        let after = Stamp::of(&self.file.metadata()?)?;
        if before != after || before.inode != self.inode || before.size != self.file_len as u64 {
            return Err(changed());
        }
        Ok(Archive {
            path: self.path,
            stamp: before,
            hash,
            ranges: self.ranges,
            complete: self.complete && complete,
        })
    }
}

#[derive(PartialEq, Eq)]
struct Stamp {
    inode: Inode,
    size: u64,
    modified: (i64, i64),
    changed: (i64, i64),
}

impl Stamp {
    fn of(facts: &Metadata) -> io::Result<Self> {
        if !facts.is_file() || facts.len() > DISK_BYTES as u64 {
            return Err(changed());
        }
        Ok(Self {
            inode: Inode::of(facts),
            size: facts.len(),
            modified: (facts.mtime(), facts.mtime_nsec()),
            changed: (facts.ctime(), facts.ctime_nsec()),
        })
    }
}

pub(super) struct Archive {
    path: PathBuf,
    stamp: Stamp,
    hash: [u8; 32],
    ranges: Vec<Range>,
    pub(super) complete: bool,
}

impl Archive {
    pub(super) fn base(&self, next: u64) -> u64 {
        self.ranges.first().map_or(next, |range| range.start)
    }

    pub(super) fn verify(&self) -> io::Result<()> {
        self.read(0, 0, 0).map(|_| ())
    }

    pub(super) fn read(&self, offset: u64, limit: usize, next: u64) -> io::Result<Chunk> {
        let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC;
        let file = File::from(openat(CWD, &self.path, flags, Mode::empty())?);
        let verify = || -> io::Result<()> {
            if Stamp::of(&file.metadata()?)? != self.stamp
                || Stamp::of(&fs::symlink_metadata(&self.path)?)? != self.stamp
                || !descriptor_is(&file, &self.path)?
                || content_hash(&file, self.stamp.size)? != self.hash
            {
                return Err(changed());
            }
            Ok(())
        };
        verify()?;
        let mut result = Chunk {
            base: next,
            bytes: Vec::new(),
        };
        if let Some(range) = self.ranges.iter().find(|range| offset < range.end()) {
            result.base = offset.max(range.start);
            let count = limit.min((range.end() - result.base) as usize);
            result.bytes.resize(count, 0);
            file.read_exact_at(
                &mut result.bytes,
                range.file_offset + result.base - range.start,
            )?;
        }
        verify()?;
        Ok(result)
    }
}

fn content_hash(file: &File, length: u64) -> io::Result<[u8; 32]> {
    let mut hash = Sha256::new();
    // Read without altering the held write descriptor's position.
    let mut buffer = [0; 32 * 1024];
    let mut offset = 0;
    while offset < length {
        let count = (length - offset).min(buffer.len() as u64) as usize;
        file.read_exact_at(&mut buffer[..count], offset)?;
        hash.update(&buffer[..count]);
        offset += count as u64;
    }
    Ok(hash.finalize().into())
}

pub(super) fn pin_root(path: &Path) -> io::Result<(PathBuf, OwnedFd)> {
    let path = fs::canonicalize(path)?;
    let directory = openat(CWD, &path, tree::DIRECTORY_FLAGS, Mode::empty())?;
    if !descriptor_is(&directory, &path)? {
        return Err(changed());
    }
    Ok((path, directory))
}

/// Whether the open descriptor is the entry currently named by `expected`.
/// Callers refuse to continue when this is `false` or errors, so a directory
/// or log file replaced after it was opened never receives process output.
///
/// macOS asks the kernel for the descriptor's path. Linux compares the
/// descriptor's own identity (`fstat`) with the entry at `expected`
/// (`statat`, no symlink follow) through the shared `tree::same_entry`
/// rule, so a renamed, replaced or deleted target is refused by identity
/// rather than by trusting a path string. No procfs is needed.
#[cfg(any(target_os = "macos", target_os = "linux"))]
fn descriptor_is(fd: impl std::os::fd::AsFd, expected: &Path) -> io::Result<bool> {
    #[cfg(target_os = "macos")]
    return Ok(descriptor_path(fd)? == expected);
    #[cfg(target_os = "linux")]
    {
        let opened = fstat(fd)?;
        let named = tree::named(CWD, expected)?;
        Ok(tree::same_entry(&opened, &named))
    }
}

#[cfg(target_os = "macos")]
fn descriptor_path(fd: impl std::os::fd::AsFd) -> io::Result<PathBuf> {
    use std::os::unix::ffi::OsStrExt;
    let path = getpath(fd)?;
    Ok(PathBuf::from(std::ffi::OsStr::from_bytes(path.to_bytes())))
}

fn changed() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "Device process log changed")
}

fn cleanup(directory: &std::os::fd::OwnedFd, active: &[Inode]) {
    let cutoff = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default()
        .saturating_sub(RETENTION)
        .as_secs() as i64;
    let Ok(entries) = tree::entries(directory) else {
        return;
    };
    let mut removable = Vec::new();
    let mut total = 0_u64;
    for entry in entries.flatten() {
        let Some(name) = tree::entry_name(&entry) else {
            continue;
        };
        let name = Path::new(name);
        if name.extension() != Some(std::ffi::OsStr::new("log")) {
            continue;
        }
        let Ok(facts) = tree::named(directory, name) else {
            continue;
        };
        if tree::kind(&facts) != FileType::RegularFile {
            continue;
        }
        let size = u64::try_from(facts.st_size).unwrap_or_default();
        if !active.contains(&Inode::of_stat(&facts)) {
            if facts.st_mtime < cutoff && remove_unchanged(directory, name, &facts) {
                continue;
            }
            removable.push((name.to_owned(), facts, size));
        }
        total = total.saturating_add(size);
    }
    if total <= DIRECTORY_BYTES {
        return;
    }
    removable.sort_unstable_by(|(name_a, a, _), (name_b, b, _)| {
        (a.st_mtime, a.st_mtime_nsec, name_a).cmp(&(b.st_mtime, b.st_mtime_nsec, name_b))
    });
    for (name, facts, size) in removable {
        if total < DIRECTORY_BYTES {
            break;
        }
        if remove_unchanged(directory, &name, &facts) {
            total = total.saturating_sub(size);
        }
    }
}

fn remove_unchanged(
    directory: &std::os::fd::OwnedFd,
    name: &Path,
    facts: &rustix::fs::Stat,
) -> bool {
    tree::named(directory, name).is_ok_and(|current| {
        tree::same_entry(facts, &current)
            && (facts.st_size, facts.st_mtime, facts.st_mtime_nsec)
                == (current.st_size, current.st_mtime, current.st_mtime_nsec)
    }) && unlinkat(directory, name, AtFlags::empty()).is_ok()
}
