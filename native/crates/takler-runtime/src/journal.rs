//! Local recovery journal for the experimental durable owner. Each record
//! precedes any reply, grant or notice that depends on it. The committed
//! length and digest are independent of the two data copies. A short backup
//! is never a reason to roll back an execution decision.
use nix::libc::{O_NOFOLLOW, O_NONBLOCK};
use nix::unistd::Uid;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::fs::{self, File, OpenOptions};
use std::io::{ErrorKind, Read, Seek, Write};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use takler_core::Error;

const BAD: Error = Error::State("invalid or incomplete recovery journal");
const IO: Error = Error::State("recovery journal I/O failed");
const UNSAFE: Error = Error::State("expected private recovery files owned by this user");
const LIMIT: u64 = 1024 * 1024 * 1024;
const FRAME: usize = 68 * 1024 * 1024;
const HEAD_LIMIT: usize = 2048;
const IMAGE_LIMIT: usize = 512 * 1024 * 1024;
pub(crate) const DEFAULT_CHECKPOINT_BYTES: u64 = 128 * 1024 * 1024;
const MAX_TAIL_RECORDS: u64 = 65_536;
const MAX_TAIL_BYTES: u64 = 256 * 1024 * 1024;
const PRIMARY: &str = "primary";
const BACKUP: &str = "backup";

/// A lower bound kept independently of the two local journal copies.
pub struct JournalPosition {
    pub instance: String,
    pub generation: u64,
    pub position: u64,
}

#[derive(Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Head {
    instance: String,
    generation: u64,
    // Number of operations reflected in the first frame. 'records' counts
    // physical frames in this generation, including the private image.
    through: u64,
    image_bytes: u64,
    records: u64,
    bytes: u64,
    sha256: [u8; 32],
    // Only a bounded background turn with no worker grants can be
    // committed in the marker before its frame reaches both copies.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    scan: Vec<u8>,
}

impl Head {
    fn position(&self) -> u64 {
        self.through + self.records - 1
    }

    fn name(&self, side: &str) -> String {
        if self.generation == 0 {
            side.into()
        } else {
            format!("{side}.{}", self.generation)
        }
    }

    fn read(directory: &Path) -> Result<Self, Error> {
        let mut raw = Vec::new();
        file(&directory.join("head"), false)?
            .take(HEAD_LIMIT as u64 + 1)
            .read_to_end(&mut raw)
            .map_err(|_| IO)?;
        if raw.len() > HEAD_LIMIT {
            return Err(BAD);
        }
        let head: Self = serde_json::from_slice(&raw).map_err(|_| BAD)?;
        if !crate::service::history::valid_id(&head.instance)
            || head.records == 0
            || head.bytes > LIMIT
            || head.image_bytes < 5
            || head.image_bytes > head.bytes
            || head.image_bytes > IMAGE_LIMIT as u64 + 4
            || head.records - 1 > (head.bytes - head.image_bytes) / 5
            || head.through.checked_add(head.records).is_none()
            || (head.generation == 0 && head.through != 0)
        {
            return Err(BAD);
        }
        // A possibly newer published copy makes an older marker unsafe.
        // Incomplete non-authorizing drafts use a different namespace.
        for entry in directory.read_dir().map_err(|_| IO)? {
            let name = entry.map_err(|_| IO)?.file_name();
            if let Some((PRIMARY | BACKUP, suffix)) = name.to_str().and_then(|s| s.split_once('.'))
                && suffix.parse::<u64>().is_ok_and(|g| g > head.generation)
            {
                return Err(BAD);
            }
        }
        Ok(head)
    }
}

pub(crate) struct Journal {
    checkpoint_bytes: u64,
    directory: PathBuf,
    lock: File,
    primary: File,
    backup: File,
    files: [FileStamp; 2],
    digest: Sha256,
    head: Head,
    repaired: Option<&'static str>,
    completed: [u64; 2],
    failed: bool,
}

fn private(meta: &fs::Metadata) -> bool {
    meta.uid() == Uid::effective().as_raw() && meta.mode() & 0o077 == 0
}

// A held descriptor survives unlink or rename. Verify its directory entry,
// including replacement by another file of exactly the committed length.
#[derive(PartialEq, Eq)]
struct FileStamp {
    device: u64,
    inode: u64,
    bytes: u64,
    changed: (i64, i64),
}

impl FileStamp {
    fn read(meta: fs::Metadata) -> Result<Self, Error> {
        if !meta.is_file() || !private(&meta) || meta.nlink() != 1 {
            return Err(UNSAFE);
        }
        Ok(Self {
            device: meta.dev(),
            inode: meta.ino(),
            bytes: meta.len(),
            changed: (meta.ctime(), meta.ctime_nsec()),
        })
    }

    fn held(a: &File, b: &File) -> Result<[Self; 2], Error> {
        let stamp = |f: &File| Self::read(f.metadata().map_err(|_| IO)?);
        Ok([stamp(a)?, stamp(b)?])
    }
}

fn acquire(path: &Path) -> Result<(PathBuf, File), Error> {
    let meta = fs::symlink_metadata(path).map_err(|_| UNSAFE)?;
    if !meta.is_dir() || !private(&meta) {
        return Err(UNSAFE);
    }
    let path = path.canonicalize().map_err(|_| IO)?;
    let lock = File::open(&path).map_err(|_| IO)?;
    lock.try_lock()
        .map_err(|_| Error::State("recovery directory is in use"))?;
    Ok((path, lock))
}

fn file(path: &Path, new: bool) -> Result<File, Error> {
    let f = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(new)
        .mode(0o600)
        .custom_flags(O_NOFOLLOW | O_NONBLOCK)
        .open(path)
        .map_err(|error| match error.kind() {
            ErrorKind::NotFound if !new => Error::State("missing recovery journal file"),
            _ => IO,
        })?;
    let meta = f.metadata().map_err(|_| IO)?;
    if !meta.is_file() || !private(&meta) || meta.nlink() != 1 {
        return Err(UNSAFE);
    }
    Ok(f)
}

struct CheckedCopy {
    file: File,
    hash: Sha256,
    missing: usize,
}

impl CheckedCopy {
    fn finish(mut self, head: &Head, completed: &mut u64) -> Result<(File, Sha256), Error> {
        if self.missing != 0 {
            let tail = &head.scan[head.scan.len() - self.missing..];
            self.file
                .write_all(tail)
                .and_then(|_| self.file.sync_data())
                .map_err(|_| IO)?;
            *completed = self.missing as u64;
        }
        Ok((self.file, self.hash))
    }
}

fn checked_copy(path: &Path, head: &Head) -> Result<Option<CheckedCopy>, Error> {
    if !path.try_exists().map_err(|_| IO)? {
        return Ok(None);
    }
    let mut f = file(path, false)?;
    let size = f.metadata().map_err(|_| IO)?.len();
    if size > head.bytes {
        // A stale head or an interrupted commit needs inspection. Never
        // truncate a possible grant or silently use an older frontier.
        return Err(BAD);
    }
    let prior = head.bytes - head.scan.len() as u64;
    if size < prior {
        return Ok(None);
    }
    let mut hash = Sha256::new();
    let n = std::io::copy(&mut (&mut f).take(prior), &mut hash).map_err(|_| IO)?;
    let present = (size - prior) as usize;
    let mut tail = [0; HEAD_LIMIT];
    f.read_exact(&mut tail[..present]).map_err(|_| IO)?;
    if f.metadata().map_err(|_| IO)?.len() != size {
        return Err(BAD);
    }
    hash.update(&head.scan);
    if n != prior
        || tail[..present] != head.scan[..present]
        || <[u8; 32]>::from(hash.clone().finalize()) != head.sha256
    {
        return Ok(None);
    }
    Ok(Some(CheckedCopy {
        file: f,
        hash,
        missing: head.scan.len() - present,
    }))
}

/// Preserve a damaged file verbatim. Only an exact copy of the committed
/// history can be the source for a repair.
fn restore(dir: &Path, name: &str, source: &mut File, head: &Head) -> Result<File, Error> {
    let path = dir.join(name);
    if path.try_exists().map_err(|_| IO)? {
        let saved = dir.join(format!("{name}.damaged-{}", head.records));
        if saved.try_exists().map_err(|_| IO)? {
            return Err(BAD);
        }
        fs::rename(&path, saved).map_err(|_| IO)?;
    }
    source.rewind().map_err(|_| IO)?;
    let mut copy = file(&path, true)?;
    std::io::copy(source, &mut copy).map_err(|_| IO)?;
    copy.sync_all().map_err(|_| IO)?;
    drop(copy);
    Ok(checked_copy(&path, head)?
        .filter(|c| c.missing == 0)
        .ok_or(BAD)?
        .file)
}

impl Journal {
    fn verify_paths(&self) -> Result<(), Error> {
        let live = fs::symlink_metadata(&self.directory).map_err(|_| IO)?;
        let locked = self.lock.metadata().map_err(|_| IO)?;
        if !live.is_dir()
            || !private(&live)
            || (live.dev(), live.ino()) != (locked.dev(), locked.ino())
        {
            return Err(UNSAFE);
        }
        for (side, expected) in [PRIMARY, BACKUP].into_iter().zip(&self.files) {
            let path = self.directory.join(self.head.name(side));
            let stamp = FileStamp::read(fs::symlink_metadata(path).map_err(|_| IO)?)?;
            if stamp.bytes != self.head.bytes || stamp != *expected {
                return Err(BAD);
            }
        }
        if self.directory.join("next").try_exists().map_err(|_| IO)?
            || self.head.records != 0 && Head::read(&self.directory)? != self.head
        {
            return Err(BAD);
        }
        Ok(())
    }

    pub(crate) fn validate_threshold(size: u64) -> Result<(), Error> {
        if !(4096..=MAX_TAIL_BYTES).contains(&size) {
            return Err(Error::State("checkpoint_bytes must be in 4096..=268435456"));
        }
        Ok(())
    }

    pub(crate) fn set_threshold(&mut self, size: u64) {
        self.checkpoint_bytes = size;
    }

    pub(crate) fn tail(&self) -> (u64, u64) {
        (
            self.head.bytes - self.head.image_bytes,
            self.head.records - 1,
        )
    }

    pub(crate) fn due(&self) -> bool {
        let (bytes, records) = self.tail();
        bytes >= self.checkpoint_bytes || records >= MAX_TAIL_RECORDS
    }

    pub(crate) fn create(path: &Path, instance: &str) -> Result<Self, Error> {
        let (directory, lock) = acquire(path)?;
        if directory.read_dir().map_err(|_| IO)?.next().is_some() {
            return Err(Error::State("use recovery for an existing journal"));
        }
        let primary = file(&directory.join(PRIMARY), true)?;
        let backup = file(&directory.join(BACKUP), true)?;
        Ok(Self {
            files: FileStamp::held(&primary, &backup)?,
            checkpoint_bytes: DEFAULT_CHECKPOINT_BYTES,
            directory,
            lock,
            primary,
            backup,
            digest: Sha256::new(),
            failed: false,
            head: Head {
                instance: instance.into(),
                generation: 0,
                through: 0,
                image_bytes: 0,
                records: 0,
                bytes: 0,
                sha256: [0; 32],
                scan: Vec::new(),
            },
            repaired: None,
            completed: [0; 2],
        })
    }

    pub(crate) fn open(
        path: &Path,
        expected: Option<&JournalPosition>,
        is_scan: impl FnOnce(&[u8]) -> bool,
    ) -> Result<Self, Error> {
        let (directory, lock) = acquire(path)?;
        if directory.join("next").try_exists().map_err(|_| IO)? {
            return Err(BAD);
        }
        let head = Head::read(&directory)?;
        if let Some(prior) = expected
            && (prior.instance != head.instance
                || prior.generation > head.generation
                || prior.position > head.position())
        {
            return Err(Error::State(
                "unexpected recovery journal or earlier position",
            ));
        }
        if !head.scan.is_empty() {
            let (prefix, body) = head.scan.split_first_chunk::<4>().ok_or(BAD)?;
            if head.records < 2
                || head.image_bytes + head.scan.len() as u64 + 5 * (head.records - 2) > head.bytes
                || body.is_empty()
                || u32::from_le_bytes(*prefix) as usize != body.len()
                || !is_scan(body)
            {
                return Err(BAD);
            }
        }
        // Inspect both frontiers before writing even one byte. In
        // particular, a long copy still prevents a repair of its peer.
        let primary = checked_copy(&directory.join(head.name(PRIMARY)), &head)?;
        let backup = checked_copy(&directory.join(head.name(BACKUP)), &head)?;
        let mut completed = [0; 2];
        let primary = primary
            .map(|c| c.finish(&head, &mut completed[0]))
            .transpose()?;
        let backup = backup
            .map(|c| c.finish(&head, &mut completed[1]))
            .transpose()?;
        let (primary, backup, digest, repaired) = match (primary, backup) {
            (Some((a, d)), Some((b, _))) => (a, b, d, None),
            (None, Some((mut b, d))) => (
                restore(&directory, &head.name(PRIMARY), &mut b, &head)?,
                b,
                d,
                Some(PRIMARY),
            ),
            (Some((mut a, d)), None) => {
                let b = restore(&directory, &head.name(BACKUP), &mut a, &head)?;
                (a, b, d, Some(BACKUP))
            }
            (None, None) => return Err(BAD),
        };
        lock.sync_all().map_err(|_| IO)?;
        Ok(Self {
            files: FileStamp::held(&primary, &backup)?,
            checkpoint_bytes: DEFAULT_CHECKPOINT_BYTES,
            directory,
            lock,
            primary,
            backup,
            digest,
            head,
            repaired,
            completed,
            failed: false,
        })
    }

    pub(crate) fn checkpoint_id(&self) -> (u64, u64) {
        (self.head.generation, self.head.through)
    }

    pub(crate) fn instance(&self) -> &str {
        &self.head.instance
    }

    pub(crate) fn status(&self) -> serde_json::Value {
        serde_json::json!({"records":self.head.records,"bytes":self.head.bytes,
            "instance": self.head.instance, "position": self.head.position(),
            "generation":self.head.generation,"through":self.head.through,
            "image_bytes":self.head.image_bytes,"tail_records":self.head.records-1,
            "checkpoint_bytes":self.checkpoint_bytes,"checkpoint_records":MAX_TAIL_RECORDS,
            "image_limit_bytes":IMAGE_LIMIT,
            "tail_bytes":self.head.bytes-self.head.image_bytes,
            "limit_bytes":LIMIT,"repaired":self.repaired,
            "completed_bytes":{"primary":self.completed[0],"backup":self.completed[1]}})
    }

    /// Verify the complete stream before interpreting it. At most one
    /// decoded operation and one bounded frame are needed during replay.
    pub(crate) fn read(
        &mut self,
        mut apply: impl FnMut(&[u8]) -> Result<(), Error>,
    ) -> Result<(), Error> {
        self.primary.rewind().map_err(|_| IO)?;
        let mut remaining = self.head.bytes;
        let mut bytes = Vec::new();
        for i in 0..self.head.records {
            let mut prefix = [0; 4];
            self.primary.read_exact(&mut prefix).map_err(|_| BAD)?;
            let n = u32::from_le_bytes(prefix) as usize;
            if n == 0
                || n as u64 + 4 > remaining
                || (i == 0 && n as u64 + 4 != self.head.image_bytes)
                || (i != 0 && n > FRAME)
            {
                return Err(BAD);
            }
            remaining -= 4 + n as u64;
            bytes.resize(n, 0);
            self.primary.read_exact(&mut bytes).map_err(|_| BAD)?;
            apply(&bytes)?;
        }
        if remaining != 0 {
            return Err(BAD);
        }
        Ok(())
    }

    pub(crate) fn append(&mut self, bytes: &[u8]) -> Result<(), Error> {
        self.commit(bytes, false)
    }

    pub(crate) fn append_scan(&mut self, bytes: &[u8]) -> Result<(), Error> {
        self.commit(bytes, true)
    }

    fn commit(&mut self, bytes: &[u8], scan: bool) -> Result<(), Error> {
        if self.failed {
            return Err(IO);
        }
        self.failed = true;
        if bytes.is_empty()
            || bytes.len() > FRAME
            || self.head.bytes + 4 + bytes.len() as u64 > LIMIT
            || self
                .head
                .through
                .checked_add(self.head.records + 1)
                .is_none()
        {
            return Err(Error::State("recovery journal size limit"));
        }
        let prefix = (bytes.len() as u32).to_le_bytes();
        self.verify_paths()?;
        self.digest.update(prefix);
        self.digest.update(bytes);
        let mut next = Head {
            instance: self.head.instance.clone(),
            generation: self.head.generation,
            through: self.head.through,
            image_bytes: if self.head.records == 0 {
                4 + bytes.len() as u64
            } else {
                self.head.image_bytes
            },
            records: self.head.records + 1,
            bytes: self.head.bytes + 4 + bytes.len() as u64,
            sha256: self.digest.clone().finalize().into(),
            scan: Vec::new(),
        };
        if scan {
            if self.head.records == 0 || bytes.len() > HEAD_LIMIT {
                return Err(BAD);
            }
            next.scan.extend_from_slice(&prefix);
            next.scan.extend_from_slice(bytes);
            // An interrupted draft cannot have changed either copy. A
            // successful recovery appends Recover before another scan.
            let draft = self
                .directory
                .join(format!("scan-{}.draft", next.through + next.records));
            self.publish_head(&next, draft)?;
        }
        for f in [&mut self.primary, &mut self.backup] {
            f.write_all(&prefix)
                .and_then(|_| f.write_all(bytes))
                .and_then(|_| f.sync_data())
                .map_err(|_| IO)?;
        }
        if !scan {
            self.publish_head(&next, self.directory.join("next"))?;
        }
        self.head = next;
        self.files = FileStamp::held(&self.primary, &self.backup)?;
        self.verify_paths()?;
        self.failed = false;
        Ok(())
    }

    fn publish_head(&self, next: &Head, temp: PathBuf) -> Result<(), Error> {
        let raw = serde_json::to_vec(next).map_err(|_| BAD)?;
        if raw.len() > HEAD_LIMIT {
            return Err(BAD);
        }
        let mut marker = file(&temp, true)?;
        marker.write_all(&raw).map_err(|_| IO)?;
        marker.sync_all().map_err(|_| IO)?;
        fs::rename(temp, self.directory.join("head")).map_err(|_| IO)?;
        self.lock.sync_all().map_err(|_| IO)
    }
}

mod rotate;
pub(crate) use rotate::Prepared;

#[cfg(test)]
mod tests;
