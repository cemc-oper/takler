//! A private image is written and verified while the old generation keeps
//! accepting ordered decisions. Only the writer can publish the new marker.
use super::*;
use crate::service::checkpoint::{Cut, Image};
use std::os::unix::fs::FileExt;
use std::sync::atomic::{AtomicU64, Ordering};

const BUSY: Error = Error::State("journal generation still in use");
const LARGE: Error = Error::State("checkpoint size limit");
const CHUNK: usize = 64 * 1024;

pub(crate) struct Plan {
    directory: PathBuf,
    source: Head,
    digest: Sha256,
    slots: [usize; 2],
}

pub(crate) struct Prepared {
    source: Head,
    original: Sha256,
    primary: File,
    backup: File,
    paths: [PathBuf; 2],
    verified: [(i64, i64); 2],
    head: Head,
    digest: Sha256,
}

// Prevent a large current tree from first allocating an unbounded serialized
// image and only then discovering that it cannot fit in a new generation.
#[derive(Default)]
struct Bounded(Vec<u8>);

impl Write for Bounded {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if bytes.len() > IMAGE_LIMIT - self.0.len() {
            return Err(std::io::ErrorKind::FileTooLarge.into());
        }
        self.0
            .try_reserve(bytes.len())
            .map_err(std::io::Error::other)?;
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Plan {
    pub(crate) fn id(&self) -> (u64, u64) {
        (
            self.source.generation + 1,
            self.source.through + self.source.records - 1,
        )
    }

    pub(crate) fn write(self, cut: Cut) -> Result<Prepared, Error> {
        let (generation, through) = self.id();
        let image = cut.image(generation, through)?;
        let mut buf = Bounded::default();
        serde_json::to_writer(&mut buf, &image).map_err(|_| LARGE)?;
        drop(image);
        // Check the actual wire representation, including attempt bindings,
        // before touching the committed files. Never dispatch the rebuilt state.
        serde_json::from_slice::<Image>(&buf.0)
            .map_err(|_| BAD)?
            .rebuild(self.slots, generation, through)?;
        self.write_pair(&buf.0)
    }

    fn write_pair(self, bytes: &[u8]) -> Result<Prepared, Error> {
        static SEQUENCE: AtomicU64 = AtomicU64::new(0);
        let (generation, through) = self.id();
        if bytes.is_empty() || bytes.len() > IMAGE_LIMIT {
            return Err(LARGE);
        }
        let prefix = (bytes.len() as u32).to_le_bytes();
        let mut digest = Sha256::new();
        digest.update(prefix);
        digest.update(bytes);
        let head = Head {
            instance: self.source.instance.clone(),
            generation,
            through,
            image_bytes: bytes.len() as u64 + 4,
            records: 1,
            bytes: bytes.len() as u64 + 4,
            sha256: digest.clone().finalize().into(),
            scan: vec![],
        };
        let id = SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let paths = [PRIMARY, BACKUP].map(|side| {
            self.directory.join(format!(
                "save-{generation}-{through}-{}-{id}-{side}.draft",
                std::process::id()
            ))
        });
        let write = |path: &Path| -> Result<_, Error> {
            let mut out = file(path, true)?;
            out.write_all(&prefix)
                .and_then(|_| out.write_all(bytes))
                .and_then(|_| out.sync_all())
                .map_err(|_| IO)?;
            let stamp = modified(&out)?;
            drop(out);
            Ok((checked_copy(path, &head)?.ok_or(BAD)?.file, stamp))
        };
        let (primary, a) = write(&paths[0])?;
        let (backup, b) = write(&paths[1])?;
        Ok(Prepared {
            source: self.source,
            original: self.digest,
            primary,
            backup,
            verified: [a, b],
            paths,
            head,
            digest,
        })
    }
}

fn modified(file: &File) -> Result<(i64, i64), Error> {
    let info = file.metadata().map_err(|_| IO)?;
    Ok((info.ctime(), info.ctime_nsec()))
}

// Verify both directory identity and byte frontier before rotating any name.
// A shared file lock protects an independent reader of the previous files.
fn verify(path: &Path, held: &File, len: u64) -> Result<(), Error> {
    let live = file(path, false)?.metadata().map_err(|_| IO)?;
    let expected = held.metadata().map_err(|_| IO)?;
    if (expected.dev(), expected.ino(), len) != (live.dev(), live.ino(), live.len()) {
        return Err(BAD);
    }
    held.try_lock().map_err(|_| BUSY)?;
    Ok(())
}

impl Journal {
    pub(crate) fn plan(&self, slots: [usize; 2]) -> Result<Plan, Error> {
        self.verify_paths()?;
        if self.failed || self.head.records == 0 || self.head.generation == u64::MAX {
            return Err(BAD);
        }
        Ok(Plan {
            directory: self.directory.clone(),
            source: self.head.clone(),
            digest: self.digest.clone(),
            slots,
        })
    }

    /// Finish on the owner thread. The cut and its suffix must account for
    /// every operation up to the same frontier as the previous durable owner.
    pub(crate) fn publish(&mut self, mut prepared: Prepared) -> Result<(), Error> {
        self.failed = true;
        self.verify_paths()?;
        let old = &self.head;
        let source = &prepared.source;
        if source.generation != old.generation
            || source.through != old.through
            || source.bytes > old.bytes
            || source.records > old.records
        {
            return Err(BAD);
        }
        let paths = [PRIMARY, BACKUP].map(|side| self.directory.join(old.name(side)));
        verify(&paths[0], &self.primary, old.bytes)?;
        verify(&paths[1], &self.backup, old.bytes)?;
        verify(&prepared.paths[0], &prepared.primary, prepared.head.bytes)?;
        verify(&prepared.paths[1], &prepared.backup, prepared.head.bytes)?;
        if [modified(&prepared.primary)?, modified(&prepared.backup)?] != prepared.verified {
            return Err(BAD);
        }
        prepared.copy_tail(self)?;
        let head = &prepared.head;
        for (draft, side) in prepared.paths.iter().zip([PRIMARY, BACKUP]) {
            let target = self.directory.join(head.name(side));
            if fs::symlink_metadata(&target).is_ok() {
                return Err(BAD);
            }
            fs::rename(draft, target).map_err(|_| IO)?;
        }
        // Publish both data names before the marker. If publication is
        // interrupted, an old marker plus newer names requires inspection.
        self.lock.sync_all().map_err(|_| IO)?;
        self.publish_head(head, self.directory.join("next"))?;
        for path in paths {
            fs::remove_file(path).map_err(|_| IO)?;
        }
        self.lock.sync_all().map_err(|_| IO)?;
        prepared.primary.unlock().map_err(|_| IO)?;
        prepared.backup.unlock().map_err(|_| IO)?;
        self.primary = prepared.primary;
        self.backup = prepared.backup;
        self.digest = prepared.digest;
        self.head = prepared.head;
        self.files = FileStamp::held(&self.primary, &self.backup)?;
        self.verify_paths()?;
        self.failed = false;
        Ok(())
    }
}

impl Prepared {
    fn copy_tail(&mut self, log: &Journal) -> Result<(), Error> {
        let end = &log.head;
        let tail = end.bytes - self.source.bytes;
        if tail + self.head.bytes > LIMIT {
            return Err(LARGE);
        }
        let mut a = vec![0u8; CHUNK];
        let mut b = vec![0u8; CHUNK];
        let mut offset = 0;
        while offset < tail {
            let n = CHUNK.min((tail - offset) as usize);
            let start = self.source.bytes + offset;
            log.primary
                .read_exact_at(&mut a[..n], start)
                .map_err(|_| IO)?;
            log.backup
                .read_exact_at(&mut b[..n], start)
                .map_err(|_| IO)?;
            if a[..n] != b[..n] {
                return Err(BAD);
            }
            self.original.update(&a[..n]);
            self.digest.update(&a[..n]);
            for f in [&mut self.primary, &mut self.backup] {
                f.write_all(&a[..n]).map_err(|_| IO)?;
                f.read_exact_at(&mut b[..n], self.head.bytes + offset)
                    .map_err(|_| IO)?;
                if a[..n] != b[..n] {
                    return Err(BAD);
                }
            }
            offset += n as u64;
        }
        if <[u8; 32]>::from(self.original.clone().finalize()) != end.sha256 {
            return Err(BAD);
        }
        if tail > 0 {
            self.primary.sync_data().map_err(|_| IO)?;
            self.backup.sync_data().map_err(|_| IO)?;
            self.head.scan.clone_from(&end.scan);
        }
        self.head.records += end.records - self.source.records;
        self.head.bytes += tail;
        self.head.sha256 = self.digest.clone().finalize().into();
        Ok(())
    }
}
