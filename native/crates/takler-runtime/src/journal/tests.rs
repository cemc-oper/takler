use super::*;
use std::os::unix::fs::{DirBuilderExt, PermissionsExt, symlink};
use std::sync::atomic::{AtomicU64, Ordering};

struct Private(PathBuf);

impl Private {
    fn new() -> Self {
        static COUNT: AtomicU64 = AtomicU64::new(0);
        let name = format!(
            "takler-history-{}-{}",
            std::process::id(),
            COUNT.fetch_add(1, Ordering::Relaxed)
        );
        let dir = std::env::temp_dir().join(name);
        fs::DirBuilder::new().mode(0o700).create(&dir).unwrap();
        Self(dir)
    }

    fn two(&self) {
        let mut log = Journal::create(&self.0).unwrap();
        log.append(b"first").unwrap();
        log.append(b"second").unwrap();
    }
}

impl Drop for Private {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

fn records(log: &mut Journal) -> Vec<String> {
    let mut items = vec![];
    log.read(|raw| {
        items.push(std::str::from_utf8(raw).unwrap().to_owned());
        Ok(())
    })
    .unwrap();
    items
}

#[test]
fn fresh_and_recovery_are_distinct_and_exclusive() {
    let dir = Private::new();
    assert!(Journal::open(&dir.0).is_err());
    let mut owner = Journal::create(&dir.0).unwrap();
    owner.append(b"first").unwrap();
    assert!(Journal::create(&dir.0).is_err());
    assert!(Journal::open(&dir.0).is_err());
    for name in [PRIMARY, BACKUP, "head"] {
        let info = dir.0.join(name).metadata().unwrap();
        assert_eq!(info.mode() & 0o077, 0);
    }
    drop(owner);
    assert!(Journal::create(&dir.0).is_err());
    let mut second = Journal::open(&dir.0).unwrap();
    assert_eq!(records(&mut second), ["first"]);
    second.append(b"second").unwrap();
    drop(second);
    assert_eq!(
        records(&mut Journal::open(&dir.0).unwrap()),
        ["first", "second"]
    );
}

#[test]
fn only_repair_from_an_exact_frontier_and_preserve_the_bad_copy() {
    for name in [PRIMARY, BACKUP] {
        let dir = Private::new();
        dir.two();
        let path = dir.0.join(name);
        let mut corrupt = fs::read(&path).unwrap();
        corrupt[4] ^= 1;
        fs::write(path, &corrupt).unwrap();
        let mut log = Journal::open(&dir.0).unwrap();
        assert_eq!(log.status()["repaired"], name);
        assert_eq!(records(&mut log), ["first", "second"]);
        assert_eq!(
            fs::read(dir.0.join(format!("{name}.damaged-2"))).unwrap(),
            corrupt
        );
        log.append(b"third").unwrap();
        drop(log);
        assert_eq!(
            records(&mut Journal::open(&dir.0).unwrap()),
            ["first", "second", "third"]
        );
    }
}

#[test]
fn do_not_roll_back_a_grant_to_an_older_backup_or_marker() {
    let dir = Private::new();
    dir.two();
    let old = fs::read(dir.0.join("head")).unwrap();
    let mut owner = Journal::open(&dir.0).unwrap();
    owner.append(b"permission").unwrap();
    drop(owner);
    fs::write(dir.0.join("head"), old).unwrap();
    assert!(Journal::open(&dir.0).is_err());
    let dir = Private::new();
    dir.two();
    for name in [PRIMARY, BACKUP] {
        file(&dir.0.join(name), false).unwrap().set_len(9).unwrap();
    }
    assert!(Journal::open(&dir.0).is_err());
}

#[test]
fn failed_commit_poisoning_survives_reopen() {
    let dir = Private::new();
    let mut owner = Journal::create(&dir.0).unwrap();
    owner.append(b"first").unwrap();
    let prior = fs::read(dir.0.join("head")).unwrap();
    file(&dir.0.join("next"), true).unwrap();
    assert!(owner.append(b"incomplete").is_err());
    assert!(owner.append(b"more").is_err());
    assert_eq!(fs::read(dir.0.join("head")).unwrap(), prior);
    drop(owner);
    assert!(Journal::open(&dir.0).is_err());
}

#[test]
fn no_shared_or_indirect_files() {
    let dir = Private::new();
    dir.two();
    let path = dir.0.join(PRIMARY);
    fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
    assert!(Journal::open(&dir.0).is_err());
    fs::remove_file(&path).unwrap();
    symlink(dir.0.join(BACKUP), &path).unwrap();
    assert!(Journal::open(&dir.0).is_err());
    fs::remove_file(&path).unwrap();
    fs::hard_link(dir.0.join(BACKUP), &path).unwrap();
    assert!(Journal::open(&dir.0).is_err());
    fs::remove_file(&path).unwrap();
    fs::set_permissions(&dir.0, fs::Permissions::from_mode(0o755)).unwrap();
    assert!(Journal::open(&dir.0).is_err());
}
