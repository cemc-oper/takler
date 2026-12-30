use super::*;
use std::os::unix::fs::{DirBuilderExt, PermissionsExt, symlink};
use std::sync::atomic::{AtomicU64, Ordering};

struct Private(PathBuf);

#[test]
fn legacy_header_is_not_a_recoverable_private_tree() {
    let dir = Private::new();
    let mut log = Journal::create(&dir.0, &"a".repeat(64)).unwrap();
    let legacy = serde_json::json!({"format":"takler.embedded.journal/1","slots":[1,1],"instance":"a".repeat(64)});
    log.append(&serde_json::to_vec(&legacy).unwrap()).unwrap();
    drop(log);
    let contents = || [PRIMARY, BACKUP, "head"].map(|name| fs::read(dir.0.join(name)).unwrap());
    let before = contents();
    let mut s = crate::Service::new(1, 1).unwrap();
    assert!(matches!(
        s.recover_history(&dir.0, None),
        Err(Error::State(
            "recovery requires the original checkpoint format"
        ))
    ));
    assert_eq!(contents(), before);
}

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
        let mut log = Journal::create(&self.0, &"a".repeat(64)).unwrap();
        log.append(b"first").unwrap();
        log.append(b"second").unwrap();
    }

    fn open(&self) -> Result<Journal, Error> {
        Journal::open(&self.0, None, |payload| payload == b"scan")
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

fn prepared(log: &Journal, service: &mut crate::Service) -> super::Prepared {
    log.plan([0, 0])
        .unwrap()
        .write(service.checkpoint(crate::Moment::default()).unwrap())
        .unwrap()
}

#[test]
fn publish_copies_only_the_suffix_including_a_committed_scan() {
    let dir = Private::new();
    let mut s = crate::Service::new(0, 0).unwrap();
    let mut log = s.create_history(&dir.0).unwrap();
    let now = crate::Moment::default();
    for id in 1..=3 {
        s.tick(now).unwrap();
        s.save(&mut log, now, crate::service::history::Change::Tick)
            .unwrap();
        let draft = prepared(&log, &mut s);
        // These records were accepted after the cut, on the old generation.
        s.save(&mut log, now, crate::service::history::Change::Stop)
            .unwrap();
        s.tick(now).unwrap();
        s.save(&mut log, now, crate::service::history::Change::Tick)
            .unwrap();
        let names = [PRIMARY, BACKUP].map(|v| dir.0.join(log.head.name(v)));
        log.publish(draft).unwrap();
        assert_eq!(log.checkpoint_id(), (id, id * 3 - 2));
        assert_eq!(log.head.records, 3);
        assert!(!log.head.scan.is_empty());
        assert!(names.iter().all(|p| !p.exists()));
        assert_eq!(dir.0.read_dir().unwrap().count(), 3);
    }
    let size = log.head.bytes;
    log.primary.set_len(size - 5).unwrap();
    drop(log);
    let mut recovered = crate::Service::new(0, 0).unwrap();
    let (log, _) = recovered.recover_history(&dir.0, None).unwrap();
    assert_eq!(log.checkpoint_id(), (3, 7));
    assert_eq!(log.completed, [5, 0]);
    assert_eq!(log.head.records, 4);
}

#[test]
fn never_drop_a_suffix_or_reclaim_a_locked_generation() {
    for fault in ["reader", "modified", "appended", "tail", "marker"] {
        let dir = Private::new();
        let mut s = crate::Service::new(0, 0).unwrap();
        let mut log = s.create_history(&dir.0).unwrap();
        let draft = prepared(&log, &mut s);
        let reader = file(&dir.0.join(PRIMARY), false).unwrap();
        log.append(b"confirmed").unwrap();
        let before = fs::read(dir.0.join("head")).unwrap();
        match fault {
            "reader" => reader.try_lock_shared().unwrap(),
            "modified" => {
                let path = dir
                    .0
                    .read_dir()
                    .unwrap()
                    .map(|e| e.unwrap().path())
                    .find(|p| p.extension().is_some_and(|v| v == "draft"))
                    .unwrap();
                let mut data = fs::read(&path).unwrap();
                data[7] ^= 1;
                fs::write(path, data).unwrap();
            }
            "appended" => reader.set_len(log.head.bytes + 1).unwrap(),
            "tail" => {
                let mut a = fs::read(dir.0.join(BACKUP)).unwrap();
                *a.last_mut().unwrap() ^= 1;
                fs::write(dir.0.join(BACKUP), a).unwrap();
            }
            "marker" => {
                file(&dir.0.join("next"), true).unwrap();
            }
            _ => unreachable!(),
        }
        let result = log.publish(draft);
        if fault == "reader" {
            assert_eq!(result, Err(Error::State("journal generation still in use")));
        }
        assert!(result.is_err(), "{fault}");
        assert!(log.append(b"forbidden").is_err());
        assert_eq!(fs::read(dir.0.join("head")).unwrap(), before);
        assert!(dir.0.join(PRIMARY).exists() && dir.0.join(BACKUP).exists());
    }
}

#[test]
fn reject_unexplained_newer_generation_and_unbound_image() {
    for name in ["primary.1", "backup.7"] {
        let dir = Private::new();
        dir.two();
        file(&dir.0.join(name), true).unwrap();
        let before = fs::read(dir.0.join("head")).unwrap();
        assert!(dir.open().is_err());
        assert_eq!(fs::read(dir.0.join("head")).unwrap(), before);
    }
    let dir = Private::new();
    let mut old = crate::Service::new(1, 1).unwrap();
    let log = old.create_history(&dir.0).unwrap();
    let mut head = log.head;
    drop(log.lock);
    head.generation = 1;
    for side in [PRIMARY, BACKUP] {
        fs::rename(dir.0.join(side), dir.0.join(head.name(side))).unwrap();
    }
    let marker = serde_json::to_vec(&head).unwrap();
    fs::write(dir.0.join("head"), &marker).unwrap();
    let mut replacement = crate::Service::new(1, 1).unwrap();
    assert!(replacement.recover_history(&dir.0, None).is_err());
    assert_eq!(fs::read(dir.0.join("head")).unwrap(), marker);
}

#[test]
fn fresh_and_recovery_are_distinct_and_exclusive() {
    let dir = Private::new();
    assert!(dir.open().is_err());
    let mut owner = Journal::create(&dir.0, &"a".repeat(64)).unwrap();
    owner.append(b"first").unwrap();
    assert!(Journal::create(&dir.0, &"a".repeat(64)).is_err());
    assert!(dir.open().is_err());
    for name in [PRIMARY, BACKUP, "head"] {
        let info = dir.0.join(name).metadata().unwrap();
        assert_eq!(info.mode() & 0o077, 0);
    }
    drop(owner);
    assert!(Journal::create(&dir.0, &"a".repeat(64)).is_err());
    let mut second = dir.open().unwrap();
    assert_eq!(records(&mut second), ["first"]);
    second.append(b"second").unwrap();
    drop(second);
    assert_eq!(records(&mut dir.open().unwrap()), ["first", "second"]);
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
        let mut log = dir.open().unwrap();
        assert_eq!(log.status()["repaired"], name);
        assert_eq!(records(&mut log), ["first", "second"]);
        assert_eq!(
            fs::read(dir.0.join(format!("{name}.damaged-2"))).unwrap(),
            corrupt
        );
        log.append(b"third").unwrap();
        drop(log);
        assert_eq!(
            records(&mut dir.open().unwrap()),
            ["first", "second", "third"]
        );
    }
}

#[test]
fn a_committed_scan_can_finish_missing_bytes_at_any_copy_boundary() {
    for (primary, backup) in [(0, 0), (1, 0), (4, 2), (6, 5), (8, 0), (8, 7), (8, 8)] {
        let dir = Private::new();
        dir.two();
        let mut owner = dir.open().unwrap();
        let start = owner.head.bytes;
        owner.append_scan(b"scan").unwrap();
        drop(owner);
        for (name, count) in [(PRIMARY, primary), (BACKUP, backup)] {
            file(&dir.0.join(name), false)
                .unwrap()
                .set_len(start + count)
                .unwrap();
        }
        let mut owner = dir.open().unwrap();
        assert_eq!(owner.completed, [8 - primary, 8 - backup]);
        assert_eq!(records(&mut owner), ["first", "second", "scan"]);
        owner.append(b"next decision").unwrap();
        drop(owner);
        assert_eq!(
            records(&mut dir.open().unwrap()),
            ["first", "second", "scan", "next decision"]
        );
    }
}

#[test]
fn one_short_verified_copy_can_restore_a_damaged_peer() {
    for (bad, good) in [(PRIMARY, BACKUP), (BACKUP, PRIMARY)] {
        let dir = Private::new();
        dir.two();
        let mut owner = dir.open().unwrap();
        let prior = owner.head.bytes as usize;
        owner.append_scan(b"scan").unwrap();
        drop(owner);
        let path = dir.0.join(bad);
        let mut corrupt = fs::read(&path).unwrap();
        corrupt[prior + 4] ^= 1;
        fs::write(&path, &corrupt).unwrap();
        fs::write(dir.0.join(good), &corrupt[..prior + 1]).unwrap();
        let mut log = dir.open().unwrap();
        assert_eq!(log.status()["repaired"], bad);
        assert_eq!(log.status()["completed_bytes"][good], 7);
        assert_eq!(
            fs::read(dir.0.join(format!("{bad}.damaged-3"))).unwrap(),
            corrupt
        );
        assert_eq!(records(&mut log), ["first", "second", "scan"]);
    }
}

#[test]
fn recover_an_inline_flow_turn_from_the_committed_scan() {
    use crate::{Moment, Service, service::history::Change};
    use serde_json::{Value, json};

    let dir = Private::new();
    let mut service = Service::new(0, 0).unwrap();
    let mut log = service.create_history(&dir.0).unwrap();
    let now = Moment::default();
    service.tick(now).unwrap();
    service.save(&mut log, now, Change::Tick).unwrap();
    assert!(!log.head.scan.is_empty());
    let mut command = |raw: Value| {
        let op = serde_json::from_value(raw.clone()).unwrap();
        let value = service.command(op, false, now).unwrap();
        service
            .save(&mut log, now, Change::Command(raw.to_string(), false))
            .unwrap();
        assert!(log.head.scan.is_empty());
        value
    };
    let documents = ["a", "b"].map(|name| {
        json!({
            "flow":{"type_id":"takler.flow","name":name,"children":[{"type_id":"takler.task","name":"step"}]},
            "actions":[[format!("/{name}/step"),{"kind":"inline"}]]
        })
    });
    let defs = command(json!({"op":"load_many","documents":documents}));
    let runs = command(json!({"op":"begin_many","definitions":defs}));
    let mut turns = 0;
    while service.pending() {
        turns += 1;
        assert!(turns < 10);
        assert!(service.advance(now).unwrap().is_empty());
        service
            .save(&mut log, now, Change::Advance(vec![]))
            .unwrap();
    }
    let size = log.head.scan.len() as u64;
    assert!(size > 4);
    let prior = log.head.bytes - size;
    log.primary.set_len(prior + 2).unwrap();
    log.backup.set_len(prior).unwrap();
    drop(log);

    let mut recovered = Service::new(0, 0).unwrap();
    let (log, _) = recovered.recover_history(&dir.0, None).unwrap();
    assert_eq!(log.completed, [size - 2, size]);
    assert!(log.head.scan.is_empty());
    for run in runs.as_array().unwrap() {
        let op = serde_json::from_value(json!({"op":"result","run":run})).unwrap();
        assert_eq!(
            recovered.command(op, false, now).unwrap()["state"],
            "complete"
        );
    }
}

#[test]
fn a_scan_never_authorizes_rewind_or_repair_from_an_unverified_prefix() {
    let dir = Private::new();
    dir.two();
    let mut owner = dir.open().unwrap();
    let start = owner.head.bytes as usize;
    owner.append_scan(b"scan").unwrap();
    drop(owner);
    let content = fs::read(dir.0.join(PRIMARY)).unwrap();
    let mut corrupt = content[..start + 3].to_vec();
    corrupt[4] ^= 1;
    for (a, b) in [
        (&content[..start], [content.as_slice(), b"extra"].concat()),
        (&content[..start - 1], corrupt),
    ] {
        for (first, second) in [(PRIMARY, BACKUP), (BACKUP, PRIMARY)] {
            fs::write(dir.0.join(first), a).unwrap();
            fs::write(dir.0.join(second), &b).unwrap();
            assert!(dir.open().is_err());
            assert_eq!(fs::read(dir.0.join(first)).unwrap(), a);
            assert_eq!(fs::read(dir.0.join(second)).unwrap(), b);
        }
    }
    // A short record with the correct length but wrong bytes is insufficient.
    for name in [PRIMARY, BACKUP] {
        fs::write(dir.0.join(name), &content[..start]).unwrap();
    }
    assert!(Journal::open(&dir.0, None, |_| false).is_err());
    let mut head: Head = serde_json::from_slice(&fs::read(dir.0.join("head")).unwrap()).unwrap();
    head.scan[5] ^= 1;
    fs::write(dir.0.join("head"), serde_json::to_vec(&head).unwrap()).unwrap();
    assert!(Journal::open(&dir.0, None, |_| true).is_err());
    for name in [PRIMARY, BACKUP] {
        assert_eq!(fs::read(dir.0.join(name)).unwrap(), &content[..start]);
    }
}

#[test]
fn an_unpublished_draft_cannot_move_the_frontier() {
    let dir = Private::new();
    dir.two();
    let draft = dir.0.join("scan-3.draft");
    fs::write(&draft, b"partial").unwrap();
    let mut owner = dir.open().unwrap();
    assert_eq!(records(&mut owner), ["first", "second"]);
    owner.append(b"recover").unwrap();
    owner.append_scan(b"scan").unwrap();
    drop(owner);
    assert_eq!(fs::read(draft).unwrap(), b"partial");
    assert_eq!(
        records(&mut dir.open().unwrap()),
        ["first", "second", "recover", "scan"]
    );
}

#[test]
fn an_oversized_scan_or_outstanding_decision_cannot_change_any_copy() {
    for outstanding in [false, true] {
        let dir = Private::new();
        dir.two();
        let mut owner = dir.open().unwrap();
        let copies = || [PRIMARY, BACKUP, "head"].map(|p| fs::read(dir.0.join(p)).unwrap());
        let original = copies();
        if outstanding {
            file(&dir.0.join("next"), true).unwrap();
            assert!(owner.append_scan(b"scan").is_err());
        } else {
            assert!(owner.append_scan(&[b'X'; HEAD_LIMIT]).is_err());
        }
        assert!(owner.append(b"more").is_err());
        drop(owner);
        assert_eq!(copies(), original);
        assert_eq!(dir.open().is_err(), outstanding);
    }
}

#[test]
fn do_not_roll_back_a_grant_to_an_older_backup_or_marker() {
    let dir = Private::new();
    dir.two();
    let old = fs::read(dir.0.join("head")).unwrap();
    let mut owner = dir.open().unwrap();
    owner.append(b"permission").unwrap();
    drop(owner);
    fs::write(dir.0.join("head"), old).unwrap();
    assert!(dir.open().is_err());
    let dir = Private::new();
    dir.two();
    for name in [PRIMARY, BACKUP] {
        file(&dir.0.join(name), false).unwrap().set_len(9).unwrap();
    }
    assert!(dir.open().is_err());
}

#[test]
fn a_live_owner_cannot_acknowledge_writes_to_displaced_files() {
    for fault in ["both", "marker", "directory", "permissions"] {
        let dir = Private::new();
        dir.two();
        let mut owner = dir.open().unwrap();
        let displaced = dir.0.with_extension("displaced");
        match fault {
            "both" => {
                for name in [PRIMARY, BACKUP] {
                    let path = dir.0.join(name);
                    let original = path.with_extension("old");
                    fs::rename(&path, &original).unwrap();
                    fs::copy(original, path).unwrap();
                }
            }
            "marker" => fs::write(dir.0.join("head"), b"truncated").unwrap(),
            "directory" => {
                fs::rename(&dir.0, &displaced).unwrap();
                fs::DirBuilder::new().mode(0o700).create(&dir.0).unwrap();
                for name in [PRIMARY, BACKUP, "head"] {
                    fs::copy(displaced.join(name), dir.0.join(name)).unwrap();
                }
            }
            "permissions" => {
                fs::set_permissions(dir.0.join(BACKUP), fs::Permissions::from_mode(0o644)).unwrap()
            }
            _ => unreachable!(),
        }
        let contents = || [PRIMARY, BACKUP, "head"].map(|name| fs::read(dir.0.join(name)).unwrap());
        let before = contents();
        let outcome = owner.append(b"permission");
        if fault == "directory" {
            fs::remove_dir_all(&displaced).unwrap()
        }
        assert!(outcome.is_err(), "{fault}");
        assert_eq!(contents(), before);
        assert!(owner.append_scan(b"scan").is_err());
    }
}

#[test]
fn failed_commit_poisoning_survives_reopen() {
    let dir = Private::new();
    let mut owner = Journal::create(&dir.0, &"a".repeat(64)).unwrap();
    owner.append(b"first").unwrap();
    let prior = fs::read(dir.0.join("head")).unwrap();
    file(&dir.0.join("next"), true).unwrap();
    assert!(owner.append(b"incomplete").is_err());
    assert!(owner.append(b"more").is_err());
    assert_eq!(fs::read(dir.0.join("head")).unwrap(), prior);
    drop(owner);
    assert!(dir.open().is_err());
}

#[test]
fn no_shared_or_indirect_files() {
    let dir = Private::new();
    dir.two();
    let path = dir.0.join(PRIMARY);
    fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
    assert!(dir.open().is_err());
    fs::remove_file(&path).unwrap();
    symlink(dir.0.join(BACKUP), &path).unwrap();
    assert!(dir.open().is_err());
    fs::remove_file(&path).unwrap();
    fs::hard_link(dir.0.join(BACKUP), &path).unwrap();
    assert!(dir.open().is_err());
    fs::remove_file(&path).unwrap();
    fs::set_permissions(&dir.0, fs::Permissions::from_mode(0o755)).unwrap();
    assert!(dir.open().is_err());
}
