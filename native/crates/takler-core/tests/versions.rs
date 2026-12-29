use serde_json::json;
use takler_core::{Control, Engine, Fields, HaltCause, Report, Status, Update};

fn tree() -> Engine {
    Engine::new(serde_json::from_value(json!({"kind":"takler.definition","schema_version":1,"root":{
        "type_id":"takler.flow","name":"f","limits":[{"name":"l","limit":1}],"children":[
        {"name":"t","type_id":"takler.task","meters":[{"name":"m","min_value":0,"max_value":2}],
        "in_limits":[{"limit_name":"l"}]},{"name":"s","type_id":"takler.task","trigger":"./t == complete"}]
    }})).unwrap()).unwrap()
}

#[test]
fn visible_commands_are_versioned_once_even_after_partial_failure() {
    let mut e = tree();
    let old = e.pin_runtime().unwrap();
    assert_eq!(old.revision, 1);
    assert!(e.control("/bad", Control::Suspend).is_err());
    e.control("/f/t", Control::Resume).unwrap();
    assert!(e.commit().is_none());
    e.begin().unwrap();
    assert!(e.pin_runtime().is_err());
    assert_eq!(e.commit().unwrap().revision, 2);
    assert_eq!(old.node("/f/t").unwrap().runtime.status, Status::Unknown);
    let results = e.batch(&["/f/t", "/missing", "/f/t"], Control::Suspend);
    assert!(results[0].is_ok() && results[1].is_err() && results[2].is_ok());
    let batch = e.commit().unwrap();
    assert_eq!(batch.revision, 3);
    assert_eq!(batch.changes.len(), 1);
    assert_eq!(batch.changes[0].fields, Fields::SUMMARY);
    e.control("/f/t", Control::Resume).unwrap();
    e.commit();
    assert_eq!(e.scan().unwrap(), ["/f/t"]);
    let batch = e.commit().unwrap();
    assert_eq!(batch.revision, 5);
    assert_eq!(batch.changes.len(), 2);
    assert_eq!(batch.changes[0].path, "/f/t");
    assert!(batch.changes[0].fields.contains(Fields::ATTEMPT));
    assert_eq!(batch.changes[1].path, "/f");
    assert_eq!(batch.changes[1].fields, Fields::RUNTIME | Fields::SUMMARY);
    assert_eq!(
        e.pin_runtime()
            .unwrap()
            .node("/f")
            .unwrap()
            .runtime
            .current_tokens("l"),
        Some(1)
    );
}

#[test]
fn sparse_reports_copy_only_changed_nodes_and_rejected_or_duplicate_reports_do_nothing() {
    let mut e = tree();
    e.begin().unwrap();
    e.scan().unwrap();
    let init = || Report::Init {
        task_id: "job".into(),
    };
    e.report("/f/t", 1, init()).unwrap();
    e.commit();
    let old = e.pin_runtime().unwrap();
    e.report("/f/t", 1, init()).unwrap();
    assert!(e.report("/f/t", 2, Report::Complete).is_err());
    assert!(e.update("/f/t", 1, "/f/t", Update::Meter("m", 3)).is_err());
    e.update("/f/t", 1, "/f/t", Update::Meter("m", 0)).unwrap();
    assert!(e.commit().is_none());
    e.update("/f/t", 1, "/f/t", Update::Meter("m", 2)).unwrap();
    let batch = e.commit().unwrap();
    assert_eq!(batch.changes.len(), 1);
    assert_eq!(batch.changes[0].fields, Fields::RUNTIME);
    let new = e.pin_runtime().unwrap();
    assert!(std::ptr::eq(
        old.node("/f/s").unwrap(),
        new.node("/f/s").unwrap()
    ));
    assert_eq!(old.node("/f/t").unwrap().runtime.meters, [0]);
    assert_eq!(new.node("/f/t").unwrap().runtime.meters, [2]);
    e.report("/f/t", 1, Report::Complete).unwrap();
    e.set_halt(HaltCause::Manual, true);
    e.commit();
    assert_eq!(
        e.pin_runtime().unwrap().service.reason(),
        Some("manual pause")
    );
    assert_eq!(new.node("/f").unwrap().runtime.current_tokens("l"), Some(1));
    e.set_halt(HaltCause::Manual, true);
    assert!(e.commit().is_none());
}

#[test]
fn structural_edits_invalidate_pins_without_losing_prior_revisions() {
    let mut e = tree();
    e.begin().unwrap();
    e.commit();
    let old = e.pin_runtime().unwrap();
    assert!(e.delete_child(e.key("/f/t").unwrap()).is_err());
    assert!(e.commit().is_none());
    e.delete_child(e.key("/f/s").unwrap()).unwrap();
    let b = e.commit().unwrap();
    assert!(b.changes[0].fields.contains(Fields::STRUCTURE));
    let current = e.pin_runtime().unwrap();
    assert_eq!(current.revision, old.revision + 1);
    assert!(old.node("/f/s").is_some());
    assert!(current.node("/f/s").is_none());
    assert_eq!(current.nodes().count(), 2);
}

#[test]
fn wide_batches_replace_incomplete_hints_with_one_full_invalidation() {
    let mut e = tree();
    let tasks = (0..2050)
        .map(|i| json!({"type_id":"takler.task","name":format!("t{i}")}))
        .collect::<Vec<_>>();
    e.load(
        serde_json::from_value(json!({"type_id":"takler.flow","name":"wide","children":tasks}))
            .unwrap(),
    )
    .unwrap();
    e.commit();
    let old = e.pin_runtime().unwrap();
    e.begin().unwrap();
    let b = e.commit().unwrap();
    assert_eq!(b.changes.len(), 1);
    assert_eq!(b.changes[0].path, "/");
    assert_eq!(b.changes[0].fields, Fields::STRUCTURE);
    assert_eq!(
        old.node("/wide/t2049").unwrap().runtime.status,
        Status::Unknown
    );
    assert_eq!(
        e.pin_runtime()
            .unwrap()
            .node("/wide/t2049")
            .unwrap()
            .runtime
            .status,
        Status::Queued
    );
}

#[test]
fn fixed_layout_owns_definitions_and_both_kinds_of_resource_paths() {
    let mut e = tree();
    e.set_bunch_limits(vec![("pool".into(), 3)]).unwrap();
    e.edit_usage(None, "pool", "acquire", "/outside", 2)
        .unwrap();
    e.begin().unwrap();
    e.scan().unwrap();
    e.commit();
    let before = e.pin_runtime().unwrap();
    assert_eq!(before.pool(None, "pool").unwrap(), (3, 2, vec!["/outside"]));
    assert_eq!(before.pool(Some("/f"), "l").unwrap(), (1, 1, vec!["/f/t"]));
    e.report("/f/t", 1, Report::Complete).unwrap();
    e.edit_usage(None, "pool", "reset", "", 0).unwrap();
    e.set_capacity("/f", "l", 2).unwrap();
    e.commit();
    let after = e.pin_runtime().unwrap();
    assert_eq!(after.pool(None, "pool").unwrap(), (3, 0, vec![]));
    assert_eq!(after.pool(Some("/f"), "l").unwrap(), (2, 0, vec![]));
    assert_eq!(before.node("/f").unwrap().spec.limits[0].limit, 1);
    assert_eq!(after.node("/f").unwrap().spec.limits[0].limit, 2);
    assert_eq!(before.pool(None, "pool").unwrap().2, ["/outside"]);
    assert_eq!(before.pool(Some("/f"), "l").unwrap().2, ["/f/t"]);
}

#[test]
fn local_parameters_never_enable_reserved_wire_fields() {
    let secret = json!({"name":"TaKLER_SeCrEt","value":null});
    let flow = json!({"type_id":"takler.flow","name":"local","user_parameters":[secret]});
    let definition: takler_core::Definition = serde_json::from_value(json!({
        "kind":"takler.definition","schema_version":1,"root": flow
    }))
    .unwrap();
    assert!(Engine::from_builder(definition.clone()).is_ok());
    assert!(Engine::new(definition).is_err());
    let mut e = tree();
    assert!(e.load(serde_json::from_value(flow).unwrap()).is_err());
    assert!(e.node("/local").is_err());
}

fn new_flow(name: &str, count: usize) -> takler_core::Spec {
    let children = (0..count)
        .map(|i| json!({"type_id":"takler.task","name":format!("t{i}")}))
        .collect::<Vec<_>>();
    serde_json::from_value(json!({"type_id":"takler.flow","name":name,"children":children}))
        .unwrap()
}

#[test]
fn subtree_offsets_obey_component_boundaries_and_the_pinned_layout() {
    let mut e = tree();
    e.load(new_flow("f0", 264)).unwrap();
    e.load(new_flow("f00", 2)).unwrap();
    e.commit().unwrap();
    let old = e.pin_runtime().unwrap();
    for (scope, count) in [("/f", 3), ("/f/t", 1), ("/f0", 265), ("/f00", 3)] {
        assert_eq!(old.subtree_at(scope, 0).unwrap().path.as_ref(), scope);
        assert!(old.subtree_at(scope, count - 1).is_some());
        for offset in [count, count + 1, usize::MAX] {
            assert!(old.subtree_at(scope, offset).is_none());
        }
    }
    assert!(old.subtree_at("/absent", 0).is_none());
    e.attach(new_flow("f0", 1)).unwrap();
    e.commit().unwrap();
    let new = e.pin_runtime().unwrap();
    assert!(new.subtree_at("/f0", 264).is_none());
    assert_eq!(
        old.subtree_at("/f0", 264).unwrap().path.as_ref(),
        "/f0/t263"
    );
    assert_eq!(new.subtree_at("/f00", 1).unwrap().path.as_ref(), "/f00/t0");
}

#[test]
fn generated_suffix_shares_frozen_prefix_and_preserves_preorder() {
    let mut e = tree();
    // Finish a partial shard, cross two more and start a fresh shard.
    let mut old = e.pin_runtime().unwrap();
    for (name, count) in [("a", 252), ("b", 514), ("c", 0)] {
        let size = old.nodes().count();
        assert!(e.load_generated(new_flow(name, count), name).unwrap());
        assert!(e.pin_runtime().is_err());
        let revision = e.commit().unwrap().revision;
        let new = e.pin_runtime().unwrap();
        assert_eq!(new.revision, revision);
        assert_eq!(new.nodes().count(), size + count + 1);
        assert!(old.node_at(size).is_none());
        assert!(old.node(&format!("/{name}")).is_none());
        for (i, live) in e.nodes().enumerate() {
            let row = new.node_at(i).unwrap();
            assert_eq!(&*row.path, live.path());
            assert!(std::ptr::eq(row, new.node(live.path()).unwrap()));
            if i < size {
                assert!(std::ptr::eq(row, old.node_at(i).unwrap()));
            } else if i > size {
                assert_eq!(row.runtime.task_generation.as_deref(), Some(name));
            }
        }
        old = new;
    }
    e.control("/b/t253", Control::Suspend).unwrap();
    e.commit().unwrap();
    assert!(!old.node("/b/t253").unwrap().runtime.suspended);
    assert!(
        e.pin_runtime()
            .unwrap()
            .node("/b/t253")
            .unwrap()
            .runtime
            .suspended
    );
}

#[test]
fn edits_before_or_after_append_do_not_reuse_stale_rows() {
    for before in [true, false] {
        let mut e = tree();
        let old = e.pin_runtime().unwrap();
        if before {
            e.control("/f/t", Control::Suspend).unwrap();
        }
        assert!(e.load_generated(new_flow("next", 1), "gen").unwrap());
        if !before {
            e.control("/f/t", Control::Suspend).unwrap();
        }
        e.commit().unwrap();
        let appended = e.pin_runtime().unwrap();
        assert!(!old.node("/f/t").unwrap().runtime.suspended);
        assert!(appended.node("/f/t").unwrap().runtime.suspended);
        assert_eq!(
            appended
                .node("/next/t0")
                .unwrap()
                .runtime
                .task_generation
                .as_deref(),
            Some("gen")
        );
        // A second edit with the same path can collapse into the first mark.
        assert!(e.load_generated(new_flow("other", 3), "extra").unwrap());
        e.delete_flow("/other").unwrap();
        e.commit().unwrap();
        assert!(e.pin_runtime().unwrap().node("/other").is_none());
    }
}
