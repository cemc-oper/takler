use super::*;
use crate::{CommandExit, Progress};
use serde_json::{Value, json};

fn request(s: &mut Service, v: Value) -> Value {
    s.command(serde_json::from_value(v).unwrap(), true, Moment::default())
        .unwrap()
}

fn fixture(lane: Channel, count: usize) -> Service {
    let mut s = Service::new(1, 1).unwrap();
    let key = json!({"type_id":"app.fixture","version":1});
    s.register(serde_json::from_value(key.clone()).unwrap(), lane, false)
        .unwrap();
    let (kind, action) = match lane {
        Channel::Python => (
            "takler.task",
            json!({"kind":"python","implementation":key,"inputs":{"x":1}}),
        ),
        Channel::Shell => ("takler.shell", json!({"kind":"shell","implementation":key})),
    };
    let children: Vec<_> = (0..count)
        .map(|n| {
            json!({
                "name":format!("job{n}"),"type_id":kind,"trigger":"/f:ready == set",
                "max_tries":2,"in_limits":[{"limit_name":"pool"}]
            })
        })
        .collect();
    let actions: Vec<_> = (0..count)
        .map(|n| json!([format!("/f/job{n}"), action]))
        .collect();
    let definition = request(
        &mut s,
        json!({"op":"load","document":{
        "flow":{"name":"f","type_id":"takler.flow","events":[{"name":"ready","initial_value":true}],
        "limits":[{"name":"pool","limit":1}],"children":children},"actions":actions}}),
    );
    request(&mut s, json!({"op":"begin","definition":definition}));
    s
}

fn restore(s: &mut Service) -> Service {
    let bytes = serde_json::to_vec(
        &s.checkpoint(Moment::default())
            .unwrap()
            .image(7, 129)
            .unwrap(),
    )
    .unwrap();
    let (mut restored, _) = serde_json::from_slice::<Image>(&bytes)
        .unwrap()
        .rebuild([1, 1], 7, 129)
        .unwrap();
    assert_eq!(
        request(s, json!({"op":"status"})),
        request(&mut restored, json!({"op":"status"}))
    );
    assert_eq!(
        s.snapshot(None).unwrap().page(0, 200).unwrap(),
        restored.snapshot(None).unwrap().page(0, 200).unwrap()
    );
    restored
}

#[test]
fn reservation_replay_preserves_yielded_turns_without_publishing_work() {
    let mut s = fixture(Channel::Python, 520);
    let first = s.advance(Moment::default()).unwrap().remove(0);
    assert!(s.pending());
    let mut restored = restore(&mut s);
    assert!(restored.attempts.take_staged().is_empty());
    assert!(restored.launch(first).is_err());
    while s.pending() {
        assert!(s.advance(Moment::default()).unwrap().is_empty());
        assert!(restored.advance(Moment::default()).unwrap().is_empty());
        assert_eq!(
            request(&mut s, json!({"op":"status"})),
            request(&mut restored, json!({"op":"status"}))
        );
    }
    restored.protect_recovery().unwrap();
    assert!(!restored.busy() && !restored.pending());
    assert_eq!(restored.attempts.free(Channel::Python), 1);
    assert_eq!(
        restored.engine.node("/f/job0").unwrap().execution().try_no,
        0
    );
}

#[test]
fn recover_each_slot_and_command_stage() {
    for lane in [Channel::Python, Channel::Shell] {
        for step in 0..4 {
            let mut s = fixture(lane, 2);
            let notice = s.advance(Moment::default()).unwrap().remove(0);
            let work = s.launch(notice).unwrap().unwrap();
            let id = notice.attempt;
            let password = &work.grant.password;
            if step == 1 || step == 3 {
                s.progress(id, password, Progress::Complete { result: json!(7) })
                    .unwrap();
            }
            if lane == Channel::Shell && step >= 2 {
                s.command_receipt(notice, CommandExit::Success.into())
                    .unwrap();
            }
            let mut after = restore(&mut s);
            after.protect_recovery().unwrap();
            let done = step == 1 || step == 3;
            assert_eq!(after.busy(), !done);
            assert_eq!(after.attempts.free(lane), 1);
            assert_eq!(
                after
                    .engine
                    .node("/f")
                    .unwrap()
                    .runtime()
                    .current_tokens("pool"),
                Some(u32::from(!done))
            );
            if !done {
                let mut detached = restore(&mut after);
                detached
                    .progress(id, password, Progress::Complete { result: json!(7) })
                    .unwrap();
                assert!(!detached.busy());
            } else {
                assert!(
                    after
                        .progress(id, password, Progress::Complete { result: json!(7) })
                        .is_err()
                );
                assert_eq!(after.receipts.summary()["duplicates"], 1);
            }
        }
    }
}

#[test]
fn deferred_abort_survives_without_retrying_a_lost_command() {
    let mut s = fixture(Channel::Shell, 1);
    let notice = s.advance(Moment::default()).unwrap().remove(0);
    let work = s.launch(notice).unwrap().unwrap();
    s.progress(
        notice.attempt,
        &work.grant.password,
        Progress::Abort {
            reason: "job failed".into(),
        },
    )
    .unwrap();
    let mut after = restore(&mut s);
    assert_eq!(
        after
            .engine
            .node("/f")
            .unwrap()
            .runtime()
            .current_tokens("pool"),
        Some(1)
    );
    after.protect_recovery().unwrap();
    assert!(!after.busy());
    assert_eq!(
        after.engine.node("/f/job0").unwrap().status(),
        takler_core::Status::Aborted
    );
    assert_eq!(
        after
            .engine
            .node("/f")
            .unwrap()
            .runtime()
            .current_tokens("pool"),
        Some(0)
    );
    assert_eq!(after.metrics.retries, 0);
}

#[test]
fn refuse_mixed_checkpoint_authority() {
    let mut s = fixture(Channel::Python, 1);
    s.advance(Moment::default()).unwrap();
    let value = serde_json::to_value(
        s.checkpoint(Moment::default())
            .unwrap()
            .image(4, 20)
            .unwrap(),
    )
    .unwrap();
    for (path, replacement) in [
        ("/generation", json!(3)),
        ("/through", json!(21)),
        ("/owner/slots", json!([1, 0])),
        ("/owner/attempts", json!([])),
        ("/owner/attempts/0/channel", json!("shell")),
        ("/owner/runs/~1f/handle/generation", json!("wrong")),
    ] {
        let mut bad = value.clone();
        *bad.pointer_mut(path).unwrap() = replacement;
        let image = serde_json::from_value::<Image>(bad).unwrap();
        assert!(image.rebuild([1, 1], 4, 20).is_err(), "{path}");
    }
}
