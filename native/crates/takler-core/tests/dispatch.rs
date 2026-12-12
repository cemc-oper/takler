mod common;
use takler_core::{Control, Engine, Outcome, Report, Slice, Status, Ticket};

fn action(engine: &mut Engine) -> Ticket {
    loop {
        match engine.next_action(1).unwrap() {
            Slice::Submit(t) => return t,
            Slice::Yield => {}
            Slice::Done => panic!("missing action"),
        }
    }
}

#[test]
fn hooks_block_launch_without_leaking_an_attempt() {
    let mut e = common::engine("serial");
    e.begin().unwrap();
    e.start_round(Some("/chain")).unwrap();
    assert!(matches!(e.next_action(1).unwrap(), Slice::Yield));
    let t = action(&mut e);
    assert!(e.next_action(1).is_err());
    e.halt(true);
    assert!(e.authorize(&t).is_err());
    assert_eq!(e.node(&t.path).unwrap().execution().try_no, 0);
    assert!(matches!(e.next_action(16).unwrap(), Slice::Done));
    e.halt(false);
    e.start_round(None).unwrap();
    let first = action(&mut e);
    e.authorize(&first).unwrap();
    e.settle(&first, Outcome::Inline("inline".into())).unwrap();
    let left = action(&mut e);
    assert_eq!(left.path, "/chain/left");
    e.set_capacity("/chain", "work", 0).unwrap();
    assert!(e.authorize(&left).is_err());
    assert_eq!(e.node(&left.path).unwrap().execution().attempt, None);
    assert_eq!(e.usage("/chain", "work").unwrap().0, 0);
    assert!(matches!(e.next_action(16).unwrap(), Slice::Done));
}

#[test]
fn unknown_submission_is_quarantined_until_verified() {
    let mut e = common::engine("serial");
    e.begin().unwrap();
    e.scan().unwrap();
    e.report("/chain/prepare", 1, Report::Complete).unwrap();
    e.start_round(None).unwrap();
    let ticket = action(&mut e);
    e.authorize(&ticket).unwrap();
    e.settle(&ticket, Outcome::Unknown("timeout".into()))
        .unwrap();
    assert!(e.settle(&ticket, Outcome::Submitted).is_err());
    assert!(!e.can_start(&ticket));
    assert!(e.requeue("/chain").is_err());
    assert!(
        e.control(&ticket.path, Control::Run { force: true })
            .is_err()
    );
    assert!(
        e.control(
            "/chain",
            Control::Force {
                status: Status::Aborted,
                recursive: true
            }
        )
        .is_err()
    );
    assert_eq!(e.usage("/chain", "work").unwrap().0, 1);
    assert!(matches!(e.next_action(10).unwrap(), Slice::Done));
    e.control(
        &ticket.path,
        Control::Force {
            status: Status::Aborted,
            recursive: false,
        },
    )
    .unwrap();
    assert_eq!(e.usage("/chain", "work").unwrap().0, 0);
    assert_eq!(e.scan().unwrap(), ["/chain/right"]);
}

#[test]
fn authorized_outer_action_reserves_capacity_during_reentry() {
    let mut e = common::engine("serial");
    e.begin().unwrap();
    let left = e.key("/chain/left").unwrap();
    let right = e.key("/chain/right").unwrap();
    let outer = e.prepare_host_action(left).unwrap();
    e.authorize(&outer).unwrap();
    assert!(e.prepare_host_action(right).is_err());
    assert!(e.prepare_host_action(left).is_err());
    assert!(e.set_capacity("/chain", "work", 0).is_err());
    assert_eq!(e.host_ticket(left), Some(&outer));
    let free = e.key("/chain/prepare").unwrap();
    let inner = e.prepare_host_action(free).unwrap();
    assert!(e.release_host_action(&outer, true).is_err());
    assert!(e.reset_node(left, true).is_err());
    e.release_host_action(&inner, true).unwrap();
    e.settle(&outer, Outcome::Submitted).unwrap();
    assert_eq!(e.usage("/chain", "work").unwrap().0, 1);
    assert!(e.host_ticket(left).is_none());
    e.audit_resources().unwrap();
}
