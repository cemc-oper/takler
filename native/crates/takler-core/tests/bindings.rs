use serde_json::Value;
use takler_core::{Binding, Definition, Engine, Error, Source};

fn sample() -> (Value, Definition) {
    let data: Value =
        serde_json::from_str(include_str!("../../../tests/fixtures/triggers.json")).unwrap();
    let def = serde_json::from_value(data["definition"].clone()).unwrap();
    (data, def)
}

const OWNER: &str = "/f/g/x";

#[test]
fn definition_load_binds_both_trigger_types_before_admission() {
    let (data, def) = sample();
    for row in data["cases"].as_array().unwrap() {
        let mut candidate = def.clone();
        let x = &mut candidate.root.flows[0].children[1].children[2];
        let complete = row["complete"].as_bool().unwrap();
        let target = if complete {
            &mut x.complete_trigger
        } else {
            &mut x.trigger
        };
        *target = Some(row["text"].as_str().unwrap().into());
        let result = Engine::new(candidate);
        if row.get("syntax").is_some() {
            assert!(
                matches!(
                    result,
                    Err(Error::Definition {
                        reason: "expression_syntax" | "empty_trigger",
                        ..
                    })
                ),
                "{row}"
            );
        } else if let Some(reason) = row.get("binding") {
            assert!(
                matches!(result,Err(Error::Definition{path,reason:r}) if path==OWNER && reason==r),
                "{row}"
            );
        } else {
            let e = result.unwrap_or_else(|err| panic!("{err} in {row}"));
            assert!(!e.bindings(OWNER, complete).unwrap().is_empty(), "{row}");
            assert!(e.bindings(OWNER, !complete).unwrap().is_empty());
        }
    }
}

#[test]
fn local_variables_obey_precedence_and_scope() {
    let (_, mut def) = sample();
    let a = &mut def.root.flows[0].children[1].children[0];
    a.user_parameters.push(takler_core::Parameter {
        name: "step".into(),
        value: takler_core::Value::Integer(44),
    });
    let e = Engine::new(def).unwrap();
    let owner = e.key(OWNER).unwrap();
    let bind = |s| e.validate_trigger(owner, s, true).unwrap()[0];
    let a = e.key("/f/g/a").unwrap();
    for (text, source) in [
        ("./a:both == set", Source::Event(1)),
        ("./a:step == 3", Source::Meter(1)),
        ("../g/a:x == 3", Source::Parameter(0)),
        ("/f/g/a:TASK == 0", Source::Generated("TASK")),
    ] {
        assert_eq!(bind(text), Binding { target: a, source });
    }
    assert_eq!(bind("/f/g:YMD == 20280228").source, Source::Repeat);
    assert_eq!(bind("../y == complete").target, e.key("/f/y").unwrap());
    assert!(
        e.validate_trigger(owner, "./a:inherited == 7", true)
            .is_err()
    );
    let cross = "/other/final == complete";
    assert!(e.validate_trigger(owner, cross, true).is_err());
    assert_eq!(
        e.validate_trigger(owner, cross, false).unwrap()[0].target,
        e.key("/other/final").unwrap()
    );
}

#[test]
fn deferred_errors_wait_for_first_use_and_bad_immediate_edits_are_atomic() {
    for complete in [false, true] {
        let mut e = Engine::new(sample().1).unwrap();
        let x = e.key(OWNER).unwrap();
        e.set_local_trigger(x, Some("./a == complete".into()), complete, true)
            .unwrap();
        let before = e.bindings(OWNER, complete).unwrap();
        for invalid in ["bad", "./missing == complete", "./a:no == 1"] {
            assert!(
                e.set_local_trigger(x, Some(invalid.into()), complete, true)
                    .is_err()
            );
            assert_eq!(e.bindings(OWNER, complete).unwrap(), before);
        }
        e.set_local_trigger(x, Some("./missing == complete".into()), complete, false)
            .unwrap();
        assert!(e.try_scan().unwrap().is_empty());
        e.begin().unwrap();
        assert!(
            matches!(e.try_scan(),Err(Error::Definition{path,reason:"unresolved_reference"}) if path==OWNER)
        );
        e.set_local_trigger(x, None, complete, false).unwrap();
        assert!(e.try_scan().unwrap().iter().any(|p| p == OWNER));
    }
}
