use serde_json::Value;
use takler_core::{Definition, Engine, Error, EvaluationError, Parameter};
const OWNER: &str = "/f/g/x";

fn sample() -> (Value, Definition) {
    let data: Value =
        serde_json::from_str(include_str!("../../../tests/fixtures/triggers.json")).unwrap();
    let doc = serde_json::from_value(data["definition"].clone()).unwrap();
    (data, doc)
}

#[test]
fn every_bound_python_trigger_returns_its_result_or_error() {
    let (data, def) = sample();
    let mut checked = 0;
    for row in data["cases"].as_array().unwrap() {
        if row.get("syntax").is_some() || row.get("binding").is_some() {
            continue;
        }
        let mut candidate = def.clone();
        let x = &mut candidate.root.flows[0].children[1].children[2];
        let complete = row["complete"].as_bool().unwrap();
        let target = if complete {
            &mut x.complete_trigger
        } else {
            &mut x.trigger
        };
        *target = Some(row["text"].as_str().unwrap().into());
        let mut e = Engine::new(candidate).unwrap();
        e.begin().unwrap();
        for _ in 0..2 {
            match e.evaluate_trigger(OWNER, complete) {
                Ok(value) => assert_eq!(row["value"], value, "{row}"),
                Err(Error::Evaluation { path, error }) => {
                    assert_eq!(path, OWNER);
                    assert_eq!(row["error"], format!("{error:?}"), "{row}");
                }
                other => panic!("{other:?} in {row}"),
            }
        }
        checked += 1;
    }
    assert_eq!(checked, 50);
}

#[test]
fn mixed_numeric_precision_and_unbounded_literals() {
    use takler_core::Value::{Float, Unsigned};
    let (_, mut def) = sample();
    let a = &mut def.root.flows[0].children[1].children[0];
    for (name, value) in [
        ("int", Unsigned(9007199254740993)),
        ("max", Unsigned(u64::MAX)),
        ("dbl", Float(9007199254740992.)),
        ("negative", Float(-0.1)),
        ("huge", Float(2.0_f64.powi(128))),
    ] {
        a.user_parameters.push(Parameter {
            name: name.to_owned(),
            value,
        });
    }
    let mut e = Engine::new(def).unwrap();
    let owner = e.key(OWNER).unwrap();
    for (text, expected) in [
        ("./a:int == ./a:dbl", false),
        ("./a:dbl < ./a:int", true),
        ("./a:dbl < 9007199254740993", true),
        ("./a:negative < 0", true),
        ("./a:max == 18446744073709551615", true),
        ("(./a:max + ./a:max) == 36893488147419103230", true),
        ("./a:huge == 340282366920938463463374607431768211456", true),
        ("./a:huge < 340282366920938463463374607431768211457", true),
    ] {
        e.set_local_trigger(owner, Some(text.to_owned()), false, true)
            .unwrap();
        assert_eq!(e.evaluate_trigger(OWNER, false), Ok(expected), "{text}");
    }
    for len in [4300, 4301] {
        let text = format!("./a:huge < {}", "9".repeat(len));
        assert_eq!(
            e.set_local_trigger(owner, Some(text), false, true).is_ok(),
            len == 4300
        );
    }
    assert_eq!(e.evaluate_trigger(OWNER, false), Ok(true));
}

#[test]
fn type_errors_reach_the_caller_after_earlier_submissions() {
    let mut e = Engine::new(sample().1).unwrap();
    e.set_local_trigger(
        e.key(OWNER).unwrap(),
        Some("./a:tag < 3".into()),
        false,
        true,
    )
    .unwrap();
    e.begin().unwrap();
    assert_eq!(
        e.scan(),
        Err(Error::Evaluation {
            path: OWNER.into(),
            error: EvaluationError::TypeError
        })
    );
    assert_eq!(
        e.node("/f/g/a").unwrap().status(),
        takler_core::Status::Submitted
    );
    assert_eq!(e.node(OWNER).unwrap().status(), takler_core::Status::Queued);
}
