use serde_json::{Value as Json, json};
use takler_core::{Definition, Engine, Status, Value};

fn load(root: Json) -> Result<Engine, String> {
    let def: Definition =
        serde_json::from_value(json!({"kind":"takler.definition","schema_version":1,"root":root}))
            .map_err(|e| e.to_string())?;
    Engine::new(def).map_err(|e| e.to_string())
}

#[test]
fn nullable_local_values_override_generated_and_inherited_values() {
    let mut e=load(json!({
        "name":"", "type_id":"takler.bunch", "user_parameters":[{"name":"shared","value":true},{"name":"x","value":"root"}],
        "flows":[{"name":"f","type_id":"takler.flow","user_parameters":[{"name":"x","value":2.5}],
            "children":[{"name":"g","type_id":"takler.container",
                "repeat":{"name":"YMD","type_id":"takler.repeat.date","start_date":"20280229","end_date":"20280301"},
                "children":[{"name":"t","type_id":"takler.task",
                    "user_parameters":[{"name":"x","value":null},{"name":"big","value":18446744073709551615u64}],
                    "events":[{"name":"e"},{"name":"on","initial_value":true}],
                    "meters":[{"name":"m","min_value":-2,"max_value":1}],
                    "default_node_status":"complete"}]}]}]
    })).unwrap();
    let path = "/f/g/t";
    assert_eq!(e.parameter(path, "x").unwrap(), Some(&Value::Null));
    assert_eq!(
        e.parameter(path, "big").unwrap(),
        Some(&Value::Unsigned(u64::MAX))
    );
    assert_eq!(e.parameter("/f/g", "x").unwrap(), Some(&Value::Float(2.5)));
    assert_eq!(
        e.parameter(path, "shared").unwrap(),
        Some(&Value::Bool(true))
    );
    assert_eq!(
        e.parameter(path, "YMD").unwrap(),
        Some(&Value::Integer(20280229))
    );
    assert_eq!(e.node(path).unwrap().local_parameter("shared"), None);
    assert!(e.parameter(path, "absent").unwrap().is_none());
    e.begin().unwrap();
    let t = e.node(path).unwrap();
    assert_eq!(t.status(), Status::Complete);
    assert_eq!(t.event("on"), Some(true));
    assert_eq!(t.event("e"), Some(false));
    assert_eq!(t.meter("m"), Some(-2));
}

#[test]
fn user_edits_keep_bindings_and_leave_old_reads_frozen() {
    let mut e = load(json!({
        "name":"f","type_id":"takler.flow","user_parameters":[{"name":"x","value":1}],
        "children":[{"name":"g","type_id":"takler.container","trigger":"/f:x >= 2",
            "children":[{"name":"t","type_id":"takler.task",
                         "user_parameters":[{"name":"x","value":null}]}]}]
    }))
    .unwrap();
    e.begin().unwrap();
    e.commit();
    let root = e.key("/f").unwrap();
    let group = e.key("/f/g").unwrap();
    let leaf = e.key("/f/g/t").unwrap();
    assert!(!e.evaluate_trigger("/f/g", false).unwrap());
    let old = e.pin_runtime().unwrap();
    e.set_user_parameter(root, "x", Value::Integer(1)).unwrap();
    assert!(e.set_user_parameter(root, "x", Value::Bool(true)).is_err());
    assert!(e.set_user_parameter(group, "x", Value::Integer(2)).is_err());
    assert!(e.user_parameter(group, "x", false).is_err());
    assert!(e.user_parameter(root, "DATE", true).is_err());
    assert!(e.commit().is_none());
    let large = Value::Unsigned(u64::MAX);
    e.set_user_parameter(root, "x", large.clone()).unwrap();
    let batch = e.commit().unwrap();
    assert!(batch.scheduling.state);
    assert_eq!(batch.changes.len(), 1);
    assert!(
        batch.changes[0]
            .fields
            .contains(takler_core::Fields::PARAMETERS)
    );
    assert_eq!(
        old.node("/f").unwrap().spec.user_parameters[0].value,
        Value::Integer(1)
    );
    assert_eq!(
        e.pin_runtime()
            .unwrap()
            .node("/f")
            .unwrap()
            .spec
            .user_parameters[0]
            .value,
        large
    );
    assert_eq!(e.user_parameter(group, "x", true).unwrap(), &large);
    assert_eq!(e.user_parameter(leaf, "x", true).unwrap(), &Value::Null);
    assert!(e.evaluate_trigger("/f/g", false).unwrap());
}

#[test]
fn reject_presence_of_wrong_kind_fields_even_when_empty() {
    for (kind, extra) in [
        ("takler.bunch", json!({"children":[]})),
        ("takler.bunch", json!({"events":[]})),
        ("takler.bunch", json!({"trigger":null})),
        ("takler.bunch", json!({"default_node_status":"queued"})),
        ("takler.flow", json!({"flows":[]})),
        ("takler.flow", json!({"script_path":null})),
        ("takler.flow", json!({"children":null})),
        ("takler.flow", json!({"times":null})),
    ] {
        let mut root = json!({"name":"x","type_id":kind});
        root.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        assert!(load(root).is_err());
    }
}

#[test]
fn reject_invalid_attribute_bounds_duplicates_and_reserved_values() {
    for extra in [
        json!({"user_parameters":[{"name":"takler_pass","value":"redacted"}]}),
        json!({"events":[{"name":"a"},{"name":"a"}]}),
        json!({"meters":[{"name":"m","min_value":1,"max_value":0}]}),
        json!({"times":[{"time":"12:00"},{"time":"12:00"}]}),
        json!({"times":[{"time":"24:00"}]}),
        json!({"repeat":{"type_id":"takler.repeat.date","name":"x","start_date":"20260229","end_date":"20260301"}}),
        json!({"limits":[{"name":"l","limit":1}],"in_limits":[{"limit_name":"l","tokens":2}]}),
        json!({"limits":[{"name":"l","limit":1}],"in_limits":[{"limit_name":"l","node_path":"/f/"}]}),
        json!({"complete_trigger":""}),
        json!({"default_node_status":"submitted"}),
    ] {
        let mut root = json!({"name":"f","type_id":"takler.flow"});
        root.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        let error = load(root).unwrap_err();
        assert!(!error.contains("redacted"));
    }
}
