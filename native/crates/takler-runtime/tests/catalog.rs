use serde_json::{Value, json};
use takler_runtime::{Catalog, Channel, Document, Implementation, MAX_PAYLOAD};

fn definition() -> Value {
    json!({
        "flow":{"name":"f","type_id":"takler.flow","children":[
            {"name":"g","type_id":"takler.container","children":[
                {"name":"a","type_id":"takler.task"},
                {"name":"b","type_id":"takler.shell"},
                {"name":"c","type_id":"takler.task"}
            ]}
        ]},
        "actions":[
            ["/f/g/a",{"kind":"python","implementation":{"type_id":"demo.add","version":2},"inputs":{"x":3}}],
            ["/f/g/b",{"kind":"shell","implementation":{"type_id":"demo.submit","version":1}}],
            ["/f/g/c",{"kind":"inline"}]
        ]
    })
}

fn catalog(ephemeral: bool) -> Catalog {
    let mut catalog = Catalog::default();
    for (name, version, channel) in [
        ("demo.add", 2, Channel::Python),
        ("demo.submit", 1, Channel::Shell),
    ] {
        catalog
            .register(
                Implementation {
                    type_id: name.into(),
                    version,
                },
                channel,
                ephemeral,
            )
            .unwrap();
    }
    catalog
}

fn compile(c: &Catalog, v: Value, local: bool) -> bool {
    serde_json::from_value::<Document>(v).is_ok_and(|d| c.compile(d, local).is_ok())
}

#[test]
fn data_only_actions_resolve_through_the_host_catalog() {
    let doc = serde_json::from_value(definition()).unwrap();
    let bound = catalog(false).compile(doc, false).unwrap();
    assert!(!bound.ephemeral);
    let actions = &bound.flow.children[0].children;
    let ext = actions[0].extension.as_ref().unwrap();
    assert_eq!(ext.type_id, "demo.add@2");
    assert_eq!(
        serde_json::from_slice::<Value>(&ext.data).unwrap(),
        json!({"x":3})
    );
    assert_eq!(actions[1].script_path.as_deref(), Some("demo.submit@1"));
    assert!(actions[2].extension.is_none());
}

#[test]
fn ephemeral_implementations_never_resolve_for_a_remote_load() {
    assert!(compile(&catalog(true), definition(), true));
    assert!(!compile(&catalog(true), definition(), false));
    let mut v = definition();
    v["actions"][0][1]["implementation"]["version"] = json!(1);
    assert!(!compile(&catalog(false), v, true));
}

#[test]
fn executable_data_missing_actions_and_oversize_inputs_fail_closed() {
    let c = catalog(false);
    let mut v = definition();
    v["actions"][1][1]["command"] = json!("echo unexpected");
    assert!(!compile(&c, v, false));
    let mut v = definition();
    v["flow"]["user_parameters"] = json!([{"name":"TAKLER_SHELL_JOB_CMD","value":"exit 1"}]);
    assert!(!compile(&c, v, false));
    let mut v = definition();
    v["flow"]["children"][0]["children"][1]["script_path"] = json!("script.sh");
    assert!(!compile(&c, v, false));
    let mut v = definition();
    v["actions"][0][1]["inputs"]["extra"] = json!("x".repeat(MAX_PAYLOAD));
    assert!(!compile(&c, v, true));
    let mut v = definition();
    v["actions"][1][0] = json!("/f/g/c");
    assert!(!compile(&c, v, true));
    let mut v = definition();
    v["actions"].as_array_mut().unwrap().remove(0);
    assert!(!compile(&c, v, true));
    let mut v = definition();
    v["actions"][0][1]["kind"] = json!("inline");
    assert!(!compile(&c, v, true));
}

#[test]
fn a_registered_key_cannot_change_its_execution_channel() {
    let mut c = catalog(false);
    let key = Implementation {
        type_id: "demo.submit".into(),
        version: 1,
    };
    assert!(c.register(key.clone(), Channel::Python, false).is_err());
    assert!(c.register(key, Channel::Shell, true).is_err());
    for key in ["a", "takler.test", "bad..name", "demo.test@2"] {
        assert!(
            c.register(
                Implementation {
                    type_id: key.into(),
                    version: 1
                },
                Channel::Python,
                false
            )
            .is_err()
        );
    }
}
