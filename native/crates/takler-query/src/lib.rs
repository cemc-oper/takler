//! Transport-independent validation for the public query protocol.
#![forbid(unsafe_code)]
mod assembly;
mod delta;
pub use delta::{Change, Selection, delta};
mod projection;
pub use assembly::{Assembly, AssemblyError};
pub use projection::{PageBuilder, encode_summary, visible};
use serde::de::{self, Deserialize, Deserializer, MapAccess, SeqAccess, Visitor};
use serde_json::{Map, Number, Value};
use std::fmt;
pub use takler_protocol::SummaryNode;
use takler_protocol::{Generations, MAX_PAGE_BYTES, MAX_PAGE_NODES, validate_page};

// serde_json::Value alone overwrites duplicate keys. This visitor checks every
// object after unescaping its keys, including nested/unknown fields.
struct Strict(Value);
impl<'de> Deserialize<'de> for Strict {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = Strict;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("strict JSON")
            }
            fn visit_bool<E: de::Error>(self, v: bool) -> Result<Strict, E> {
                Ok(Strict(Value::Bool(v)))
            }
            fn visit_i64<E: de::Error>(self, v: i64) -> Result<Strict, E> {
                Ok(Strict(Value::Number(v.into())))
            }
            fn visit_u64<E: de::Error>(self, v: u64) -> Result<Strict, E> {
                Ok(Strict(Value::Number(v.into())))
            }
            fn visit_f64<E: de::Error>(self, v: f64) -> Result<Strict, E> {
                Number::from_f64(v)
                    .map(|n| Strict(Value::Number(n)))
                    .ok_or_else(|| E::custom("number"))
            }
            fn visit_str<E: de::Error>(self, v: &str) -> Result<Strict, E> {
                Ok(Strict(Value::String(v.into())))
            }
            fn visit_string<E: de::Error>(self, v: String) -> Result<Strict, E> {
                Ok(Strict(Value::String(v)))
            }
            fn visit_unit<E: de::Error>(self) -> Result<Strict, E> {
                Ok(Strict(Value::Null))
            }
            fn visit_none<E: de::Error>(self) -> Result<Strict, E> {
                Ok(Strict(Value::Null))
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut a: A) -> Result<Strict, A::Error> {
                let mut out = Vec::new();
                while let Some(Strict(v)) = a.next_element()? {
                    out.push(v);
                }
                Ok(Strict(Value::Array(out)))
            }
            fn visit_map<A: MapAccess<'de>>(self, mut a: A) -> Result<Strict, A::Error> {
                let mut out = Map::new();
                while let Some((k, Strict(v))) = a.next_entry::<String, Strict>()? {
                    if out.insert(k, v).is_some() {
                        return Err(de::Error::custom("duplicate key"));
                    }
                }
                Ok(Strict(Value::Object(out)))
            }
        }
        d.deserialize_any(V)
    }
}

/// Header fields remain untrusted until checked with the client's request context.
#[derive(Debug)]
pub struct Page {
    pub header: Map<String, Value>,
    pub nodes: Vec<SummaryNode>,
}

pub fn decode_page(raw: &[u8]) -> Result<Page, &'static str> {
    if raw.len() > MAX_PAGE_BYTES {
        return Err("page too large");
    }
    let Strict(Value::Object(mut header)) =
        serde_json::from_slice(raw).map_err(|_| "invalid JSON")?
    else {
        return Err("expected page object");
    };
    if header.get("kind").and_then(Value::as_str) != Some("page") {
        return Err("expected page");
    }
    let Some(Value::Array(values)) = header.remove("nodes") else {
        return Err("expected nodes");
    };
    if values.len() > MAX_PAGE_NODES || !values.iter().all(Value::is_object) {
        return Err("invalid node array");
    }
    let generations: Generations = Generations::deserialize(
        header
            .get("flow_generations")
            .ok_or("missing generations")?,
    )
    .map_err(|_| "invalid generations")?;
    let nodes: Vec<SummaryNode> =
        serde_json::from_value(Value::Array(values)).map_err(|_| "invalid node fields")?;
    validate_page(&nodes, &generations)?;
    Ok(Page { header, nodes })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn wire_examples() {
        let cases: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/pages.json")).unwrap();
        for case in cases.as_array().unwrap() {
            let result = decode_page(&serde_json::to_vec(&case["page"]).unwrap());
            assert_eq!(result.is_ok(), case["valid"], "{case}: {result:?}");
        }
    }

    #[test]
    fn strict_types_lengths_and_unescaped_keys() {
        let ok = r#"{"kind":"page","nodes":[],"flow_generations":{},"extra":{"a":1}}"#;
        assert!(decode_page(ok.as_bytes()).is_ok());
        for data in [
            ok.replace(r#""a":1"#, r#""a":1,"\u0061":2"#),
            ok.replace("[]", r#"[["/","bunch","B","queued",false]]"#),
            ok.replace("{}", r#"{"/f":1}"#),
            ok.replace(
                "[]",
                &format!("[{}]", vec!["{}"; MAX_PAGE_NODES + 1].join(",")),
            ),
            format!("{ok}null"),
            format!("{ok}{}", " ".repeat(MAX_PAGE_BYTES)),
        ] {
            assert!(decode_page(data.as_bytes()).is_err());
        }
    }
}
