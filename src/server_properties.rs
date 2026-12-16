//! Operator-supplied server labels. They belong to monitoring and system
//! envelopes, never the public client INFO handshake or a client's own tags.
use crate::fields::{object, Res};
use nats_conf::Value as V;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Default, Clone)]
pub struct ServerProperties {
    tags: Vec<String>,
    metadata: BTreeMap<String, String>,
}

// Match the simple lower-case conversion of Go's strings.ToLower. In
// particular, do not expand a single uppercase scalar into multiple scalars.
fn normalize(raw: &str) -> String {
    raw.trim()
        .chars()
        .map(|c| c.to_lowercase().next().unwrap_or(c))
        .collect()
}

impl ServerProperties {
    pub fn set_tags(&mut self, value: &V) -> Res<()> {
        let items = match value {
            V::Array(values) => values.as_slice(),
            _ => std::slice::from_ref(value),
        };
        let mut seen = BTreeSet::new();
        let mut tags = Vec::new();
        for v in items {
            let V::String(name) = v else {
                return Err("server_tags requires a string or an array of strings".into());
            };
            let tag = normalize(name);
            if !tag.is_empty() && seen.insert(tag.clone()) {
                tags.push(tag);
            }
        }
        self.tags = tags;
        Ok(())
    }

    pub fn set_metadata(&mut self, value: &V) -> Res<()> {
        let mut metadata = BTreeMap::new();
        for (key, v) in object(value)? {
            let V::String(text) = v else {
                return Err("server_metadata values must be strings".into());
            };
            metadata.insert(key.clone(), text.clone());
        }
        self.metadata = metadata;
        Ok(())
    }

    pub fn annotate(&self, object: &mut Value) {
        if !self.tags.is_empty() {
            object["tags"] = json!(self.tags);
        }
        if !self.metadata.is_empty() {
            object["metadata"] = json!(self.metadata);
        }
    }

    /// All specified tags must be present. An empty text tag does not match,
    /// and a malformed filter is an error even after the first missed tag.
    pub fn includes(&self, filters: &Value) -> Result<bool, &'static str> {
        let mut include = true;
        match &filters["tags"] {
            Value::Null => {}
            Value::Array(values) => {
                for tag in values {
                    match tag {
                        Value::String(raw) => include &= self.tags.contains(&normalize(raw)),
                        Value::Null => include = false,
                        _ => return Err("Invalid tags filter: expected strings"),
                    }
                }
            }
            _ => return Err("Invalid tags filter: expected an array"),
        }
        // The supported standalone profile has no configured JetStream domain.
        match &filters["domain"] {
            Value::Null => {}
            Value::String(s) => include &= s.is_empty(),
            _ => return Err("Invalid domain filter: expected a string"),
        }
        Ok(include)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tags_preserve_first_use_and_metadata_case() {
        let mut info = ServerProperties::default();
        let mut v = json!({});
        info.annotate(&mut v);
        assert_eq!(v, json!({}));
        let map = nats_conf::parse(
            r#"tags: [" B ", "site:SG", "b", " ", "Site:SG", "İstanbul", "中文"]
meta: { SiteCode: "SG", build: "012" }
"#,
        )
        .unwrap();
        info.set_tags(&map["tags"]).unwrap();
        info.set_metadata(&map["meta"]).unwrap();
        info.annotate(&mut v);
        assert_eq!(v["tags"], json!(["b", "site:sg", "istanbul", "中文"]));
        assert_eq!(v["metadata"], json!({"SiteCode":"SG","build":"012"}));
        assert_eq!(info.includes(&json!({"tags":[" SITE:sg ", "B"]})), Ok(true));
        assert_eq!(
            info.includes(&json!({"tags":["site:sg","missing"]})),
            Ok(false)
        );
        assert_eq!(info.includes(&json!({"tags":null})), Ok(true));
        assert_eq!(info.includes(&json!({"tags":[]})), Ok(true));
        assert_eq!(info.includes(&json!({"tags":["site:*"]})), Ok(false));
        assert!(info.includes(&json!({"tags":["missing", 7]})).is_err());
    }

    #[test]
    fn no_numeric_label_coercion() {
        let mut info = ServerProperties::default();
        assert!(info.set_tags(&V::Integer(8)).is_err());
        let map = nats_conf::parse("meta: { a: 12 }\n").unwrap();
        assert!(info.set_metadata(&map["meta"]).is_err());
    }
}
