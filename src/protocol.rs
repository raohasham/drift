use crate::auth::valid_name;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

pub const PAGE: i64 = 64;
pub const MAX_FRAME: usize = 524288;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub cursor: String,
    pub collections: Option<Vec<String>>,
    pub scope: Option<String>,
    pub snapshot: Option<String>,
    pub anchor: Option<Uuid>,
    pub writes: Vec<Mutation>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Mutation {
    pub mutation: Uuid,
    pub collection: String,
    pub id: Uuid,
    #[serde(deserialize_with = "Deserialize::deserialize")]
    pub base: Option<Uuid>,
    #[serde(deserialize_with = "Deserialize::deserialize")]
    pub data: Option<serde_json::Map<String, Value>>,
}

#[derive(Serialize)]
pub struct Event {
    pub seq: String,
    pub mutation: Uuid,
    pub accepted: bool,
    pub write: Option<Value>,
}

#[derive(Serialize)]
pub struct Response {
    pub events: Vec<Event>,
    pub through: Option<String>,
    pub more: bool,
    pub scope: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub snapshot: Option<String>,
}

impl std::fmt::Display for Reject {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.code())
    }
}
impl std::error::Error for Reject {}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reject {
    Invalid,
    Scope,
    Read,
    History,
    Collision,
    Full,
}

impl Reject {
    pub fn code(self) -> &'static str {
        match self {
            Self::Invalid => "invalid_request",
            Self::Scope => "scope_mismatch",
            Self::Read => "read_forbidden",
            Self::History => "history_mismatch",
            Self::Collision => "mutation_collision",
            Self::Full => "history_full",
        }
    }
}

fn valid_json(value: &Value, depth: usize) -> bool {
    if depth > 32 {
        return false;
    }
    match value {
        Value::Array(items) => items.iter().all(|item| valid_json(item, depth + 1)),
        Value::Object(fields) => fields
            .iter()
            .all(|(k, v)| k != "__proto__" && valid_json(v, depth + 1)),
        Value::Number(n) => n.as_f64().is_some_and(|v| v.abs() <= 9007199254740991.0),
        _ => true,
    }
}

impl Request {
    pub fn validate(&self) -> Result<i64, Reject> {
        let cursor = self.cursor.parse::<i64>().map_err(|_| Reject::Invalid)?;
        if cursor < 0 || (cursor == 0 && self.anchor.is_some()) || self.writes.len() > 32 {
            return Err(Reject::Invalid);
        }
        let mut ids = std::collections::HashSet::new();
        for m in &self.writes {
            if !ids.insert(m.mutation)
                || !valid_name(&m.collection)
                || m.collection == "then"
                || [Some(m.mutation), Some(m.id), m.base]
                    .into_iter()
                    .flatten()
                    .any(|u| u.get_version_num() != 4 || u.get_variant() != uuid::Variant::RFC4122)
                || m.data.as_ref().is_some_and(|fields| {
                    fields.contains_key("id")
                        || fields
                            .iter()
                            .any(|(k, v)| k == "__proto__" || !valid_json(v, 1))
                })
                || serde_json::to_vec(m).map_err(|_| Reject::Invalid)?.len() > 65536
            {
                return Err(Reject::Invalid);
            }
        }
        Ok(cursor)
    }
}
