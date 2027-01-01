use anyhow::{Result, ensure};
use serde::{Deserialize, Deserializer};
use sha2::{Digest, Sha256};
use std::{collections::HashSet, env, fs};
use subtle::ConstantTimeEq;
use uuid::Uuid;

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Device {
    pub name: String,
    sha256: String,
    read: Vec<String>,
    write: Vec<String>,
    #[serde(default, deserialize_with = "record_ids")]
    pub records: Option<Vec<Uuid>>,
}

fn record_ids<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<Vec<Uuid>>, D::Error> {
    let mut ids = Vec::<Uuid>::deserialize(deserializer)?;
    if ids.is_empty()
        || ids.len() > 512
        || ids
            .iter()
            .any(|id| id.get_version_num() != 4 || id.get_variant() != uuid::Variant::RFC4122)
    {
        return Err(serde::de::Error::custom("expected 1 to 512 UUIDv4 records"));
    }
    ids.sort_unstable();
    ids.dedup();
    Ok(Some(ids))
}

pub fn valid_name(name: &str) -> bool {
    (1..=64).contains(&name.len()) && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

impl Device {
    pub fn scope(&self, selected: Option<&[String]>) -> Option<Vec<String>> {
        let mut scope = selected.unwrap_or(&self.read).to_vec();
        if scope.is_empty()
            || scope.len() > 128
            || !scope.iter().all(|name| {
                self.read.iter().any(|s| s == "*" || s == name) && (valid_name(name) || name == "*")
            })
        {
            return None;
        }
        scope.sort();
        scope.dedup();
        Some(scope)
    }
    pub fn identity(&self, scope: &[String]) -> String {
        let mut selection = scope.join(",");
        if let Some(ids) = &self.records {
            let mut hash = Sha256::new();
            for id in ids {
                hash.update(id.as_bytes())
            }
            selection.push_str(&format!("#{:x}", hash.finalize()));
        }
        selection
    }
    pub fn permits(&self, collection: &str, record: Uuid) -> bool {
        self.records
            .as_ref()
            .is_none_or(|ids| ids.binary_search(&record).is_ok())
            && self.write.iter().any(|s| s == "*" || s == collection)
    }
}

pub struct Registry(Vec<Device>);

impl Registry {
    pub fn load() -> Result<Self> {
        let devices = if let Some(path) = env::var_os("DRIFT_DEVICES") {
            ensure!(
                env::var_os("DRIFT_TOKEN").is_none(),
                "configure only one auth source"
            );
            serde_json::from_slice::<Vec<Device>>(&fs::read(path)?)?
        } else {
            let token = env::var("DRIFT_TOKEN")?;
            ensure!(
                (32..=256).contains(&token.len()) && token.bytes().all(|b| b.is_ascii_graphic())
            );
            vec![Device {
                name: "development".into(),
                records: None,
                sha256: format!("{:x}", Sha256::digest(token)),
                read: vec!["*".into()],
                write: vec!["*".into()],
            }]
        };
        ensure!(!devices.is_empty(), "no devices configured");
        let mut names = HashSet::new();
        let mut keys = HashSet::new();
        for device in &devices {
            ensure!(
                valid_name(&device.name) && names.insert(&device.name),
                "invalid or duplicate device name"
            );
            ensure!(
                device.sha256.len() == 64
                    && device
                        .sha256
                        .bytes()
                        .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
                    && keys.insert(&device.sha256),
                "invalid or duplicate token hash"
            );
            ensure!(
                device.scope(None).is_some()
                    && device.write.iter().all(|s| (s == "*" || valid_name(s))
                        && device.read.iter().any(|r| r == "*" || r == s)),
                "invalid collection grant"
            );
        }
        Ok(Self(devices))
    }

    pub fn authenticate(&self, header: &[u8]) -> Option<&Device> {
        let token = header.strip_prefix(b"Bearer ")?;
        if !(32..=256).contains(&token.len()) {
            return None;
        }
        let hash = format!("{:x}", Sha256::digest(token));
        let mut matched = None;
        for device in &self.0 {
            if bool::from(device.sha256.as_bytes().ct_eq(hash.as_bytes())) {
                matched = Some(device)
            }
        }
        matched
    }
}
