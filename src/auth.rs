use anyhow::{Result, ensure};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{collections::HashSet, env, fs};
use subtle::ConstantTimeEq;

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Device {
    pub name: String,
    sha256: String,
    read: Vec<String>,
    write: Vec<String>,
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
    pub fn permits(&self, collection: &str) -> bool {
        self.write.iter().any(|s| s == "*" || s == collection)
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
