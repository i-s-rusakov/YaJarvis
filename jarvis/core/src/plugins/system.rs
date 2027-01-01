//! Системный API громкости для Rust-плагинов `api: 2` (канонический `speakervol`).
//!
//! Доступен только при праве `system.volume` в `plugin.json`. Событие
//! `volume.changed` доставляется запущенным плагинам `api: 2` с этим правом.

use super::{Host, Manifest};
use serde_json::{Value, json};

pub const PERM_VOLUME: &str = "system.volume";

#[derive(Default)]
pub(crate) struct SystemState {
    pub volume_seq: u64,
    pub last_volume: Option<(i64, bool)>,
}

fn clean_text(s: &str, max: usize, allow_empty: bool) -> Result<String, String> {
    if s.chars().any(|c| c == '\0' || (c.is_control() && !matches!(c, '\n' | '\r' | '\t'))) {
        return Err("строка содержит недопустимые управляющие символы".into());
    }
    let s = s.trim();
    if s.is_empty() && !allow_empty {
        return Err("строка не должна быть пустой".into());
    }
    if s.chars().count() > max {
        return Err(format!("слишком длинная строка (максимум {max} символов)"));
    }
    Ok(s.to_owned())
}

fn opt_str(params: &Value, key: &str, max: usize, allow_empty: bool) -> Result<Option<String>, String> {
    let Some(v) = params.get(key) else { return Ok(None) };
    if v.is_null() {
        return Ok(None);
    }
    let s = v.as_str().ok_or_else(|| format!("«{key}»: ожидается строка"))?;
    let s = clean_text(s, max, allow_empty)?;
    Ok(Some(s))
}

impl Host {
    /// Записать событие смены Master и разослать `volume.changed` подписчикам (`system.volume`).
    /// Повторное событие с теми же `percent`/`muted` не плодит sequence.
    pub fn publish_volume_changed(&self, percent: i64, muted: bool, origin: &str) -> u64 {
        let pct = percent.clamp(0, 100);
        let origin = if origin.trim().is_empty() {
            "system".to_string()
        } else {
            clean_text(origin, 64, false).unwrap_or_else(|_| "system".into())
        };
        let seq = {
            let mut st = self.system.lock().unwrap();
            if st.last_volume == Some((pct, muted)) {
                return st.volume_seq;
            }
            st.volume_seq = st.volume_seq.wrapping_add(1);
            st.last_volume = Some((pct, muted));
            st.volume_seq
        };
        let event = json!({"percent": pct, "muted": muted, "origin": origin, "seq": seq});
        self.push_event("volume.changed", event, &[PERM_VOLUME]);
        seq
    }

    pub(crate) fn volume_state_from_hooks(&self) -> Value {
        let raw = (self.hooks.volume_get)();
        let obj = raw.as_object();
        let percent = obj
            .and_then(|o| o.get("percent"))
            .and_then(Value::as_i64)
            .unwrap_or(0)
            .clamp(0, 100);
        let muted = obj.and_then(|o| o.get("muted")).and_then(Value::as_bool).unwrap_or(false);
        let ducked = obj.and_then(|o| o.get("ducked")).and_then(Value::as_bool).unwrap_or(false);
        json!({"percent": percent, "muted": muted, "ducked": ducked})
    }

    pub(crate) fn system_volume_get(&self) -> Value {
        self.volume_state_from_hooks()
    }

    pub(crate) fn system_volume_set(&self, m: &Manifest, params: &Value) -> Result<Value, String> {
        let raw = params.get("percent").ok_or("Нужен percent (0..100)")?;
        let pct = raw
            .as_f64()
            .filter(|n| n.is_finite())
            .ok_or("percent: ожидается число")?;
        let percent = pct.round().clamp(0.0, 100.0) as i64;
        let origin = match opt_str(params, "origin", 64, false)? {
            Some(s) => s,
            None => m.id.clone(),
        };
        let applied = (self.hooks.volume_set)(percent, &origin)?;
        let applied = applied.clamp(0, 100);
        let after = self.volume_state_from_hooks();
        let muted = after["muted"].as_bool().unwrap_or(false);
        self.publish_volume_changed(applied, muted, &origin);
        Ok(json!({"percent": applied}))
    }

    pub(crate) fn system_volume_mute(&self, m: &Manifest, params: &Value) -> Result<Value, String> {
        let muted = params
            .get("muted")
            .and_then(Value::as_bool)
            .ok_or("Нужно поле muted: true или false")?;
        let origin = match opt_str(params, "origin", 64, false)? {
            Some(s) => s,
            None => m.id.clone(),
        };
        (self.hooks.volume_mute)(muted, &origin)?;
        let after = self.volume_state_from_hooks();
        let percent = after["percent"].as_i64().unwrap_or(0).clamp(0, 100);
        let actual_muted = after["muted"].as_bool().unwrap_or(muted);
        self.publish_volume_changed(percent, actual_muted, &origin);
        Ok(json!({"muted": actual_muted}))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plugins::Hooks;
    use std::sync::{Arc, Mutex};

    #[derive(Clone)]
    struct Mock {
        volume: Arc<Mutex<(i64, bool, bool)>>,
        volume_origins: Arc<Mutex<Vec<(String, String)>>>,
    }

    impl Mock {
        fn new() -> Self {
            Self {
                volume: Arc::new(Mutex::new((40, false, true))),
                volume_origins: Arc::new(Mutex::new(Vec::new())),
            }
        }

        fn hooks(&self) -> Hooks {
            let volume = self.volume.clone();
            let volume_set = self.volume.clone();
            let volume_mute = self.volume.clone();
            let origins = self.volume_origins.clone();
            let origins_mute = self.volume_origins.clone();
            Hooks {
                volume_get: Box::new(move || {
                    let s = volume.lock().unwrap();
                    json!({"percent": s.0, "muted": s.1, "ducked": s.2})
                }),
                volume_set: Box::new(move |pct, origin| {
                    origins.lock().unwrap().push(("set".into(), origin.to_owned()));
                    let mut s = volume_set.lock().unwrap();
                    s.0 = pct.clamp(0, 100);
                    Ok(s.0)
                }),
                volume_mute: Box::new(move |muted, origin| {
                    origins_mute.lock().unwrap().push(("mute".into(), origin.to_owned()));
                    volume_mute.lock().unwrap().1 = muted;
                    Ok(())
                }),
                ..Default::default()
            }
        }
    }

    fn manifest(id: &str, api: i64, permissions: &[&str]) -> Manifest {
        Manifest {
            id: id.into(),
            name: format!("Plugin {id}"),
            kind: "rust".into(),
            api,
            provides: vec!["music".into()],
            permissions: permissions.iter().map(|s| s.to_string()).collect(),
            ..Default::default()
        }
    }

    fn host(mock: &Mock) -> (Arc<Host>, std::path::PathBuf) {
        let dir = std::env::temp_dir().join(format!("jarvis-system-{}", crate::settings::rand_hex(6)));
        std::fs::create_dir_all(&dir).unwrap();
        (Host::new(dir.clone(), mock.hooks()), dir)
    }

    #[tokio::test]
    async fn volume_rpc_requires_permission_validates_clamps_and_sequences() {
        let mock = Mock::new();
        let (host, dir) = host(&mock);
        let p = manifest("cast", 2, &[]);
        for method in ["system.volume.get", "system.volume.set", "system.volume.mute"] {
            assert!(host.plugin_rpc(&p, method, json!({"percent": 50, "muted": true})).await.is_err(), "{method}");
        }
        let allowed = manifest("cast", 2, &[PERM_VOLUME]);
        let got = host.plugin_rpc(&allowed, "system.volume.get", Value::Null).await.unwrap();
        assert_eq!(got, json!({"percent": 40, "muted": false, "ducked": true}));

        let res = host
            .plugin_rpc(&allowed, "system.volume.set", json!({"percent": 150, "origin": "airplay"}))
            .await
            .unwrap();
        assert_eq!(res, json!({"percent": 100}));
        let res = host
            .plugin_rpc(&allowed, "system.volume.set", json!({"percent": -20, "origin": "ytm-cast"}))
            .await
            .unwrap();
        assert_eq!(res, json!({"percent": 0}));
        let res = host
            .plugin_rpc(&allowed, "system.volume.set", json!({"percent": 37.6}))
            .await
            .unwrap();
        assert_eq!(res, json!({"percent": 38}));
        assert_eq!(
            *mock.volume_origins.lock().unwrap(),
            vec![
                ("set".to_string(), "airplay".to_string()),
                ("set".to_string(), "ytm-cast".to_string()),
                ("set".to_string(), "cast".to_string()),
            ]
        );
        assert!(host.plugin_rpc(&allowed, "system.volume.set", json!({})).await.is_err());
        assert!(host.plugin_rpc(&allowed, "system.volume.set", json!({"percent": "50"})).await.is_err());
        assert!(host.plugin_rpc(&allowed, "system.volume.set", json!({"percent": null})).await.is_err());
        assert!(host.plugin_rpc(&allowed, "system.volume.mute", json!({})).await.is_err());
        assert!(host.plugin_rpc(&allowed, "system.volume.mute", json!({"muted": 1})).await.is_err());

        let res = host
            .plugin_rpc(&allowed, "system.volume.mute", json!({"muted": true, "origin": "cast-src"}))
            .await
            .unwrap();
        assert_eq!(res, json!({"muted": true}));
        let got = host.plugin_rpc(&allowed, "system.volume.get", Value::Null).await.unwrap();
        assert_eq!(got["muted"], true);
        assert_eq!(got["percent"], 38);

        assert!(host.publish_volume_changed(38, true, "other") >= 1);
        let settled = host.publish_volume_changed(38, true, "other");
        assert_eq!(host.publish_volume_changed(10, false, "system"), settled + 1);
        assert_eq!(host.publish_volume_changed(10, false, "system"), settled + 1);
        let _ = std::fs::remove_dir_all(dir);
    }
}
