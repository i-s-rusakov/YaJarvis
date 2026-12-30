//! Системный API для Rust-плагинов `api: 2`: каноническая громкость (`speakervol`),
//! реестр внешних источников (DLNA/AirPlay/YTM) с приоритетами и preemption, mDNS и сеть.
//!
//! Все методы доступны только при праве в `plugin.json`: `system.volume`, `system.source`,
//! `system.mdns` (`net.*` также доступен с правом `network`). События доставляются только
//! запущенным процессам `api: 2` с соответствующим правом.

use super::{Host, Manifest};
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;
use std::time::Duration;

pub const PERM_VOLUME: &str = "system.volume";
pub const PERM_SOURCE: &str = "system.source";
pub const PERM_MDNS: &str = "system.mdns";

pub const KINDS: &[&str] = &["dlna", "airplay", "ytm"];
pub const CAPABILITIES: &[&str] = &["pause", "resume", "play", "seek", "next", "prev", "stop", "volume", "mute"];
pub const STATES: &[&str] = &["idle", "active", "playing", "paused", "stopped", "buffering"];

pub const PRIORITY_LOCAL_MUSIC: u8 = 1;
pub const PRIORITY_CASTING: u8 = 2;
pub const PRIORITY_TIMER: u8 = 3;
pub const PRIORITY_VOICE: u8 = 4;
pub const PRIORITY_CALL: u8 = 5;

#[derive(Clone, Debug)]
pub struct SourceEntry {
    pub id: String,
    pub owner: String,
    pub kind: String,
    pub name: String,
    pub state: String,
    pub playing: bool,
    pub paused: bool,
    pub title: String,
    pub artist: String,
    pub album: String,
    pub position: f64,
    pub duration: f64,
    pub volume: Option<i64>,
    pub capabilities: Vec<String>,
    pub claimed: bool,
    pub preempted: Option<String>,
    pub updated_seq: u64,
}

impl SourceEntry {
    pub fn active(&self) -> bool {
        self.playing || self.paused || matches!(self.state.as_str(), "playing" | "paused" | "active" | "buffering")
    }

    pub fn snapshot(&self) -> Value {
        let state = if self.playing {
            "playing"
        } else if self.paused {
            "paused"
        } else {
            self.state.as_str()
        };
        let metadata = json!({
            "title": self.title,
            "artist": self.artist,
            "album": self.album,
        });
        json!({
            "id": self.id,
            "owner": self.owner,
            "kind": self.kind,
            "name": self.name,
            "state": state,
            "playing": self.playing,
            "paused": self.paused,
            "active": self.active() || self.claimed,
            "title": self.title,
            "artist": self.artist,
            "album": self.album,
            "metadata": metadata,
            "position": self.position,
            "duration": self.duration,
            "volume": self.volume,
            "capabilities": self.capabilities,
            "claimed": self.claimed,
            "preempted": self.preempted,
        })
    }

    fn allows_pause(&self) -> bool {
        self.capabilities.is_empty() || self.capabilities.iter().any(|c| c == "pause")
    }
}

#[derive(Default)]
pub(crate) struct SystemState {
    pub volume_seq: u64,
    pub last_volume: Option<(i64, bool)>,
    pub last_net: Option<Value>,
    pub sources: BTreeMap<String, SourceEntry>,
    pub claim: Option<String>,
    pub source_seq: u64,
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

fn valid_source_id(id: &str) -> bool {
    let n = id.len();
    (1..=64).contains(&n)
        && id.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'-' | b'_' | b'.' | b':'))
}

fn opt_str(params: &Value, key: &str, max: usize, allow_empty: bool) -> Result<Option<String>, String> {
    let Some(v) = params.get(key) else { return Ok(None) };
    if v.is_null() {
        return Ok(None);
    }
    let Some(s) = v.as_str() else {
        return Err(format!("«{key}»: ожидается строка"));
    };
    clean_text(s, max, allow_empty).map(Some)
}

fn opt_bool(params: &Value, key: &str) -> Result<Option<bool>, String> {
    match params.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Bool(b)) => Ok(Some(*b)),
        Some(_) => Err(format!("«{key}»: ожидается true или false")),
    }
}

fn opt_num(params: &Value, key: &str) -> Result<Option<f64>, String> {
    match params.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(v) => {
            let n = v.as_f64().filter(|n| n.is_finite()).ok_or_else(|| format!("«{key}»: ожидается число"))?;
            if n < 0.0 {
                return Err(format!("«{key}»: не может быть отрицательным"));
            }
            Ok(Some(n))
        }
    }
}

fn parse_kind(v: Option<String>) -> Result<Option<String>, String> {
    let Some(kind) = v else { return Ok(None) };
    if !KINDS.contains(&kind.as_str()) {
        return Err("kind источника: dlna, airplay или ytm".into());
    }
    Ok(Some(kind))
}

fn parse_capabilities(params: &Value) -> Result<Option<Vec<String>>, String> {
    let Some(v) = params.get("capabilities") else { return Ok(None) };
    if v.is_null() {
        return Ok(None);
    }
    let arr = v.as_array().ok_or("capabilities: ожидается массив строк")?;
    if arr.len() > 16 {
        return Err("capabilities: не больше 16 значений".into());
    }
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        let s = item.as_str().ok_or("capabilities: ожидаются строки")?;
        if !CAPABILITIES.contains(&s) {
            return Err(format!("capabilities: неизвестное значение «{}»", clean_text(s, 32, false).unwrap_or_default()));
        }
        if !out.iter().any(|x| x == s) {
            out.push(s.to_owned());
        }
    }
    Ok(Some(out))
}

fn parse_source_id(m: &Manifest, params: &Value, required: bool) -> Result<Option<String>, String> {
    let id = match params.get("id") {
        None | Some(Value::Null) if !required => return Ok(None),
        None | Some(Value::Null) => m.id.clone(),
        Some(v) => v.as_str().map(str::to_owned).ok_or("«id»: ожидается строка")?,
    };
    let id = clean_text(&id, 64, false)?;
    if !valid_source_id(&id) {
        return Err("id источника: 1–64 символа, латиница в нижнем регистре, цифры и -_.:".into());
    }
    Ok(Some(id))
}

fn normalize_capabilities(entry: &mut SourceEntry, caps: Option<Vec<String>>) {
    if let Some(caps) = caps {
        entry.capabilities = caps;
    }
}

impl SourceEntry {
    fn new(m: &Manifest, id: String, mut params: Value) -> Result<Self, String> {
        if !params.is_object() {
            return Err("Нужны параметры источника".into());
        }
        // `metadata` — удобный вложенный вариант полей title/artist/album.
        if let Some(meta) = params.get("metadata").cloned() {
            if meta.is_object() {
                let obj = params.as_object_mut().unwrap();
                for key in ["title", "artist", "album"] {
                    if !obj.contains_key(key) {
                        if let Some(v) = meta.get(key) {
                            obj.insert(key.into(), v.clone());
                        }
                    }
                }
            } else if !meta.is_null() {
                return Err("metadata: ожидается объект".into());
            }
        }
        let kind = parse_kind(opt_str(&params, "kind", 32, false)?)?;
        let kind = kind.ok_or("Укажите kind источника: dlna, airplay или ytm")?;
        let name = opt_str(&params, "name", 120, false)?.unwrap_or_else(|| m.name.clone());
        let title = opt_str(&params, "title", 512, true)?.unwrap_or_default();
        let artist = opt_str(&params, "artist", 256, true)?.unwrap_or_default();
        let album = opt_str(&params, "album", 256, true)?.unwrap_or_default();
        let mut position = opt_num(&params, "position")?
            .or(opt_num(&params, "pos")?)
            .unwrap_or(0.0);
        let duration = opt_num(&params, "duration")?
            .or(opt_num(&params, "dur")?)
            .unwrap_or(0.0);
        if duration > 0.0 && position > duration {
            // Позиция может слегка отставать/опережать известную длительность у отправителя.
            position = position.min(duration);
        }
        let volume = match params.get("volume") {
            None | Some(Value::Null) => None,
            Some(v) => {
                let n = v.as_f64().filter(|n| n.is_finite()).ok_or("«volume»: ожидается число 0..100")?;
                if !(0.0..=100.0).contains(&n) {
                    return Err("«volume»: 0..100".into());
                }
                Some(n.round() as i64)
            }
        };
        let caps = parse_capabilities(&params)?.unwrap_or_default();
        let state_in = opt_str(&params, "state", 32, false)?;
        if let Some(s) = state_in.as_deref()
            && !STATES.contains(&s)
        {
            return Err("state источника: idle, active, playing, paused, stopped или buffering".into());
        }
        let mut playing = opt_bool(&params, "playing")?.unwrap_or(false);
        let mut paused = opt_bool(&params, "paused")?.unwrap_or(false);
        let mut state = state_in.unwrap_or_default();
        match state.as_str() {
            "playing" => {
                playing = true;
                paused = false;
            }
            "paused" => {
                if !playing {
                    paused = true;
                }
            }
            "idle" | "stopped" => {
                playing = false;
                paused = false;
            }
            _ => {}
        }
        if playing {
            paused = false;
        }
        if state.is_empty() {
            state = if playing { "playing".into() } else if paused { "paused".into() } else { "idle".into() };
        }
        Ok(Self {
            id,
            owner: m.id.clone(),
            kind,
            name,
            state,
            playing,
            paused,
            title,
            artist,
            album,
            position,
            duration,
            volume,
            capabilities: caps,
            claimed: false,
            preempted: None,
            updated_seq: 0,
        })
    }

    /// Применяет частичное обновление атомарно: при ошибке валидации запись в реестре
    /// остаётся прежней (без частично изменённых полей и без нового `seq`).
    fn apply(&mut self, params: Value) -> Result<(), String> {
        let mut next = self.clone();
        next.apply_in_place(params)?;
        *self = next;
        Ok(())
    }

    fn apply_in_place(&mut self, mut params: Value) -> Result<(), String> {
        if !params.is_object() {
            return Err("Нужны параметры источника".into());
        }
        if let Some(meta) = params.get("metadata").cloned() {
            if meta.is_object() {
                let obj = params.as_object_mut().unwrap();
                for key in ["title", "artist", "album"] {
                    if !obj.contains_key(key) {
                        if let Some(v) = meta.get(key) {
                            obj.insert(key.into(), v.clone());
                        }
                    }
                }
            } else if !meta.is_null() {
                return Err("metadata: ожидается объект".into());
            }
        }
        if let Some(kind) = parse_kind(opt_str(&params, "kind", 32, false)?)? {
            if kind != self.kind {
                return Err("kind источника нельзя изменить (вызовите release и register)".into());
            }
        }
        if let Some(id) = parse_source_id_from_params(&params)? {
            if id != self.id {
                return Err("id источника нельзя изменить".into());
            }
        }
        if let Some(name) = opt_str(&params, "name", 120, false)? {
            self.name = name;
        }
        if let Some(title) = opt_str(&params, "title", 512, true)? {
            self.title = title;
        }
        if let Some(artist) = opt_str(&params, "artist", 256, true)? {
            self.artist = artist;
        }
        if let Some(album) = opt_str(&params, "album", 256, true)? {
            self.album = album;
        }
        if let Some(pos) = opt_num(&params, "position")?.or(opt_num(&params, "pos")?) {
            self.position = pos;
        }
        if let Some(dur) = opt_num(&params, "duration")?.or(opt_num(&params, "dur")?) {
            self.duration = dur;
        }
        if self.duration > 0.0 && self.position > self.duration {
            self.position = self.position.min(self.duration);
        }
        if let Some(v) = params.get("volume") {
            if v.is_null() {
                self.volume = None;
            } else {
                let n = v.as_f64().filter(|n| n.is_finite()).ok_or("«volume»: ожидается число 0..100")?;
                if !(0.0..=100.0).contains(&n) {
                    return Err("«volume»: 0..100".into());
                }
                self.volume = Some(n.round() as i64);
            }
        }
        normalize_capabilities(self, parse_capabilities(&params)?);
        let state_in = opt_str(&params, "state", 32, false)?;
        if let Some(s) = state_in.as_deref()
            && !STATES.contains(&s)
        {
            return Err("state источника: idle, active, playing, paused, stopped или buffering".into());
        }
        let playing_in = opt_bool(&params, "playing")?;
        let paused_in = opt_bool(&params, "paused")?;
        if let Some(state) = state_in {
            match state.as_str() {
                "playing" => {
                    self.playing = true;
                    self.paused = false;
                    self.state = "playing".into();
                }
                "paused" => {
                    self.playing = false;
                    self.paused = true;
                    self.state = "paused".into();
                }
                "idle" | "stopped" => {
                    self.playing = false;
                    self.paused = false;
                    self.state = state;
                }
                _ => {
                    self.state = state;
                    if let Some(p) = playing_in {
                        self.playing = p;
                        if p {
                            self.paused = false;
                        }
                    }
                    if let Some(p) = paused_in {
                        self.paused = p;
                        if p {
                            self.playing = false;
                        }
                    }
                }
            }
        } else {
            if let Some(p) = playing_in {
                self.playing = p;
                if p {
                    self.paused = false;
                    self.state = "playing".into();
                } else if !self.paused {
                    self.state = "idle".into();
                }
            }
            if let Some(p) = paused_in {
                self.paused = p;
                if p {
                    self.playing = false;
                    self.state = "paused".into();
                } else if !self.playing {
                    self.state = "idle".into();
                }
            }
        }
        if self.playing {
            self.paused = false;
            self.state = "playing".into();
        } else if self.paused {
            self.state = "paused".into();
        }
        Ok(())
    }
}

fn parse_source_id_from_params(params: &Value) -> Result<Option<String>, String> {
    let Some(v) = params.get("id") else { return Ok(None) };
    if v.is_null() {
        return Ok(None);
    }
    let s = v.as_str().ok_or("«id»: ожидается строка")?;
    let s = clean_text(s, 64, false)?;
    if !valid_source_id(&s) {
        return Err("id источника: 1–64 символа, латиница в нижнем регистре, цифры и -_.:".into());
    }
    Ok(Some(s))
}

/// Нормализует ответ хоста о состоянии системы (для `system.source.status`).
pub fn normalize_status(v: Value) -> Value {
    let mut obj = match v {
        Value::Object(m) => m,
        _ => Map::new(),
    };
    for key in ["in_call", "dialog", "house_call", "multiroom_active", "timers_ringing", "alarm"] {
        let b = obj.get(key).and_then(Value::as_bool).unwrap_or(false);
        obj.insert(key.into(), Value::Bool(b));
    }
    Value::Object(obj)
}

/// Приоритет по текущему состоянию: звонок > голос > таймер/будильник > кастинг > локальная музыка.
pub fn priority_for(status: &Value, casting_active: bool, local_music: bool) -> u8 {
    if status["in_call"] == true || status["house_call"] == true {
        PRIORITY_CALL
    } else if status["dialog"] == true {
        PRIORITY_VOICE
    } else if status["timers_ringing"] == true || status["alarm"] == true {
        PRIORITY_TIMER
    } else if casting_active {
        PRIORITY_CASTING
    } else if local_music {
        PRIORITY_LOCAL_MUSIC
    } else {
        0
    }
}

pub fn preempt_reason(status: &Value) -> Option<&'static str> {
    if status["in_call"] == true || status["house_call"] == true {
        Some("call")
    } else if status["dialog"] == true {
        Some("voice")
    } else if status["timers_ringing"] == true || status["alarm"] == true {
        Some("timer")
    } else {
        None
    }
}

impl Host {
    fn system_status_value(&self) -> Value {
        normalize_status((self.hooks.system_status)())
    }

    fn active_source_id(state: &SystemState) -> Option<String> {
        if let Some(claim) = state.claim.as_ref()
            && state.sources.get(claim).is_some_and(SourceEntry::active)
        {
            return Some(claim.clone());
        }
        state
            .sources
            .values()
            .filter(|s| s.active())
            .max_by_key(|s| (s.playing, s.paused, s.updated_seq))
            .map(|s| s.id.clone())
    }

    fn source_snapshot_locked(state: &SystemState, id: &str) -> Value {
        state
            .sources
            .get(id)
            .map(SourceEntry::snapshot)
            .unwrap_or_else(|| json!({"id": id}))
    }

    /// id источника по умолчанию для update/claim/release: активный/последний источник
    /// плагина, если он уже зарегистрирован, иначе id плагина.
    /// Источник владельца для выбора по умолчанию: активный, затем играющий/паузнутый,
    /// затем последний обновлённый. Один и тот же выбор во всех методах (детерминированно).
    fn owner_source<'a>(state: &'a SystemState, owner: &str) -> Option<&'a SourceEntry> {
        state
            .sources
            .values()
            .filter(|s| s.owner == owner)
            .max_by_key(|s| (s.active(), s.playing, s.paused, s.updated_seq))
    }

    fn resolve_source_id(&self, m: &Manifest, params: &Value) -> Result<String, String> {
        if let Some(id) = parse_source_id(m, params, false)? {
            return Ok(id);
        }
        let st = self.system.lock().unwrap();
        Ok(Self::owner_source(&st, &m.id)
            .map(|s| s.id.clone())
            .unwrap_or_else(|| m.id.clone()))
    }

    fn apply_source_event(&self, reason: &str, snapshot: Value) {
        self.push_event(
            "source.changed",
            json!({"reason": reason, "source": snapshot}),
            &[PERM_SOURCE],
        );
    }

    fn apply_source_preempt_event(&self, owner: &str, id: &str, by: &str, reason: &str, action: &str) {
        // Событие конкретному плагину, которое его источник вытеснен более приоритетным.
        self.push_event_to(
            owner,
            "source.preempt",
            json!({"id": id, "by": by, "reason": reason, "action": action}),
            &[PERM_SOURCE],
        );
    }

    async fn stop_preempted_source(&self, owner: &str, action: &str) -> bool {
        let Some(provider) = self.music_provider(owner) else { return false };
        let op = if action == "pause" { "pause" } else { "stop" };
        let res = tokio::time::timeout(
            Duration::from_secs(2),
            provider
                .runtime
                .request("music", json!({"op": op, "args": Value::Null}), Duration::from_secs(2)),
        )
        .await;
        matches!(res, Ok(Ok(_)))
    }

    /// Записать событие смены Master и разослать `volume.changed` подписчикам (`system.volume`).
    /// Повторное событие с теми же `percent`/`muted` не плодит sequence.
    pub fn publish_volume_changed(&self, percent: i64, muted: bool, origin: &str) -> u64 {
        let pct = percent.clamp(0, 100);
        let origin = if origin.trim().is_empty() { "system".to_string() } else { clean_text(origin, 64, false).unwrap_or_else(|_| "system".into()) };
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
        let pct = raw.as_f64().filter(|n| n.is_finite()).ok_or("percent: ожидается число")?;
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

    pub(crate) async fn system_source_register(&self, m: &Manifest, params: Value) -> Result<Value, String> {
        let id = parse_source_id(m, &params, false)?.unwrap_or_else(|| m.id.clone());
        let entry = SourceEntry::new(m, id.clone(), params)?;
        let snapshot = entry.snapshot();
        let (previous_active, preempted) = {
            let mut st = self.system.lock().unwrap();
            if let Some(existing) = st.sources.get(&id)
                && existing.owner != m.id
            {
                return Err(format!("источник «{id}» уже принадлежит другому плагину"));
            }
            let was_active = Self::active_source_id(&st);
            let playing = entry.playing || entry.active();
            // Повторный register того же id тем же владельцем не должен терять
            // claim/preempted существующей записи (status.claimed и source.claimed совпадают).
            let (claimed, preempted) = st
                .sources
                .get(&id)
                .map(|existing| (st.claim.as_deref() == Some(id.as_str()), existing.preempted.clone()))
                .unwrap_or((false, None));
            st.source_seq = st.source_seq.wrapping_add(1);
            let seq = st.source_seq;
            let mut entry = entry;
            entry.updated_seq = seq;
            entry.claimed = claimed;
            entry.preempted = preempted;
            st.sources.insert(id.clone(), entry);
            let mut preempted = Vec::new();
            if playing {
                let ids: Vec<String> = st
                    .sources
                    .iter()
                    .filter(|(sid, s)| {
                        *sid != &id
                            && s.active()
                            && s.owner != m.id
                            && s.preempted.as_deref() != Some("switch")
                            && (s.playing || s.paused || Some((*sid).clone()) == st.claim || was_active.as_deref() == Some(sid.as_str()))
                    })
                    .map(|(sid, _)| sid.clone())
                    .collect();
                for other in ids {
                    if st.claim.as_deref() == Some(other.as_str()) {
                        st.claim = None;
                    }
                    if let Some(prev) = st.sources.get_mut(&other) {
                        prev.preempted = Some("switch".into());
                        prev.claimed = false;
                        preempted.push((other, prev.owner.clone()));
                    }
                }
            }
            (was_active, preempted)
        };
        let _ = previous_active;
        let snapshot = self
            .system
            .lock()
            .unwrap()
            .sources
            .get(&id)
            .map(SourceEntry::snapshot)
            .unwrap_or(snapshot);
        for (old_id, old_owner) in preempted {
            let old_snapshot = {
                let st = self.system.lock().unwrap();
                Self::source_snapshot_locked(&st, &old_id)
            };
            self.apply_source_preempt_event(&old_owner, &old_id, &id, "switch", "stop");
            self.stop_preempted_source(&old_owner, "stop").await;
            self.apply_source_event("preempted", old_snapshot);
        }
        self.apply_source_event("registered", snapshot.clone());
        Ok(json!({"ok": true, "id": id, "source": snapshot}))
    }

    pub(crate) async fn system_source_update(&self, m: &Manifest, params: Value) -> Result<Value, String> {
        let id = self.resolve_source_id(m, &params)?;
        let (snapshot, became_active, preempted) = {
            let mut st = self.system.lock().unwrap();
            let (was_active, was_playing) = {
                let Some(entry) = st.sources.get_mut(&id) else {
                    return Err(format!("источник «{id}» не зарегистрирован"));
                };
                if entry.owner != m.id {
                    return Err(format!("источник «{id}» принадлежит другому плагину"));
                }
                let was = (entry.active(), entry.playing);
                entry.apply(params)?;
                if !entry.playing && entry.preempted.as_deref() == Some("switch") {
                    entry.preempted = None;
                }
                if !entry.active() && entry.preempted.is_some() {
                    entry.preempted = None;
                }
                was
            };
            let seq = st.source_seq.wrapping_add(1);
            st.source_seq = seq;
            let (became_active, active_now, owner) = {
                let entry = st.sources.get_mut(&id).unwrap();
                entry.updated_seq = seq;
                let active_now = entry.active();
                // Только переход в активность/игру, а не каждое метаданное обновление.
                let became_active = (!was_active && active_now) || (!was_playing && entry.playing);
                (became_active, active_now, entry.owner.clone())
            };
            let mut preempted = Vec::new();
            if active_now && became_active {
                let claim = st.claim.clone();
                let ids: Vec<String> = st
                    .sources
                    .iter()
                    .filter(|(sid, s)| {
                        *sid != &id
                            && s.active()
                            && s.owner != owner
                            && s.preempted.as_deref() != Some("switch")
                            && (s.playing || s.paused || Some((*sid).clone()) == claim)
                    })
                    .map(|(sid, _)| sid.clone())
                    .collect();
                for other in ids {
                    if st.claim.as_deref() == Some(other.as_str()) {
                        st.claim = None;
                    }
                    if let Some(prev) = st.sources.get_mut(&other) {
                        prev.preempted = Some("switch".into());
                        prev.claimed = false;
                        preempted.push((other, prev.owner.clone()));
                    }
                }
            }
            let snap = st.sources.get(&id).map(SourceEntry::snapshot).unwrap_or(Value::Null);
            (snap, became_active, preempted)
        };
        let _ = became_active;
        for (old_id, old_owner) in preempted {
            let old_snapshot = {
                let st = self.system.lock().unwrap();
                Self::source_snapshot_locked(&st, &old_id)
            };
            self.apply_source_preempt_event(&old_owner, &old_id, &id, "switch", "stop");
            self.stop_preempted_source(&old_owner, "stop").await;
            self.apply_source_event("preempted", old_snapshot);
        }
        self.apply_source_event("updated", snapshot.clone());
        Ok(json!({"ok": true, "id": id, "source": snapshot}))
    }

    pub(crate) async fn system_source_claim(&self, m: &Manifest, params: Value) -> Result<Value, String> {
        let id = self.resolve_source_id(m, &params)?;
        let (snapshot, old) = {
            let mut st = self.system.lock().unwrap();
            let Some(entry) = st.sources.get(&id) else {
                return Err(format!("источник «{id}» не зарегистрирован"));
            };
            if entry.owner != m.id {
                return Err(format!("источник «{id}» принадлежит другому плагину"));
            }
            let old = st
                .claim
                .as_ref()
                .filter(|c| *c != &id)
                .and_then(|c| st.sources.get(c).map(|s| (c.clone(), s.owner.clone())));
            let prev_claim = st.claim.clone().filter(|c| c != &id);
            if let Some(claim) = prev_claim
                && let Some(prev) = st.sources.get_mut(&claim)
            {
                prev.claimed = false;
                prev.preempted = Some("claim".into());
            }
            if let Some(entry) = st.sources.get_mut(&id) {
                entry.claimed = true;
            }
            st.claim = Some(id.clone());
            let seq = st.source_seq.wrapping_add(1);
            st.source_seq = seq;
            if let Some(entry) = st.sources.get_mut(&id) {
                entry.updated_seq = seq;
            }
            let snap = st.sources.get(&id).map(SourceEntry::snapshot).unwrap_or(Value::Null);
            (snap, old)
        };
        let mut preempted = Value::Null;
        if let Some((old_id, old_owner)) = old {
            preempted = json!(old_id);
            self.apply_source_preempt_event(&old_owner, &old_id, &id, "claim", "stop");
            self.stop_preempted_source(&old_owner, "stop").await;
        }
        self.apply_source_event("claimed", snapshot.clone());
        Ok(json!({"granted": true, "id": id, "source": snapshot, "preempted": preempted}))
    }

    pub(crate) async fn system_source_release(&self, m: &Manifest, params: Value) -> Result<Value, String> {
        let id = self.resolve_source_id(m, &params)?;
        let removed = {
            let mut st = self.system.lock().unwrap();
            let Some(entry) = st.sources.get(&id) else {
                return Err(format!("источник «{id}» не зарегистрирован"));
            };
            if entry.owner != m.id {
                return Err(format!("источник «{id}» принадлежит другому плагину"));
            }
            let removed = st.sources.remove(&id);
            if st.claim.as_deref() == Some(id.as_str()) {
                st.claim = None;
            }
            removed
        };
        let Some(entry) = removed else { return Err(format!("источник «{id}» не зарегистрирован")) };
        let snapshot = entry.snapshot();
        self.apply_source_event("released", snapshot.clone());
        Ok(json!({"released": true, "id": id, "source": snapshot}))
    }

    pub(crate) fn system_source_status(&self) -> Value {
        let base = self.system_status_value();
        let st = self.system.lock().unwrap();
        let active_id = Self::active_source_id(&st);
        let active = active_id.as_ref().and_then(|id| st.sources.get(id)).map(SourceEntry::snapshot);
        let claimed = st.claim.clone();
        let preempt = preempt_reason(&base);
        let casting_active = active.as_ref().is_some_and(|v| v["active"] == true);
        let local_music = base["local_music"].as_bool().unwrap_or(false);
        let priority = priority_for(&base, casting_active, local_music);
        let sources: Vec<Value> = st
            .sources
            .values()
            .map(SourceEntry::snapshot)
            .collect();
        let mut out = base;
        let obj = out.as_object_mut().unwrap();
        obj.insert("active_source".into(), active.map(Value::from).unwrap_or(Value::Null));
        obj.insert("claimed".into(), claimed.map(Value::from).unwrap_or(Value::Null));
        obj.insert("preempted".into(), preempt.map(Value::from).unwrap_or(Value::Null));
        obj.insert("priority".into(), json!(priority));
        obj.insert("sources".into(), Value::Array(sources));
        out
    }

    /// Записать событие сети (при смене IP/интерфейса) и разослать `net.changed`.
    pub fn publish_net_changed(&self, info: Value) -> bool {
        let info = crate::mdns::normalize_net_info(&info);
        let changed = {
            let mut st = self.system.lock().unwrap();
            if st.last_net.as_ref() == Some(&info) {
                false
            } else {
                st.last_net = Some(info.clone());
                true
            }
        };
        if changed {
            self.push_event("net.changed", info, &["network", PERM_MDNS]);
        }
        changed
    }

    /// Источник плагина (для Music/preemption): `None`, если он не зарегистрирован.
    #[cfg(test)]
    pub(crate) fn source_for_owner(&self, owner: &str) -> Option<Value> {
        let st = self.system.lock().unwrap();
        Self::owner_source(&st, owner).map(SourceEntry::snapshot)
    }

    pub(crate) fn source_allows_pause(&self, owner: &str) -> bool {
        let st = self.system.lock().unwrap();
        match Self::owner_source(&st, owner) {
            Some(entry) => entry.allows_pause(),
            None => true,
        }
    }

    /// Голос/звонок вытесняет активный внешний источник: пометить, уведомить плагин
    /// (`source.preempt`) и разослать `source.changed` затронутым владельцам.
    pub(crate) fn source_begin_preempt(&self, owner: &str, by: &str, action: &str) {
        let changed: Vec<(String, Value)> = {
            let mut st = self.system.lock().unwrap();
            let mut changed = Vec::new();
            for s in st.sources.values_mut().filter(|s| s.owner == owner && s.active()) {
                if s.preempted.as_deref() == Some(by) {
                    continue;
                }
                s.preempted = Some(by.to_owned());
                changed.push((s.id.clone(), s.snapshot()));
            }
            changed
        };
        for (id, snapshot) in &changed {
            self.apply_source_preempt_event(owner, id, by, by, action);
            self.apply_source_event("preempted", snapshot.clone());
        }
    }

    pub(crate) fn source_end_preempt(&self, owner: &str, by: &str) {
        let changed: Vec<Value> = {
            let mut st = self.system.lock().unwrap();
            let mut changed = Vec::new();
            for s in st.sources.values_mut().filter(|s| s.owner == owner) {
                if s.preempted.as_deref() == Some(by) {
                    s.preempted = None;
                    changed.push(s.snapshot());
                }
            }
            changed
        };
        for snapshot in changed {
            self.apply_source_event("preempt_cleared", snapshot);
        }
    }

    /// Остановка/выгрузка плагина: снять его источники и mDNS-записи, разослать события.
    pub fn cleanup_plugin(&self, id: &str) {
        let removed: Vec<SourceEntry> = {
            let mut st = self.system.lock().unwrap();
            let removed: Vec<SourceEntry> = st
                .sources
                .values()
                .filter(|s| s.owner == id)
                .cloned()
                .collect();
            st.sources.retain(|_, s| s.owner != id);
            if let Some(claim) = st.claim.as_ref()
                && removed.iter().any(|s| &s.id == claim)
            {
                st.claim = None;
            }
            removed
        };
        for entry in removed {
            let snapshot = entry.snapshot();
            self.apply_source_event("plugin_exit", snapshot);
        }
        (self.hooks.mdns_clear)(id);
    }

    pub(crate) fn mdns_advertise(&self, m: &Manifest, params: &Value) -> Result<Value, String> {
        let req = crate::mdns::AdvertiseRequest::parse(params)?;
        (self.hooks.mdns_advertise)(&m.id, req)
    }

    pub(crate) fn mdns_withdraw(&self, m: &Manifest, params: &Value) -> Result<Value, String> {
        let service = params.get("service").and_then(Value::as_str).ok_or("Нужно поле service")?;
        let instance = params.get("instance").and_then(Value::as_str).ok_or("Нужно поле instance")?;
        crate::mdns::validate_service(service)?;
        crate::mdns::validate_instance(instance)?;
        (self.hooks.mdns_withdraw)(&m.id, service, instance)
    }

    pub(crate) fn net_status(&self) -> Value {
        crate::mdns::normalize_net_info(&(self.hooks.net_status)())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plugins::Hooks;
    use std::sync::{Arc, Mutex};

    #[derive(Clone)]
    struct Mock {
        volume: Arc<Mutex<(i64, bool, bool)>>, // percent, muted, ducked
        status: Arc<Mutex<Value>>,
        mdns: Arc<Mutex<Vec<(String, String)>>>,
        net: Arc<Mutex<Value>>,
        volume_origins: Arc<Mutex<Vec<(String, String)>>>,
    }

    impl Mock {
        fn new() -> Self {
            Self {
                volume: Arc::new(Mutex::new((40, false, true))),
                status: Arc::new(Mutex::new(json!({
                    "in_call": false, "dialog": false, "house_call": false,
                    "multiroom_active": false, "timers_ringing": false, "alarm": false,
                    "local_music": false
                }))),
                mdns: Arc::new(Mutex::new(Vec::new())),
                net: Arc::new(Mutex::new(json!({
                    "iface": "wlan0", "ipv4": "192.168.2.72", "subnet": "192.168.2.0/24"
                }))),
                volume_origins: Arc::new(Mutex::new(Vec::new())),
            }
        }

        fn hooks(&self) -> Hooks {
            let volume = self.volume.clone();
            let volume_set = self.volume.clone();
            let volume_mute = self.volume.clone();
            let origins = self.volume_origins.clone();
            let origins_mute = self.volume_origins.clone();
            let status = self.status.clone();
            let mdns = self.mdns.clone();
            let mdns_withdraw_log = self.mdns.clone();
            let mdns_clear = self.mdns.clone();
            let net = self.net.clone();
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
                system_status: Box::new(move || status.lock().unwrap().clone()),
                mdns_advertise: Box::new(move |owner, req| {
                    mdns.lock().unwrap().push(("advertise".into(), format!("{owner}:{}:{}:{}", req.service, req.instance, req.port)));
                    Ok(json!({"ok": true, "service": req.service, "instance": req.instance, "port": req.port}))
                }),
                mdns_withdraw: Box::new(move |owner, service, instance| {
                    mdns_withdraw_log.lock().unwrap().push(("withdraw".into(), format!("{owner}:{service}:{instance}")));
                    Ok(json!({"ok": true, "withdrawn": true}))
                }),
                mdns_clear: Box::new(move |owner| {
                    mdns_clear.lock().unwrap().push(("clear".into(), owner.to_owned()));
                }),
                net_status: Box::new(move || net.lock().unwrap().clone()),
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

    #[test]
    fn priority_order_and_preemption_reasons_follow_spec() {
        let mut st = normalize_status(json!({}));
        assert_eq!(priority_for(&st, false, false), 0);
        st["local_music"] = json!(true);
        assert_eq!(priority_for(&st, false, true), PRIORITY_LOCAL_MUSIC);
        assert_eq!(priority_for(&st, true, true), PRIORITY_CASTING);
        st["timers_ringing"] = json!(true);
        assert_eq!(priority_for(&st, true, true), PRIORITY_TIMER);
        assert_eq!(preempt_reason(&st), Some("timer"));
        st["alarm"] = json!(true);
        assert_eq!(priority_for(&st, true, true), PRIORITY_TIMER);
        st["dialog"] = json!(true);
        assert_eq!(priority_for(&st, true, true), PRIORITY_VOICE);
        assert_eq!(preempt_reason(&st), Some("voice"));
        st["in_call"] = json!(true);
        assert_eq!(priority_for(&st, true, true), PRIORITY_CALL);
        assert_eq!(preempt_reason(&st), Some("call"));
        let normalized = normalize_status(json!({"dialog": true, "bogus": 1}));
        assert_eq!(normalized["dialog"], true);
        assert_eq!(normalized["in_call"], false);
        assert_eq!(normalized["house_call"], false);
        assert_eq!(normalized["multiroom_active"], false);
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

        // >100 и <0 обрезаются, origin доходит до хука; ответ — применённый процент.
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
        // Некорректные типы отклоняются до вызова хука.
        assert!(host.plugin_rpc(&allowed, "system.volume.set", json!({})).await.is_err());
        assert!(host.plugin_rpc(&allowed, "system.volume.set", json!({"percent": "50"})).await.is_err());
        assert!(host.plugin_rpc(&allowed, "system.volume.set", json!({"percent": null})).await.is_err());
        assert!(host.plugin_rpc(&allowed, "system.volume.mute", json!({})).await.is_err());
        assert!(host.plugin_rpc(&allowed, "system.volume.mute", json!({"muted": 1})).await.is_err());

        // mute возвращает фактическое состояние и не меняет percent.
        let res = host
            .plugin_rpc(&allowed, "system.volume.mute", json!({"muted": true, "origin": "cast-src"}))
            .await
            .unwrap();
        assert_eq!(res, json!({"muted": true}));
        let got = host.plugin_rpc(&allowed, "system.volume.get", Value::Null).await.unwrap();
        assert_eq!(got["muted"], true);
        assert_eq!(got["percent"], 38);

        // seq растёт только на реальное изменение; повтор того же состояния не плодит события.
        assert!(host.publish_volume_changed(38, true, "other") >= 1);
        let settled = host.publish_volume_changed(38, true, "other");
        assert_eq!(host.publish_volume_changed(10, false, "system"), settled + 1);
        assert_eq!(host.publish_volume_changed(10, false, "system"), settled + 1);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn source_registry_ownership_claim_release_preemption_and_cleanup() {
        let mock = Mock::new();
        let (host, dir) = host(&mock);
        let a = manifest("cast-a", 2, &[PERM_SOURCE]);
        let b = manifest("cast-b", 2, &[PERM_SOURCE]);
        let no = manifest("noperm", 2, &[]);
        assert!(host.plugin_rpc(&no, "system.source.register", json!({"kind": "dlna"})).await.is_err());
        assert!(host.plugin_rpc(&no, "system.source.status", Value::Null).await.is_err());

        // Валидация register до записи в реестр.
        for bad in [
            json!({}),
            json!({"kind": "chromecast"}),
            json!({"kind": "dlna", "id": "Bad ID"}),
            json!({"kind": "dlna", "capabilities": ["teleport"]}),
            json!({"kind": "dlna", "capabilities": "pause"}),
            json!({"kind": "dlna", "state": "flying"}),
            json!({"kind": "dlna", "position": -1}),
            json!({"kind": "dlna", "volume": 101}),
            json!({"kind": "dlna", "playing": "yes"}),
            json!({"kind": "dlna", "metadata": "bad"}),
        ] {
            assert!(host.system_source_register(&a, bad).await.is_err());
        }
        assert!(host.system_source_register(&a, json!({"kind": "dlna", "id": "dlna-1", "title": "Film", "artist": "A", "album": "B", "playing": true, "position": 10, "duration": 120, "capabilities": ["pause", "stop"], "volume": 55})).await.is_ok());

        // Другой владелец не может занять тот же id/обновить/освободить чужой источник.
        assert!(host.system_source_register(&b, json!({"kind": "airplay", "id": "dlna-1"})).await.is_err());
        assert!(host.system_source_update(&b, json!({"id": "dlna-1", "title": "x"})).await.is_err());
        assert!(host.system_source_release(&b, json!({"id": "dlna-1"})).await.is_err());

        // Второй источник при playing вытесняет первый (switch -> stop) и становится активным.
        let res = host.system_source_register(&b, json!({"kind": "airplay", "id": "airplay-1", "title": "Song", "playing": true, "duration": 200, "capabilities": ["pause", "seek"]})).await.unwrap();
        assert_eq!(res["source"]["kind"], "airplay");
        let status = host.system_source_status();
        assert_eq!(status["active_source"]["id"], "airplay-1");
        assert_eq!(status["sources"].as_array().unwrap().len(), 2);
        let old = status["sources"].as_array().unwrap().iter().find(|s| s["id"] == "dlna-1").unwrap();
        assert_eq!(old["preempted"], "switch");
        assert_eq!(status["in_call"], false);
        assert_eq!(status["dialog"], false);
        assert_eq!(status["house_call"], false);
        assert_eq!(status["multiroom_active"], false);
        assert_eq!(status["priority"], PRIORITY_CASTING);

        // Обновления: частичные, владелец проверяется, kind/id менять нельзя.
        assert!(host.system_source_update(&b, json!({"id": "airplay-1", "kind": "dlna"})).await.is_err());
        assert!(host.system_source_update(&b, json!({"id": "airplay-1", "playing": false, "paused": true, "state": "paused"})).await.is_ok());
        let status = host.system_source_status();
        let air = status["sources"].as_array().unwrap().iter().find(|s| s["id"] == "airplay-1").unwrap();
        assert_eq!(air["playing"], false);
        assert_eq!(air["paused"], true);
        assert_eq!(air["state"], "paused");
        assert_eq!(air["title"], "Song");
        assert!(host.system_source_update(&b, json!({"id": "airplay-1", "position": 50})).await.is_ok());
        assert_eq!(host.source_for_owner("cast-b").unwrap()["position"], 50.0);

        // claim захватывает эксклюзивное владение, другой claim вытесняет прежний.
        let claim_b = host.system_source_claim(&b, json!({})).await.unwrap();
        assert_eq!(claim_b["granted"], true);
        assert_eq!(host.system_source_status()["claimed"], "airplay-1");
        let claim_a = host.system_source_claim(&a, json!({"id": "dlna-1"})).await.unwrap();
        assert_eq!(claim_a["granted"], true);
        assert_eq!(claim_a["preempted"], "airplay-1");
        let status = host.system_source_status();
        assert_eq!(status["claimed"], "dlna-1");
        let air = status["sources"].as_array().unwrap().iter().find(|s| s["id"] == "airplay-1").unwrap();
        assert_eq!(air["claimed"], false);
        assert_eq!(air["preempted"], "claim");

        // release снимает источник и возвращает события синхронизации/очистки.
        let rel = host.system_source_release(&a, json!({"id": "dlna-1"})).await.unwrap();
        assert_eq!(rel["released"], true);
        assert_eq!(host.system_source_status()["claimed"], Value::Null);
        assert!(host.system_source_release(&a, json!({"id": "dlna-1"})).await.is_err());
        // Остановка плагина чистит его источники и mDNS-записи.
        host.cleanup_plugin("cast-b");
        assert!(host.source_for_owner("cast-b").is_none());
        assert_eq!(host.system_source_status()["sources"].as_array().unwrap().len(), 0);
        assert!(mock.mdns.lock().unwrap().iter().any(|(kind, owner)| kind == "clear" && owner == "cast-b"));

        // Права на mDNS/сеть.
        let mdns_ok = manifest("cast-a", 2, &[PERM_MDNS]);
        let net_ok = manifest("cast-a", 2, &["network"]);
        assert!(host.plugin_rpc(&no, "mdns.advertise", json!({"service": "_airplay._tcp", "instance": "Y", "port": 7000})).await.is_err());
        assert!(host.plugin_rpc(&no, "net.status", Value::Null).await.is_err());
        assert!(host.plugin_rpc(&mdns_ok, "mdns.advertise", json!({"service": "_bad", "instance": "Y", "port": 7000})).await.is_err());
        assert!(host.plugin_rpc(&mdns_ok, "mdns.advertise", json!({"service": "_airplay._tcp", "instance": "Y.room", "port": 7000})).await.is_err());
        assert!(host.plugin_rpc(&mdns_ok, "mdns.advertise", json!({"service": "_airplay._tcp", "instance": "Y", "port": 0})).await.is_err());
        let adv = host.plugin_rpc(&mdns_ok, "mdns.advertise", json!({"service": "_airplay._tcp", "instance": "YaJarvis", "port": 7000, "txt": {"pk": "secret"}, "host": "yajarvis"})).await.unwrap();
        assert_eq!(adv["ok"], true);
        assert!(host.plugin_rpc(&mdns_ok, "mdns.withdraw", json!({"service": "_raop._tcp", "instance": "YaJarvis"})).await.is_ok());
        assert!(host.plugin_rpc(&mdns_ok, "mdns.withdraw", json!({"service": "bad", "instance": "YaJarvis"})).await.is_err());
        let net = host.plugin_rpc(&net_ok, "net.status", Value::Null).await.unwrap();
        assert_eq!(net["ipv4"], "192.168.2.72");
        assert_eq!(net["subnet"], "192.168.2.0/24");
        assert!(host.publish_net_changed(json!({"iface": "wlan0", "ipv4": "192.168.2.72", "subnet": "192.168.2.0/24"})));
        assert!(!host.publish_net_changed(json!({"iface": "wlan0", "ipv4": "192.168.2.72", "subnet": "192.168.2.0/24"})));
        assert!(host.publish_net_changed(json!({"iface": "wlan0", "ipv4": "10.0.0.5", "subnet": "10.0.0.0/24"})));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn source_update_is_atomic_on_partial_invalid_payload() {
        let mock = Mock::new();
        let (host, dir) = host(&mock);
        let a = manifest("cast-a", 2, &[PERM_SOURCE]);
        host.system_source_register(
            &a,
            json!({"id": "src-1", "kind": "dlna", "title": "Old", "artist": "A", "playing": true, "capabilities": ["pause"], "volume": 30}),
        )
        .await
        .unwrap();
        let before = host.system_source_status();
        // Ошибка в volume/state не должна оставлять частично применённые title/album.
        assert!(host.system_source_update(&a, json!({"id": "src-1", "title": "New", "album": "X", "volume": 999})).await.is_err());
        assert_eq!(host.system_source_status()["sources"], before["sources"]);
        assert!(host.system_source_update(&a, json!({"id": "src-1", "title": "New", "state": "flying"})).await.is_err());
        assert_eq!(host.system_source_status()["sources"], before["sources"]);
        assert!(host.system_source_update(&a, json!({"id": "src-1", "title": "New", "capabilities": ["teleport"]})).await.is_err());
        assert_eq!(host.system_source_status()["sources"], before["sources"]);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn reregister_preserves_claim_and_preempted_state() {
        let mock = Mock::new();
        let (host, dir) = host(&mock);
        let a = manifest("cast-a", 2, &[PERM_SOURCE]);
        let b = manifest("cast-b", 2, &[PERM_SOURCE]);
        host.system_source_register(&a, json!({"id": "src-1", "kind": "dlna", "playing": true})).await.unwrap();
        host.system_source_claim(&a, json!({"id": "src-1"})).await.unwrap();
        let status = host.system_source_status();
        assert_eq!(status["claimed"], "src-1");
        assert_eq!(status["sources"][0]["claimed"], true);

        // Повторный register тем же владельцем сохраняет claim (status.claimed == source.claimed).
        host.system_source_register(&a, json!({"id": "src-1", "kind": "dlna", "title": "Again", "playing": true})).await.unwrap();
        let status = host.system_source_status();
        assert_eq!(status["claimed"], "src-1");
        let src = status["sources"].as_array().unwrap().iter().find(|s| s["id"] == "src-1").unwrap().clone();
        assert_eq!(src["claimed"], true);
        assert_eq!(src["title"], "Again");

        // Вытеснение другим владельцем + повторный register сохраняют preempted.
        host.system_source_register(&b, json!({"id": "b-1", "kind": "airplay", "playing": true})).await.unwrap();
        let status = host.system_source_status();
        let src = status["sources"].as_array().unwrap().iter().find(|s| s["id"] == "src-1").unwrap().clone();
        assert_eq!(src["claimed"], false);
        assert_eq!(src["preempted"], "switch");
        assert_eq!(status["claimed"], Value::Null);
        host.system_source_register(&a, json!({"id": "src-1", "kind": "dlna", "title": "Third", "playing": false, "state": "idle"})).await.unwrap();
        let status = host.system_source_status();
        let src = status["sources"].as_array().unwrap().iter().find(|s| s["id"] == "src-1").unwrap().clone();
        assert_eq!(src["claimed"], false);
        assert_eq!(src["preempted"], "switch");
        assert_eq!(src["title"], "Third");
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn source_pause_capability_defaults_and_hook_records_mdns_call() {
        let mock = Mock::new();
        let (host, dir) = host(&mock);
        let a = manifest("cast-a", 2, &[PERM_SOURCE]);
        // До регистрации пауза разрешена (совместимость со старыми музыкальными плагинами).
        assert!(host.source_allows_pause("cast-a"));
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            host.system_source_register(&a, json!({"kind": "dlna", "playing": true})).await.unwrap();
            assert!(host.source_allows_pause("cast-a"));
            host.system_source_update(&a, json!({"capabilities": ["stop"]})).await.unwrap();
            assert!(!host.source_allows_pause("cast-a"));
            host.system_source_update(&a, json!({"capabilities": ["pause", "seek"]})).await.unwrap();
            assert!(host.source_allows_pause("cast-a"));
        });
        assert!(mock.mdns.lock().unwrap().is_empty());
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn source_update_error_keeps_seq_and_pause_capability_is_deterministic() {
        let mock = Mock::new();
        let (host, dir) = host(&mock);
        let a = manifest("cast-a", 2, &[PERM_SOURCE]);
        host.system_source_register(&a, json!({"id": "a-1", "kind": "dlna", "playing": true})).await.unwrap();
        let seq = host.system.lock().unwrap().source_seq;
        // Ошибка валидации не меняет source_seq и запись.
        assert!(host.system_source_update(&a, json!({"id": "a-1", "title": "New", "volume": 999})).await.is_err());
        assert_eq!(host.system.lock().unwrap().source_seq, seq);
        assert_eq!(host.source_for_owner("cast-a").unwrap()["title"], "");
        host.system_source_update(&a, json!({"id": "a-1", "title": "ok"})).await.unwrap();
        assert_eq!(host.system.lock().unwrap().source_seq, seq + 1);

        // Два источника одного владельца: выбор для pause не зависит от лексикографического id.
        host.system_source_register(&a, json!({"id": "a-2", "kind": "airplay", "playing": true, "capabilities": ["stop"]})).await.unwrap();
        assert!(!host.source_allows_pause("cast-a"));
        host.system_source_update(&a, json!({"id": "a-1", "playing": true, "capabilities": ["pause"]})).await.unwrap();
        assert!(host.source_allows_pause("cast-a"));
        let _ = std::fs::remove_dir_all(dir);
    }
}
