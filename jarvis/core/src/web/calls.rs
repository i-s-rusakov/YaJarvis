//! Звонки по HTTP/WebSocket: внешний сервис или браузер создаёт звонок, колонка
//! звонит, после явного приёма звук идёт PCM16 mono 16 кГц в обе стороны.
//! Один звонок на колонку (общий слот с дом-звонками), лимит 10 минут, доступ из
//! домашней сети по умолчанию (`lan_only`). Аудио и имена вызывающего не пишутся
//! в логи и на диск.

use super::{App, bad, ok, reply};
use crate::call::{self, Call, CallAudio};
use crate::settings::rand_hex;
use axum::{
    body::Bytes,
    extract::{
        ConnectInfo, Path, State,
        ws::{CloseFrame, Message, Utf8Bytes, WebSocket, WebSocketUpgrade, close_code},
    },
    http::{HeaderMap, StatusCode, header},
    response::Response,
};
use serde::Deserialize;
use serde_json::{Value, json};
#[cfg(test)]
use std::sync::atomic::AtomicU64;
use std::{
    collections::HashMap,
    net::{IpAddr, SocketAddr},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering::*},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::sync::broadcast;

const RING_TIMEOUT: Duration = Duration::from_secs(30);
const LIVE_TIMEOUT: Duration = Duration::from_secs(600);
const PING_EVERY: Duration = Duration::from_secs(10);
const WS_IDLE_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_TEXT_BYTES: usize = 4096;
const MAX_CALLER_CHARS: usize = 64;
const CREATE_LIMIT: u32 = 10;
const CREATE_WINDOW: Duration = Duration::from_secs(60);
const AUTH_FAIL_LIMIT: u32 = 5;
const AUTH_BASE_DELAY: Duration = Duration::from_secs(30);
const AUTH_MAX_DELAY: Duration = Duration::from_secs(15 * 60);

#[derive(Deserialize, Default)]
struct CreateReq {
    #[serde(default)]
    caller: Option<String>,
}

#[derive(Default)]
struct Rate {
    start: Option<Instant>,
    count: u32,
}

struct Fail {
    n: u32,
    until: Option<Instant>,
}

pub struct CallServer {
    current: Mutex<Option<Arc<Active>>>,
    rates: Mutex<HashMap<IpAddr, Rate>>,
    fails: Mutex<HashMap<IpAddr, Fail>>,
    #[cfg(test)]
    mock_audio: AtomicBool,
    #[cfg(test)]
    ring_ms: AtomicU64,
    #[cfg(test)]
    live_ms: AtomicU64,
    #[cfg(test)]
    ws_idle_ms: AtomicU64,
}

struct Active {
    id: String,
    caller: Option<String>,
    call: Arc<Call>,
    created: Instant,
    created_unix: u64,
    live_at: Mutex<Option<Instant>>,
    events: broadcast::Sender<Event>,
    ws_attached: AtomicBool,
    reason: Mutex<Option<String>>,
    start_error: Mutex<Option<String>>,
    audio_out: Mutex<Option<std::sync::mpsc::Receiver<Vec<i16>>>>,
    ring_timeout: Duration,
    live_timeout: Duration,
    #[cfg(test)]
    mock_in: Mutex<Vec<i16>>,
}

#[derive(Clone)]
struct Event {
    state: &'static str,
    reason: Option<String>,
}

impl Default for CallServer {
    fn default() -> Self {
        Self::new()
    }
}

impl CallServer {
    pub(crate) fn new() -> Self {
        Self {
            current: Mutex::new(None),
            rates: Mutex::new(HashMap::new()),
            fails: Mutex::new(HashMap::new()),
            #[cfg(test)]
            mock_audio: AtomicBool::new(false),
            #[cfg(test)]
            ring_ms: AtomicU64::new(RING_TIMEOUT.as_millis() as u64),
            #[cfg(test)]
            live_ms: AtomicU64::new(LIVE_TIMEOUT.as_millis() as u64),
            #[cfg(test)]
            ws_idle_ms: AtomicU64::new(WS_IDLE_TIMEOUT.as_millis() as u64),
        }
    }

    fn ring_timeout(&self) -> Duration {
        #[cfg(test)]
        {
            Duration::from_millis(self.ring_ms.load(Relaxed))
        }
        #[cfg(not(test))]
        {
            RING_TIMEOUT
        }
    }

    fn live_timeout(&self) -> Duration {
        #[cfg(test)]
        {
            Duration::from_millis(self.live_ms.load(Relaxed))
        }
        #[cfg(not(test))]
        {
            LIVE_TIMEOUT
        }
    }

    fn ws_idle_timeout(&self) -> Duration {
        #[cfg(test)]
        {
            Duration::from_millis(self.ws_idle_ms.load(Relaxed))
        }
        #[cfg(not(test))]
        {
            WS_IDLE_TIMEOUT
        }
    }

    #[cfg(test)]
    pub(crate) fn set_ws_idle(&self, idle: Duration) {
        self.ws_idle_ms.store(idle.as_millis() as u64, Relaxed);
    }

    #[cfg(test)]
    pub(crate) fn set_mock_audio(&self, on: bool) {
        self.mock_audio.store(on, Release);
    }

    #[cfg(test)]
    pub(crate) fn set_timeouts(&self, ring: Duration, live: Duration) {
        self.ring_ms.store(ring.as_millis() as u64, Relaxed);
        self.live_ms.store(live.as_millis() as u64, Relaxed);
    }

    fn get(&self, id: &str) -> Option<Arc<Active>> {
        let current = self.current.lock().unwrap();
        current
            .as_ref()
            .filter(|a| a.id == id && a.call.phase() != call::END)
            .cloned()
    }

    fn active(&self) -> Option<Arc<Active>> {
        let current = self.current.lock().unwrap();
        current
            .as_ref()
            .filter(|a| a.call.phase() != call::END)
            .cloned()
    }

    fn contains(&self, id: &str) -> bool {
        self.current
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|a| a.id == id)
    }

    fn finish(&self, id: &str) {
        let mut current = self.current.lock().unwrap();
        if current.as_ref().is_some_and(|a| a.id == id) {
            *current = None;
        }
    }

    fn check_rate(&self, ip: IpAddr) -> Result<(), u64> {
        let mut map = self.rates.lock().unwrap();
        let now = Instant::now();
        if map.len() > 256 {
            map.retain(|_, r| {
                r.start
                    .is_some_and(|s| now.duration_since(s) < CREATE_WINDOW)
            });
        }
        let entry = map.entry(ip).or_default();
        if entry
            .start
            .is_none_or(|s| now.duration_since(s) >= CREATE_WINDOW)
        {
            entry.start = Some(now);
            entry.count = 0;
        }
        if entry.count >= CREATE_LIMIT {
            let elapsed = entry
                .start
                .map_or(CREATE_WINDOW, |s| now.duration_since(s).min(CREATE_WINDOW));
            return Err(CREATE_WINDOW.saturating_sub(elapsed).as_secs().max(1));
        }
        entry.count += 1;
        Ok(())
    }

    fn locked(&self, ip: IpAddr) -> Option<u64> {
        let mut fails = self.fails.lock().unwrap();
        let f = fails.get_mut(&ip)?;
        if let Some(until) = f.until {
            let now = Instant::now();
            if now < until {
                return Some((until - now).as_secs().max(1));
            }
            // Окно истекло, но счётчик неудач сохраняем: следующая серия ошибок
            // продолжит рост паузы, пока не будет успешной аутентификации (auth_ok).
            f.until = None;
        }
        None
    }

    fn auth_fail(&self, ip: IpAddr) {
        let mut fails = self.fails.lock().unwrap();
        let f = fails.entry(ip).or_insert(Fail { n: 0, until: None });
        f.n = f.n.saturating_add(1);
        let delay = auth_backoff_delay(f.n);
        if !delay.is_zero() {
            f.until = Some(Instant::now() + delay);
        }
    }

    fn auth_ok(&self, ip: IpAddr) {
        self.fails.lock().unwrap().remove(&ip);
    }

    pub(crate) fn snapshot(&self) -> Value {
        match self.active() {
            Some(active) => current_json(&active),
            None => json!({"active": false}),
        }
    }
}

/// Пауза после серии неудачных попыток входа: 5-я ошибка — 30 с, далее +30 с,
/// но не больше 15 минут; успешный вход сбрасывает счётчик.
fn auth_backoff_delay(failures: u32) -> Duration {
    if failures < AUTH_FAIL_LIMIT {
        return Duration::ZERO;
    }
    let steps = u64::from(failures - (AUTH_FAIL_LIMIT - 1));
    Duration::from_secs(
        AUTH_BASE_DELAY
            .as_secs()
            .saturating_mul(steps)
            .min(AUTH_MAX_DELAY.as_secs()),
    )
}

fn locked_reply(wait: u64) -> Response {
    reply(
        StatusCode::TOO_MANY_REQUESTS,
        json!({"error": format!("Слишком много неудачных попыток. Подождите {wait} с")}),
    )
}

fn auth_or_bearer(app: &App, headers: &HeaderMap, ip: IpAddr) -> Result<bool, Response> {
    if let Some(wait) = app.calls.locked(ip) {
        return Err(locked_reply(wait));
    }
    if crate::web::auth::valid_calls_bearer(app, headers) {
        app.calls.auth_ok(ip);
        return Ok(true);
    }
    if !app.store.with(|s| s.password_hash.is_empty()) && crate::web::auth::logged_in_any(app, headers)
    {
        app.calls.auth_ok(ip);
        return Ok(false);
    }
    app.calls.auth_fail(ip);
    Err(reply(
        StatusCode::UNAUTHORIZED,
        json!({"error": "Нужен вход в панель или токен звонков"}),
    ))
}

fn require_session(
    app: &App,
    headers: &HeaderMap,
    ip: IpAddr,
    bearer_message: &str,
) -> Result<(), Response> {
    if let Some(wait) = app.calls.locked(ip) {
        return Err(locked_reply(wait));
    }
    let session = !app.store.with(|s| s.password_hash.is_empty())
        && crate::web::auth::logged_in_any(app, headers);
    if session {
        app.calls.auth_ok(ip);
        return Ok(());
    }
    if crate::web::auth::valid_calls_bearer(app, headers) {
        return Err(reply(
            StatusCode::FORBIDDEN,
            json!({"error": bearer_message}),
        ));
    }
    app.calls.auth_fail(ip);
    Err(reply(
        StatusCode::UNAUTHORIZED,
        json!({"error": "Нужен вход в панель"}),
    ))
}

fn mock_audio(app: &App) -> bool {
    #[cfg(test)]
    {
        app.calls.mock_audio.load(Acquire)
    }
    #[cfg(not(test))]
    {
        let _ = app;
        false
    }
}

fn state_name(phase: u8) -> &'static str {
    match phase {
        call::LIVE => "live",
        call::END => "ended",
        _ => "ringing",
    }
}

fn current_json(active: &Active) -> Value {
    let phase = active.call.phase();
    let state = state_name(phase);
    let elapsed = active.created.elapsed().as_secs();
    let remaining = match state {
        "ringing" => active.ring_timeout.as_secs().saturating_sub(elapsed),
        "live" => {
            let live = active
                .live_at
                .lock()
                .unwrap()
                .map_or(0, |t| t.elapsed().as_secs());
            active.live_timeout.as_secs().saturating_sub(live)
        }
        _ => 0,
    };
    let mut v = json!({
        "active": state != "ended",
        "id": active.id,
        "state": state,
        "started_at": active.created_unix,
        "elapsed_s": elapsed,
        "remaining_s": remaining,
    });
    if let Some(caller) = &active.caller {
        v["caller"] = json!(caller);
    }
    v
}

fn state_json(id: &str, state: &str, reason: Option<&str>) -> String {
    let mut v = json!({"type": "state", "id": id, "state": state});
    if let Some(reason) = reason {
        v["reason"] = json!(reason);
    }
    v.to_string()
}

fn error_json(code: &str, message: &str) -> String {
    json!({"type": "error", "code": code, "message": message}).to_string()
}

fn emit(active: &Active, state: &'static str, reason: Option<String>) {
    let _ = active.events.send(Event { state, reason });
}

fn set_reason(active: &Active, reason: &str) {
    *active.reason.lock().unwrap() = Some(reason.to_string());
}

fn set_reason_if_none(active: &Active, reason: &str) {
    let mut current = active.reason.lock().unwrap();
    if current.is_none() {
        *current = Some(reason.to_string());
    }
}

/// Heartbeat/idle-timeout: фиксируем причину и завершаем звонок во всех фазах.
fn mark_ws_timeout(active: &Active) {
    set_reason_if_none(active, "ws_timeout");
    if active.call.phase() != call::END {
        active.call.phase.store(call::END, Release);
    }
}

fn normalize_host(host: &str, default_port: &str) -> String {
    let host = host.trim().to_ascii_lowercase();
    if let Some(stripped) = host.strip_suffix(default_port) {
        stripped.to_string()
    } else {
        host
    }
}

fn same_origin(headers: &HeaderMap) -> bool {
    let Some(origin) = headers.get(header::ORIGIN).and_then(|v| v.to_str().ok()) else {
        return false;
    };
    let Some(host) = headers.get(header::HOST).and_then(|v| v.to_str().ok()) else {
        return false;
    };
    let (scheme, rest) = if let Some(rest) = origin.strip_prefix("http://") {
        ("http", rest)
    } else if let Some(rest) = origin.strip_prefix("https://") {
        ("https", rest)
    } else {
        return false;
    };
    let authority = rest.split('/').next().unwrap_or("");
    let default_port = if scheme == "https" { ":443" } else { ":80" };
    normalize_host(authority, default_port) == normalize_host(host, default_port)
}

fn parse_caller(raw: Option<String>) -> Result<Option<String>, Response> {
    let Some(raw) = raw else { return Ok(None) };
    let caller = raw.trim();
    if caller.is_empty() {
        return Ok(None);
    }
    if caller.chars().count() > MAX_CALLER_CHARS {
        return Err(bad(format!(
            "Имя вызывающего — до {MAX_CALLER_CHARS} символов"
        )));
    }
    if caller.chars().any(char::is_control) {
        return Err(bad("Некорректное имя вызывающего"));
    }
    Ok(Some(caller.to_string()))
}

pub async fn create(
    State(app): State<App>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if let Err(response) = auth_or_bearer(&app, &headers, peer.ip()) {
        return response;
    }
    if let Err(wait) = app.calls.check_rate(peer.ip()) {
        return reply(
            StatusCode::TOO_MANY_REQUESTS,
            json!({"error": format!("Слишком много попыток создать звонок. Подождите {wait} с")}),
        );
    }
    if body.len() > 4096 {
        return bad("Тело запроса больше 4096 байт");
    }
    let req: CreateReq = if body.is_empty() {
        CreateReq::default()
    } else {
        match serde_json::from_slice(&body) {
            Ok(req) => req,
            Err(_) => return bad("Некорректный JSON"),
        }
    };
    let caller = match parse_caller(req.caller) {
        Ok(caller) => caller,
        Err(response) => return response,
    };
    // Автоприём — только из настройки колонки: внешний клиент не может включить прослушивание комнаты.
    let auto_accept = app.store.with(|s| s.calls_auto_accept);
    if call::in_call() {
        return reply(
            StatusCode::CONFLICT,
            json!({"error": "На колонке уже идёт звонок"}),
        );
    }
    if call::busy(&app) {
        return reply(
            StatusCode::CONFLICT,
            json!({"error": "Колонка занята или включён режим «Не беспокоить»"}),
        );
    }
    if !mock_audio(&app) && !app.engine.mic.online() {
        return reply(
            StatusCode::SERVICE_UNAVAILABLE,
            json!({"error": "Микрофон колонки не на связи"}),
        );
    }
    let id = rand_hex(16);
    let display_name = caller.clone().unwrap_or_else(|| "Браузер".to_string());
    let (active, line, expires_in) = {
        let mut current = app.calls.current.lock().unwrap();
        if current.is_some() {
            return reply(
                StatusCode::CONFLICT,
                json!({"error": "На колонке уже идёт звонок"}),
            );
        }
        let Some(line) = call::Line::take(&display_name, call::RING) else {
            return reply(
                StatusCode::CONFLICT,
                json!({"error": "На колонке уже идёт звонок"}),
            );
        };
        let (events, _) = broadcast::channel(32);
        let created_unix = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        let active = Arc::new(Active {
            id: id.clone(),
            caller: caller.clone(),
            call: line.0.clone(),
            created: Instant::now(),
            created_unix,
            live_at: Mutex::new(None),
            events,
            ws_attached: AtomicBool::new(false),
            reason: Mutex::new(None),
            start_error: Mutex::new(None),
            audio_out: Mutex::new(None),
            ring_timeout: app.calls.ring_timeout(),
            live_timeout: app.calls.live_timeout(),
            #[cfg(test)]
            mock_in: Mutex::new(Vec::new()),
        });
        *current = Some(active.clone());
        let expires_in = active.ring_timeout.as_secs();
        (active, line, expires_in)
    };
    log::info!("Звонок API: создан");
    tokio::spawn(run_call(app.clone(), active.clone(), line, auto_accept));
    let mut state = "ringing";
    let mut expires_in = expires_in;
    if auto_accept {
        // Автоприём мог сразу перевести звонок в LIVE (или завершить при ошибке
        // аудио): отдаём фактическое состояние, чтобы панель не показывала
        // кнопку «Принять» для уже идущего разговора.
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            match active.call.phase() {
                call::LIVE => {
                    state = "live";
                    expires_in = active.live_timeout.as_secs();
                    break;
                }
                call::END => {
                    let message = active
                        .start_error
                        .lock()
                        .unwrap()
                        .clone()
                        .unwrap_or_else(|| "Не удалось начать звонок".to_string());
                    return reply(StatusCode::SERVICE_UNAVAILABLE, json!({"error": message}));
                }
                _ if Instant::now() >= deadline => {
                    set_reason_if_none(&active, "audio_timeout");
                    active.call.phase.store(call::END, Release);
                    return reply(
                        StatusCode::SERVICE_UNAVAILABLE,
                        json!({"error": "Не удалось начать звонок"}),
                    );
                }
                _ => {}
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
    reply(
        StatusCode::CREATED,
        json!({
            "id": id,
            "state": state,
            "ws_url": format!("/api/calls/{id}/ws"),
            "expires_in": expires_in,
            "auto_accept": auto_accept,
        }),
    )
}

pub async fn current(
    State(app): State<App>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) = auth_or_bearer(&app, &headers, peer.ip()) {
        return response;
    }
    reply(StatusCode::OK, app.calls.snapshot())
}

pub async fn accept(
    State(app): State<App>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) = require_session(
        &app,
        &headers,
        peer.ip(),
        "Принять звонок можно только в панели",
    ) {
        return response;
    }
    let Some(active) = app.calls.get(&id) else {
        return reply(
            StatusCode::NOT_FOUND,
            json!({"error": "Звонок не найден или завершён"}),
        );
    };
    if call::busy_voice(&app) {
        return reply(
            StatusCode::CONFLICT,
            json!({"error": "Колонка занята или включён режим «Не беспокоить»"}),
        );
    }
    if active
        .call
        .phase
        .compare_exchange(call::RING, call::ACCEPT, AcqRel, Acquire)
        .is_err()
    {
        return reply(
            StatusCode::CONFLICT,
            json!({"error": "Нет входящего звонка: он уже принят или завершён"}),
        );
    }
    let start = Instant::now();
    loop {
        match active.call.phase() {
            call::LIVE => {
                return reply(
                    StatusCode::OK,
                    json!({"ok": true, "id": id, "state": "live"}),
                );
            }
            call::END => {
                let message = active
                    .start_error
                    .lock()
                    .unwrap()
                    .clone()
                    .unwrap_or_else(|| "Не удалось начать звонок".to_string());
                return reply(StatusCode::SERVICE_UNAVAILABLE, json!({"error": message}));
            }
            _ => {}
        }
        if start.elapsed() >= Duration::from_secs(3) {
            set_reason_if_none(&active, "audio_timeout");
            active.call.phase.store(call::END, Release);
            return reply(
                StatusCode::SERVICE_UNAVAILABLE,
                json!({"error": "Не удалось начать звонок"}),
            );
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

pub async fn end(
    State(app): State<App>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) = auth_or_bearer(&app, &headers, peer.ip()) {
        return response;
    }
    let Some(active) = app.calls.get(&id) else {
        return reply(
            StatusCode::NOT_FOUND,
            json!({"error": "Звонок не найден или завершён"}),
        );
    };
    set_reason(&active, "ended");
    active.call.phase.store(call::END, Release);
    for _ in 0..100 {
        if !app.calls.contains(&id) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    reply(
        StatusCode::OK,
        json!({"ok": true, "id": id, "state": "ended"}),
    )
}

pub async fn ws(
    State(app): State<App>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    Path(id): Path<String>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Response {
    if app.store.with(|s| s.lan_only) && !super::local_ip(peer.ip()) {
        return reply(
            StatusCode::FORBIDDEN,
            json!({"error": "Доступ только из домашней сети"}),
        );
    }
    if let Some(wait) = app.calls.locked(peer.ip()) {
        return locked_reply(wait);
    }
    let bearer = crate::web::auth::valid_calls_bearer(&app, &headers);
    let session = !app.store.with(|s| s.password_hash.is_empty())
        && crate::web::auth::logged_in_any(&app, &headers);
    if bearer {
        app.calls.auth_ok(peer.ip());
    } else if session {
        if !same_origin(&headers) {
            app.calls.auth_fail(peer.ip());
            return reply(
                StatusCode::FORBIDDEN,
                json!({"error": "Запрос с чужого источника"}),
            );
        }
        app.calls.auth_ok(peer.ip());
    } else {
        app.calls.auth_fail(peer.ip());
        return reply(
            StatusCode::UNAUTHORIZED,
            json!({"error": "Нужен вход в панель или токен звонков"}),
        );
    }
    let Some(active) = app.calls.get(&id) else {
        return reply(
            StatusCode::NOT_FOUND,
            json!({"error": "Звонок не найден или завершён"}),
        );
    };
    if active
        .ws_attached
        .compare_exchange(false, true, AcqRel, Acquire)
        .is_err()
    {
        return reply(
            StatusCode::CONFLICT,
            json!({"error": "К этому звонку уже подключён клиент"}),
        );
    }
    let flag = WsFlag(active.clone());
    let active_for_task = active;
    ws.max_message_size(64 * 1024)
        .max_frame_size(64 * 1024)
        .on_upgrade(move |socket| handle_ws(app, active_for_task, flag, socket))
}

/// Снимает флаг подключённого WS и завершает разговор, если клиент пропал.
struct WsFlag(Arc<Active>);

impl Drop for WsFlag {
    fn drop(&mut self) {
        self.0.ws_attached.store(false, Release);
        if matches!(self.0.call.phase(), call::LIVE | call::ACCEPT) {
            set_reason_if_none(&self.0, "ws_closed");
            self.0.call.phase.store(call::END, Release);
        }
    }
}

async fn queue_text(tx: &tokio::sync::mpsc::Sender<Message>, text: String) -> Result<(), ()> {
    let msg = Message::Text(Utf8Bytes::from(text));
    match tokio::time::timeout(Duration::from_millis(200), tx.send(msg)).await {
        Ok(Ok(())) => Ok(()),
        _ => Err(()),
    }
}

async fn send_error(tx: &tokio::sync::mpsc::Sender<Message>, code: &str, message: &str) {
    let _ = queue_text(tx, error_json(code, message)).await;
}

fn deliver_pcm(app: &App, _active: &Active, samples: &[i16], dropped: &mut u64) {
    #[cfg(test)]
    if mock_audio(app) {
        const CAP: usize = 16_000 * 30;
        let mut buf = _active.mock_in.lock().unwrap();
        if buf.len() + samples.len() <= CAP {
            buf.extend_from_slice(samples);
        } else {
            *dropped += samples.len() as u64;
        }
        return;
    }
    if app.engine.player.write_live(samples).is_err() {
        *dropped += samples.len() as u64;
    }
}

async fn handle_ws(app: App, active: Arc<Active>, flag: WsFlag, socket: WebSocket) {
    use futures_util::{SinkExt, StreamExt};
    use tokio::sync::mpsc::error::TrySendError;
    use tokio::time::MissedTickBehavior;

    let _flag = flag;
    let (mut sink, mut stream) = socket.split();
    // Отдельный писатель с ограниченной очередью: медленный клиент не тормозит чтение
    // и не копит память — лишние аудиокадры отбрасываются.
    let (out_tx, mut out_rx) = tokio::sync::mpsc::channel::<Message>(32);
    let mut writer = tokio::spawn(async move {
        while let Some(msg) = out_rx.recv().await {
            let is_close = matches!(msg, Message::Close(_));
            if sink.send(msg).await.is_err() || is_close {
                break;
            }
        }
    });

    let mut events = active.events.subscribe();
    let mut audio_rx: Option<std::sync::mpsc::Receiver<Vec<i16>>> = None;
    let mut aggregator = crate::call::PcmAggregator::new();
    let mut ping = tokio::time::interval(PING_EVERY);
    ping.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut poll = tokio::time::interval(Duration::from_millis(10));
    poll.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut last_seen = Instant::now();
    let idle_timeout = app.calls.ws_idle_timeout();
    let mut incoming_dropped = 0u64;
    let mut outgoing_dropped = 0u64;
    let mut close: Option<(u16, &'static str)> = None;
    let mut ended_sent = false;

    let phase = active.call.phase();
    let state = state_name(phase);
    let reason = active.reason.lock().unwrap().clone();
    if queue_text(&out_tx, state_json(&active.id, state, reason.as_deref()))
        .await
        .is_err()
    {
        close = Some((close_code::AWAY, ""));
    }
    if state == "ended" {
        ended_sent = true;
        if close.is_none() {
            close = Some((close_code::NORMAL, ""));
        }
    }

    while close.is_none() {
        tokio::select! {
            biased;
            event = events.recv() => {
                match event {
                    Ok(event) => {
                        if queue_text(&out_tx, state_json(&active.id, event.state, event.reason.as_deref())).await.is_err() {
                            close = Some((close_code::AWAY, ""));
                            break;
                        }
                        if event.state == "ended" {
                            ended_sent = true;
                            close = Some((close_code::NORMAL, ""));
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        let state = state_name(active.call.phase());
                        let reason = active.reason.lock().unwrap().clone();
                        if queue_text(&out_tx, state_json(&active.id, state, reason.as_deref())).await.is_err() {
                            close = Some((close_code::AWAY, ""));
                            break;
                        }
                        if state == "ended" {
                            ended_sent = true;
                            close = Some((close_code::NORMAL, ""));
                        }
                    }
                    Err(broadcast::error::RecvError::Closed) => {
                        close = Some((close_code::NORMAL, ""));
                    }
                }
            }
            incoming = stream.next() => {
                match incoming {
                    Some(Ok(Message::Binary(bytes))) => {
                        last_seen = Instant::now();
                        match crate::call::pcm_bytes_to_samples(&bytes) {
                            Ok(samples) => {
                                if active.call.phase() == call::LIVE && !samples.is_empty() {
                                    deliver_pcm(&app, &active, &samples, &mut incoming_dropped);
                                }
                            }
                            Err(message) => {
                                send_error(&out_tx, "bad_frame", message).await;
                                let oversized = bytes.len() > crate::call::MAX_FRAME_BYTES;
                                close = Some((
                                    if oversized { close_code::SIZE } else { close_code::UNSUPPORTED },
                                    if oversized { "pcm frame too large" } else { "bad pcm frame" },
                                ));
                            }
                        }
                    }
                    Some(Ok(Message::Text(text))) => {
                        last_seen = Instant::now();
                        if text.len() > MAX_TEXT_BYTES {
                            send_error(&out_tx, "text_too_large", "Текстовый кадр больше 4096 байт").await;
                            close = Some((close_code::SIZE, "text too large"));
                        } else if serde_json::from_str::<Value>(&text).is_err() {
                            send_error(&out_tx, "bad_json", "Некорректный JSON").await;
                        }
                        // type=ping и неизвестные поля/типы игнорируются
                    }
                    Some(Ok(Message::Ping(payload))) => {
                        last_seen = Instant::now();
                        match out_tx.try_send(Message::Pong(payload)) {
                            Ok(()) => {}
                            Err(TrySendError::Full(_)) => outgoing_dropped += 1,
                            Err(TrySendError::Closed(_)) => close = Some((close_code::AWAY, "")),
                        }
                    }
                    Some(Ok(Message::Pong(_))) => {
                        last_seen = Instant::now();
                    }
                    Some(Ok(Message::Close(_))) => {
                        close = Some((close_code::NORMAL, ""));
                    }
                    Some(Err(_)) => {
                        close = Some((close_code::ERROR, "ws error"));
                    }
                    None => {
                        close = Some((close_code::NORMAL, ""));
                    }
                }
            }
            _ = poll.tick() => {
                let phase = active.call.phase();
                if phase == call::END && !ended_sent {
                    let reason = active.reason.lock().unwrap().clone();
                    let _ = queue_text(&out_tx, state_json(&active.id, "ended", reason.as_deref())).await;
                    close = Some((close_code::NORMAL, ""));
                    break;
                }
                if phase == call::LIVE {
                    if audio_rx.is_none() {
                        audio_rx = active.audio_out.lock().unwrap().take();
                    }
                    if let Some(rx) = audio_rx.as_ref() {
                        let muted = app.engine.mic.is_muted();
                        loop {
                            match rx.try_recv() {
                                Ok(frame) => {
                                    if frame.is_empty() || muted {
                                        continue;
                                    }
                                    aggregator.push(&frame);
                                }
                                Err(std::sync::mpsc::TryRecvError::Empty) => break,
                                Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                                    audio_rx = None;
                                    break;
                                }
                            }
                        }
                        while let Some(frame) = aggregator.next_frame() {
                            match out_tx.try_send(Message::Binary(frame.to_vec().into())) {
                                Ok(()) => {}
                                Err(TrySendError::Full(_)) => outgoing_dropped += 1,
                                Err(TrySendError::Closed(_)) => {
                                    close = Some((close_code::AWAY, ""));
                                    break;
                                }
                            }
                        }
                    }
                }
                if last_seen.elapsed() > idle_timeout && close.is_none() {
                    send_error(&out_tx, "timeout", "Нет ответа на проверку связи").await;
                    close = Some((close_code::AWAY, "heartbeat timeout"));
                    mark_ws_timeout(&active);
                }
            }
            _ = ping.tick() => {
                match out_tx.try_send(Message::Ping(Vec::new().into())) {
                    Ok(()) => {}
                    Err(TrySendError::Full(_)) => outgoing_dropped += 1,
                    Err(TrySendError::Closed(_)) => {
                        close = Some((close_code::AWAY, ""));
                    }
                }
                if last_seen.elapsed() > idle_timeout && close.is_none() {
                    send_error(&out_tx, "timeout", "Нет ответа на проверку связи").await;
                    close = Some((close_code::AWAY, "heartbeat timeout"));
                    mark_ws_timeout(&active);
                }
            }
        }
    }

    if let Some((code, reason)) = close {
        let frame = Message::Close(Some(CloseFrame {
            code,
            reason: Utf8Bytes::from(reason),
        }));
        let _ = tokio::time::timeout(Duration::from_millis(300), out_tx.send(frame)).await;
    }
    drop(out_tx);
    if tokio::time::timeout(Duration::from_millis(800), &mut writer)
        .await
        .is_err()
    {
        writer.abort();
    }
    log::info!(
        "Звонок API: поток закрыт (кадров отправлено {}, отброшено отсчётов {}, входящих отброшено {}, исходящих кадров отброшено {})",
        aggregator.sent_frames,
        aggregator.dropped_samples,
        incoming_dropped,
        outgoing_dropped
    );
}

async fn run_call(app: App, active: Arc<Active>, line: call::Line, auto_accept: bool) {
    let mock = mock_audio(&app);
    let call = active.call.clone();
    let guard = RunGuard {
        app: app.clone(),
        active: active.clone(),
        line: Some(line),
    };
    if auto_accept {
        let _ = call
            .phase
            .compare_exchange(call::RING, call::ACCEPT, AcqRel, Acquire);
    }
    if !mock {
        app.engine.leds.set(crate::led::Mode::Alarm);
    }
    let ring_start = Instant::now();
    let mut next_ring = Instant::now();
    let mut live_audio: Option<CallAudio> = None;

    loop {
        let phase = call.phase();
        if phase == call::END {
            break;
        }
        if phase == call::ACCEPT {
            match begin_live(&app, &active, mock) {
                Ok(audio) => {
                    if call
                        .phase
                        .compare_exchange(call::ACCEPT, call::LIVE, AcqRel, Acquire)
                        .is_err()
                    {
                        drop(audio);
                        break;
                    }
                    *active.live_at.lock().unwrap() = Some(Instant::now());
                    live_audio = audio;
                    emit(&active, "live", None);
                    log::info!("Звонок API: разговор начат");
                    run_live(&app, &active, &call, mock).await;
                    break;
                }
                Err(err) => {
                    *active.start_error.lock().unwrap() = Some(err.message.clone());
                    set_reason_if_none(&active, err.reason);
                    log::warn!("Звонок API: не удалось начать разговор ({})", err.reason);
                    break;
                }
            }
        }
        if phase == call::CONFIRM {
            tokio::time::sleep(Duration::from_millis(15)).await;
            continue;
        }
        if phase == call::WAIT {
            set_reason_if_none(&active, "ended");
            break;
        }
        if ring_start.elapsed() >= active.ring_timeout {
            set_reason_if_none(&active, "ring_timeout");
            break;
        }
        if mock {
            tokio::time::sleep(Duration::from_millis(10)).await;
        } else if Instant::now() >= next_ring {
            if call::busy_voice(&app) {
                set_reason_if_none(&active, "busy");
                break;
            }
            if !call.listening.load(Acquire)
                && let Some(line) = guard.line.as_ref()
            {
                call::chime(&app, line, call::RINGTONE).await;
            }
            next_ring = Instant::now() + Duration::from_millis(3100);
        } else {
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    }
    drop(live_audio);
    // RunGuard снимает слот, плеер, микрофон и подсветку, уведомляет WS.
    drop(guard);
}

struct RunGuard {
    app: App,
    active: Arc<Active>,
    line: Option<call::Line>,
}

impl Drop for RunGuard {
    fn drop(&mut self) {
        let reason = self
            .active
            .reason
            .lock()
            .unwrap()
            .take()
            .unwrap_or_else(|| "ended".to_string());
        self.active.call.phase.store(call::END, Release);
        emit(&self.active, "ended", Some(reason.clone()));
        self.line.take();
        self.app.calls.finish(&self.active.id);
        log::info!("Звонок API: завершён ({reason})");
    }
}

struct StartError {
    reason: &'static str,
    message: String,
}

fn begin_live(app: &App, active: &Active, mock: bool) -> Result<Option<CallAudio>, StartError> {
    if call::busy_voice(app) {
        return Err(StartError {
            reason: "busy",
            message: "Колонка занята или включён режим «Не беспокоить»".to_string(),
        });
    }
    if mock {
        let (tx, rx) = std::sync::mpsc::sync_channel::<Vec<i16>>(24);
        *active.audio_out.lock().unwrap() = Some(rx);
        let call = active.call.clone();
        tokio::spawn(async move {
            let mut seq: i16 = 0;
            while call.phase() == call::LIVE {
                let frame: Vec<i16> = (0..160).map(|i| seq.wrapping_add(i as i16)).collect();
                seq = seq.wrapping_add(160);
                if tx
                    .try_send(frame)
                    .is_err_and(|e| matches!(e, std::sync::mpsc::TrySendError::Disconnected(_)))
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        });
        return Ok(None);
    }
    if !app.engine.mic.online() {
        return Err(StartError {
            reason: "no_mic",
            message: "Микрофон колонки не на связи".to_string(),
        });
    }
    app.engine.player.start(16000).map_err(|err| {
        log::warn!("Звонок API: плеер не запустился: {err}");
        StartError {
            reason: "audio",
            message: "Не удалось запустить воспроизведение".to_string(),
        }
    })?;
    app.engine.player.set_boost(1.25);
    app.engine.leds.set(crate::led::Mode::Listening);
    let (sub, mic_rx) = app.engine.mic.subscribe(12);
    let audio = CallAudio(app.clone(), sub);
    let rx = call::call_voice(app.clone(), mic_rx);
    *active.audio_out.lock().unwrap() = Some(rx);
    Ok(Some(audio))
}

async fn run_live(app: &App, active: &Active, call: &Arc<Call>, mock: bool) {
    let started = Instant::now();
    loop {
        if call.phase() != call::LIVE {
            break;
        }
        if started.elapsed() >= active.live_timeout {
            set_reason_if_none(active, "live_timeout");
            break;
        }
        if app.timers.is_ringing() {
            set_reason_if_none(active, "timer");
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    if !mock {
        app.engine.player.interrupt_now();
        if !app.timers.is_ringing() {
            app.engine.leds.set(crate::led::Mode::Off);
        }
    }
    log::info!("Звонок API: разговор завершён");
}

pub async fn rotate_token(
    State(app): State<App>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) = require_session(
        &app,
        &headers,
        peer.ip(),
        "Токен звонков меняет только панель",
    ) {
        return response;
    }
    let token = rand_hex(32);
    let tail = super::state::mask(&token);
    match app.store.update(|s| -> Result<(), std::io::Error> {
        s.calls_token = token.clone();
        Ok(())
    }) {
        Ok(()) => {
            log::info!("Звонок API: токен обновлён");
            reply(
                StatusCode::OK,
                json!({"ok": true, "token": token, "tail": tail}),
            )
        }
        Err(err) => bad(err.to_string()),
    }
}

pub async fn clear_token(
    State(app): State<App>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) = require_session(
        &app,
        &headers,
        peer.ip(),
        "Токен звонков меняет только панель",
    ) {
        return response;
    }
    match app.store.update(|s| -> Result<(), std::io::Error> {
        s.calls_token.clear();
        Ok(())
    }) {
        Ok(()) => {
            log::info!("Звонок API: токен удалён");
            ok()
        }
        Err(err) => bad(err.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        audio::{Mic, Player, RawMicBuf},
        bio::BioStore,
        engine::Engine,
        journal::Journal,
        led::Leds,
        music::Music,
        plugins::{Hooks, Host},
        settings::{Store, default_led},
        timers::Timers,
        tools::Tools,
        vpn::Proxy,
        wake::Listener,
    };
    use axum::Router;
    use futures_util::{SinkExt, StreamExt};
    use std::sync::OnceLock;
    use tokio::sync::Mutex as AsyncMutex;
    use tokio_tungstenite::tungstenite::Message as WsMessage;

    static TEST_LOCK: OnceLock<AsyncMutex<()>> = OnceLock::new();

    struct TestServer {
        app: App,
        dir: std::path::PathBuf,
        base: String,
        port: u16,
        client: reqwest::Client,
        join: tokio::task::JoinHandle<()>,
    }

    async fn test_app() -> TestServer {
        let dir = std::env::temp_dir().join(format!("jarvis-calls-{}", rand_hex(6)));
        std::fs::create_dir_all(&dir).unwrap();
        let store = Store::open(dir.join("settings.json")).unwrap();
        let hash = bcrypt::hash("secret1", 4).unwrap();
        store
            .update(|s| -> std::io::Result<()> {
                s.password_hash = hash;
                s.calls_token = "calls-secret-token-1234567890".into();
                s.calls_auto_accept = false;
                Ok(())
            })
            .unwrap();
        let host = Host::new(dir.clone(), Hooks::default());
        let proxy = Proxy::new(store.clone());
        let mic = Mic::new(dir.join("mic.sock"), Box::new(|| 0));
        let player = Player::new(std::path::Path::new(""), Box::new(|| 40), Box::new(|| 1.0));
        let leds = Leds::new(Box::new(default_led));
        let journal = Arc::new(Journal::default());
        let tools = Arc::new(Tools::new(host.clone(), store.clone()));
        let (listener, _) = Listener::new(&dir, &store, false);
        let music = Arc::new(Music::default());
        let timers = Timers::open(dir.join("timers.json"));
        let bio = Arc::new(BioStore::open(&dir));
        let raw_mic = RawMicBuf::new(16000 * 3);
        let engine = Engine::new(
            tokio::runtime::Handle::current(),
            store.clone(),
            host.clone(),
            proxy.clone(),
            mic,
            player,
            leds,
            journal,
            tools,
            listener,
            dir.clone(),
            music,
            timers.clone(),
            bio.clone(),
            raw_mic,
        );
        let app = super::super::Web::new(store, host, proxy, dir.clone(), engine, timers, bio);
        app.calls.set_mock_audio(true);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let base = format!("http://127.0.0.1:{port}");
        let router: Router = super::super::router(app.clone());
        let join = tokio::spawn(async move {
            let _ = axum::serve(
                listener,
                router.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .await;
        });
        TestServer {
            app,
            dir,
            base,
            port,
            client: reqwest::Client::builder().no_proxy().build().unwrap(),
            join,
        }
    }

    async fn login(server: &TestServer) -> String {
        let response = server
            .client
            .post(format!("{}/api/login", server.base))
            .header("X-Jarvis", "1")
            .json(&json!({"password": "secret1"}))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::OK);
        let cookie = response
            .headers()
            .get("set-cookie")
            .unwrap()
            .to_str()
            .unwrap()
            .split(';')
            .next()
            .unwrap()
            .to_string();
        cookie
    }

    fn bearer() -> &'static str {
        "calls-secret-token-1234567890"
    }

    async fn create_call(server: &TestServer, body: Value) -> reqwest::Response {
        server
            .client
            .post(format!("{}/api/calls", server.base))
            .bearer_auth(bearer())
            .json(&body)
            .send()
            .await
            .unwrap()
    }

    async fn create_ws(
        server: &TestServer,
        id: &str,
        cookie: Option<&str>,
        origin: Option<&str>,
        bearer_auth: bool,
    ) -> Result<
        tokio_tungstenite::WebSocketStream<
            tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
        >,
        String,
    > {
        use tokio_tungstenite::tungstenite::client::IntoClientRequest;
        let url = format!("ws://127.0.0.1:{}/api/calls/{id}/ws", server.port);
        let mut request = url.into_client_request().unwrap();
        if bearer_auth {
            request.headers_mut().insert(
                "Authorization",
                format!("Bearer {}", bearer()).parse().unwrap(),
            );
        }
        if let Some(cookie) = cookie {
            request
                .headers_mut()
                .insert("Cookie", cookie.parse().unwrap());
        }
        if let Some(origin) = origin {
            request
                .headers_mut()
                .insert("Origin", origin.parse().unwrap());
        }
        match tokio_tungstenite::connect_async(request).await {
            Ok((ws, _)) => Ok(ws),
            Err(err) => Err(err.to_string()),
        }
    }

    async fn wait_for<F: Fn() -> bool>(check: F) {
        for _ in 0..300 {
            if check() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("condition was not met in time");
    }

    #[tokio::test]
    async fn auth_x_jarvis_bearer_and_lan_boundaries() {
        let _lock = TEST_LOCK.get_or_init(|| AsyncMutex::new(())).lock().await;
        let server = test_app().await;
        // Без входа/заголовка/токена.
        let no_csrf = server
            .client
            .post(format!("{}/api/calls", server.base))
            .json(&json!({}))
            .send()
            .await
            .unwrap();
        assert_eq!(no_csrf.status(), reqwest::StatusCode::FORBIDDEN);
        let no_auth = server
            .client
            .post(format!("{}/api/calls", server.base))
            .header("X-Jarvis", "1")
            .json(&json!({}))
            .send()
            .await
            .unwrap();
        assert_eq!(no_auth.status(), reqwest::StatusCode::UNAUTHORIZED);
        let wrong_bearer = server
            .client
            .post(format!("{}/api/calls", server.base))
            .bearer_auth("wrong")
            .json(&json!({}))
            .send()
            .await
            .unwrap();
        assert_eq!(wrong_bearer.status(), reqwest::StatusCode::UNAUTHORIZED);
        let wrong_get = server
            .client
            .get(format!("{}/api/calls/current", server.base))
            .bearer_auth("wrong")
            .send()
            .await
            .unwrap();
        assert_eq!(wrong_get.status(), reqwest::StatusCode::UNAUTHORIZED);

        // Cookie без X-Jarvis на мутацию — 403, GET — 200.
        let cookie = login(&server).await;
        let csrf = server
            .client
            .post(format!("{}/api/calls", server.base))
            .header("Cookie", &cookie)
            .json(&json!({}))
            .send()
            .await
            .unwrap();
        assert_eq!(csrf.status(), reqwest::StatusCode::FORBIDDEN);
        let current = server
            .client
            .get(format!("{}/api/calls/current", server.base))
            .header("Cookie", &cookie)
            .send()
            .await
            .unwrap();
        assert_eq!(current.status(), reqwest::StatusCode::OK);
        assert_eq!(current.json::<Value>().await.unwrap()["active"], false);

        // Bearer создаёт звонок без X-Jarvis.
        let created = create_call(&server, json!({"caller": "Тест"})).await;
        assert_eq!(created.status(), reqwest::StatusCode::CREATED);
        let body: Value = created.json().await.unwrap();
        assert_eq!(body["state"], "ringing");
        assert_eq!(body["expires_in"], 30);
        let id = body["id"].as_str().unwrap().to_string();
        // Приём через Bearer запрещён (только панель).
        let accept_bearer = server
            .client
            .post(format!("{}/api/calls/{id}/accept", server.base))
            .bearer_auth(bearer())
            .send()
            .await
            .unwrap();
        assert_eq!(accept_bearer.status(), reqwest::StatusCode::FORBIDDEN);
        // Завершение через Bearer разрешено.
        let ended = server
            .client
            .post(format!("{}/api/calls/{id}/end", server.base))
            .bearer_auth(bearer())
            .send()
            .await
            .unwrap();
        assert_eq!(ended.status(), reqwest::StatusCode::OK);
        // Не-LAN IP отсекается.
        assert!(!super::super::local_ip("8.8.8.8".parse().unwrap()));
        // Ротация/очистка токена только из панели.
        let rotate_bearer = server
            .client
            .post(format!("{}/api/calls/token", server.base))
            .bearer_auth(bearer())
            .send()
            .await
            .unwrap();
        assert_eq!(rotate_bearer.status(), reqwest::StatusCode::FORBIDDEN);
        let rotate = server
            .client
            .post(format!("{}/api/calls/token", server.base))
            .header("Cookie", &cookie)
            .header("X-Jarvis", "1")
            .send()
            .await
            .unwrap();
        assert_eq!(rotate.status(), reqwest::StatusCode::OK);
        let token = rotate.json::<Value>().await.unwrap()["token"]
            .as_str()
            .unwrap()
            .to_string();
        assert_eq!(token.len(), 64);
        assert!(token != bearer());
        let state = server
            .client
            .get(format!("{}/api/state", server.base))
            .header("Cookie", &cookie)
            .send()
            .await
            .unwrap()
            .json::<Value>()
            .await
            .unwrap();
        assert_eq!(state["calls"]["token_set"], true);
        assert_eq!(state["calls"]["auto_accept"], false);
        assert!(
            state["calls"]["token_tail"]
                .as_str()
                .unwrap()
                .starts_with("задан")
        );
        assert!(!state.to_string().contains(&token));
        let old_token = server
            .client
            .get(format!("{}/api/calls/current", server.base))
            .bearer_auth(bearer())
            .send()
            .await
            .unwrap();
        assert_eq!(old_token.status(), reqwest::StatusCode::UNAUTHORIZED);
        let new_token = server
            .client
            .get(format!("{}/api/calls/current", server.base))
            .bearer_auth(&token)
            .send()
            .await
            .unwrap();
        assert_eq!(new_token.status(), reqwest::StatusCode::OK);
        let clear = server
            .client
            .delete(format!("{}/api/calls/token", server.base))
            .header("Cookie", &cookie)
            .header("X-Jarvis", "1")
            .send()
            .await
            .unwrap();
        assert_eq!(clear.status(), reqwest::StatusCode::OK);
        let cleared = server
            .client
            .get(format!("{}/api/calls/current", server.base))
            .bearer_auth(&token)
            .send()
            .await
            .unwrap();
        assert_eq!(cleared.status(), reqwest::StatusCode::UNAUTHORIZED);
        // Токен не попадает в отчёт диагностики.
        server
            .app
            .store
            .update(|s| {
                s.calls_token = "secret-calls-token-987654321".into();
                Ok::<(), std::io::Error>(())
            })
            .unwrap();
        let secrets = super::super::diagnostics::collect_secrets(&server.app.store.get());
        assert!(secrets.iter().any(|x| x == "secret-calls-token-987654321"));

        // Сброс состояния для следующих тестов.
        if let Some(active) = server.app.calls.active() {
            set_reason(&active, "ended");
            active.call.phase.store(call::END, Release);
        }
        wait_for(|| server.app.calls.current.lock().unwrap().is_none()).await;
        server.join.abort();
        let _ = std::fs::remove_dir_all(server.dir);
    }

    #[tokio::test]
    async fn create_accept_end_single_call_and_busy_validation() {
        let _lock = TEST_LOCK.get_or_init(|| AsyncMutex::new(())).lock().await;
        let server = test_app().await;
        let cookie = login(&server).await;
        // Валидация тела.
        let too_long = create_call(&server, json!({"caller": "а".repeat(65)})).await;
        assert_eq!(too_long.status(), reqwest::StatusCode::BAD_REQUEST);
        let bad_json = server
            .client
            .post(format!("{}/api/calls", server.base))
            .bearer_auth(bearer())
            .header("Content-Type", "application/json")
            .body("{")
            .send()
            .await
            .unwrap();
        assert_eq!(bad_json.status(), reqwest::StatusCode::BAD_REQUEST);

        let created = create_call(&server, json!({"caller": "Браузер"})).await;
        assert_eq!(created.status(), reqwest::StatusCode::CREATED);
        let body: Value = created.json().await.unwrap();
        let id = body["id"].as_str().unwrap().to_string();
        assert_eq!(body["ws_url"], format!("/api/calls/{id}/ws"));

        // Второй звонок — 409.
        let second = create_call(&server, json!({})).await;
        assert_eq!(second.status(), reqwest::StatusCode::CONFLICT);
        // Статус без токенов/аудио.
        let current = server
            .client
            .get(format!("{}/api/calls/current", server.base))
            .bearer_auth(bearer())
            .send()
            .await
            .unwrap();
        assert_eq!(current.status(), reqwest::StatusCode::OK);
        let status: Value = current.json().await.unwrap();
        assert_eq!(status["active"], true);
        assert_eq!(status["id"], id);
        assert_eq!(status["state"], "ringing");
        assert_eq!(status["caller"], "Браузер");
        assert!(status.get("token").is_none());

        // Приём из панели.
        let accept = server
            .client
            .post(format!("{}/api/calls/{id}/accept", server.base))
            .header("Cookie", &cookie)
            .header("X-Jarvis", "1")
            .send()
            .await
            .unwrap();
        assert_eq!(accept.status(), reqwest::StatusCode::OK);
        assert_eq!(accept.json::<Value>().await.unwrap()["state"], "live");
        let accept_again = server
            .client
            .post(format!("{}/api/calls/{id}/accept", server.base))
            .header("Cookie", &cookie)
            .header("X-Jarvis", "1")
            .send()
            .await
            .unwrap();
        assert_eq!(accept_again.status(), reqwest::StatusCode::CONFLICT);

        // Во время LIVE новый звонок — 409.
        assert_eq!(
            create_call(&server, json!({})).await.status(),
            reqwest::StatusCode::CONFLICT
        );

        let end = server
            .client
            .post(format!("{}/api/calls/{id}/end", server.base))
            .bearer_auth(bearer())
            .send()
            .await
            .unwrap();
        assert_eq!(end.status(), reqwest::StatusCode::OK);
        let again = server
            .client
            .post(format!("{}/api/calls/{id}/end", server.base))
            .bearer_auth(bearer())
            .send()
            .await
            .unwrap();
        assert_eq!(again.status(), reqwest::StatusCode::NOT_FOUND);
        let after: Value = server
            .client
            .get(format!("{}/api/calls/current", server.base))
            .bearer_auth(bearer())
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(after["active"], false);
        assert!(after.get("id").is_none());

        // DND — 409 без создания звонка.
        server
            .app
            .store
            .update(|s| {
                s.modes.dnd = true;
                s.modes.from = "00:00".into();
                s.modes.to = "23:59".into();
                Ok::<(), std::io::Error>(())
            })
            .unwrap();
        let dnd = create_call(&server, json!({})).await;
        assert_eq!(dnd.status(), reqwest::StatusCode::CONFLICT);
        server.join.abort();
        let _ = std::fs::remove_dir_all(server.dir);
    }

    #[tokio::test]
    async fn timeouts_cleanup_and_auto_accept() {
        let _lock = TEST_LOCK.get_or_init(|| AsyncMutex::new(())).lock().await;
        let server = test_app().await;
        server
            .app
            .calls
            .set_timeouts(Duration::from_millis(180), Duration::from_millis(220));

        // Кольцо истекает за 30 с (в тесте — 180 мс), слот освобождается.
        let created = create_call(&server, json!({})).await;
        assert_eq!(created.status(), reqwest::StatusCode::CREATED);
        let id = created.json::<Value>().await.unwrap()["id"]
            .as_str()
            .unwrap()
            .to_string();
        wait_for(|| server.app.calls.current.lock().unwrap().is_none()).await;
        assert!(create_ws(&server, &id, None, None, true).await.is_err());
        let ended = server
            .client
            .post(format!("{}/api/calls/{id}/end", server.base))
            .bearer_auth(bearer())
            .send()
            .await
            .unwrap();
        assert_eq!(ended.status(), reqwest::StatusCode::NOT_FOUND);
        let next = create_call(&server, json!({})).await;
        assert_eq!(next.status(), reqwest::StatusCode::CREATED);
        let id2 = next.json::<Value>().await.unwrap()["id"]
            .as_str()
            .unwrap()
            .to_string();
        server
            .client
            .post(format!("{}/api/calls/{id2}/end", server.base))
            .bearer_auth(bearer())
            .send()
            .await
            .unwrap();

        // Автоприём по настройке: сразу live, затем таймаут 600 с (в тесте — 220 мс).
        server
            .app
            .store
            .update(|s| {
                s.calls_auto_accept = true;
                Ok::<(), std::io::Error>(())
            })
            .unwrap();
        let cookie = login(&server).await;
        let auto = create_call(&server, json!({})).await;
        assert_eq!(auto.status(), reqwest::StatusCode::CREATED);
        let auto: Value = auto.json().await.unwrap();
        assert_eq!(auto["auto_accept"], true);
        // Автоприём сразу отдаёт фактическое состояние live, а не ringing.
        assert_eq!(auto["state"], "live");
        let id = auto["id"].as_str().unwrap().to_string();
        let accept_after_auto = server
            .client
            .post(format!("{}/api/calls/{id}/accept", server.base))
            .header("Cookie", &cookie)
            .header("X-Jarvis", "1")
            .send()
            .await
            .unwrap();
        assert_eq!(accept_after_auto.status(), reqwest::StatusCode::CONFLICT);
        let live = server
            .client
            .get(format!("{}/api/calls/current", server.base))
            .bearer_auth(bearer())
            .send()
            .await
            .unwrap()
            .json::<Value>()
            .await
            .unwrap();
        assert_eq!(live["state"], "live");
        wait_for(|| server.app.calls.current.lock().unwrap().is_none()).await;
        // После завершения по таймауту id недействителен.
        let gone = server
            .client
            .post(format!("{}/api/calls/{id}/end", server.base))
            .bearer_auth(bearer())
            .send()
            .await
            .unwrap();
        assert_eq!(gone.status(), reqwest::StatusCode::NOT_FOUND);
        // Настройка валидируется в /api/settings.
        let put = server
            .client
            .put(format!("{}/api/settings", server.base))
            .header("Cookie", &cookie)
            .header("X-Jarvis", "1")
            .json(&json!({"calls_auto_accept": true}))
            .send()
            .await
            .unwrap();
        assert_eq!(put.status(), reqwest::StatusCode::OK);
        let bad_put = server
            .client
            .put(format!("{}/api/settings", server.base))
            .header("Cookie", &cookie)
            .header("X-Jarvis", "1")
            .json(&json!({"calls_auto_accept": "yes"}))
            .send()
            .await
            .unwrap();
        assert_eq!(bad_put.status(), reqwest::StatusCode::BAD_REQUEST);
        server.join.abort();
        let _ = std::fs::remove_dir_all(server.dir);
    }

    #[tokio::test]
    async fn rate_limits_and_auth_backoff() {
        let _lock = TEST_LOCK.get_or_init(|| AsyncMutex::new(())).lock().await;
        let server = test_app().await;
        // 5 неудачных токенов → пауза 429.
        for _ in 0..5 {
            let response = server
                .client
                .post(format!("{}/api/calls", server.base))
                .bearer_auth("wrong")
                .json(&json!({}))
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), reqwest::StatusCode::UNAUTHORIZED);
        }
        let limited = server
            .client
            .post(format!("{}/api/calls", server.base))
            .bearer_auth("wrong")
            .json(&json!({}))
            .send()
            .await
            .unwrap();
        assert_eq!(limited.status(), reqwest::StatusCode::TOO_MANY_REQUESTS);
        // Истёкшее окно не сбрасывает счётчик: следующая ошибка растит паузу (60 с).
        {
            let mut fails = server.app.calls.fails.lock().unwrap();
            let f = fails.get_mut(&"127.0.0.1".parse().unwrap()).unwrap();
            assert_eq!(f.n, 5);
            f.until = Some(Instant::now() - Duration::from_millis(1));
        }
        let after_window = server
            .client
            .post(format!("{}/api/calls", server.base))
            .bearer_auth("wrong")
            .json(&json!({}))
            .send()
            .await
            .unwrap();
        assert_eq!(after_window.status(), reqwest::StatusCode::UNAUTHORIZED);
        {
            let fails = server.app.calls.fails.lock().unwrap();
            let f = fails.get(&"127.0.0.1".parse().unwrap()).unwrap();
            assert_eq!(f.n, 6);
            let left = f.until.unwrap().saturating_duration_since(Instant::now());
            assert!(
                left > Duration::from_secs(55) && left <= Duration::from_secs(60),
                "{left:?}"
            );
        }
        let still_limited = server
            .client
            .post(format!("{}/api/calls", server.base))
            .bearer_auth("wrong")
            .json(&json!({}))
            .send()
            .await
            .unwrap();
        assert_eq!(
            still_limited.status(),
            reqwest::StatusCode::TOO_MANY_REQUESTS
        );
        // Успешная аутентификация сбрасывает счётчик ошибок.
        server.app.calls.auth_ok("127.0.0.1".parse().unwrap());
        // Верный токен не считается ошибкой, но лимит создания — 10/мин.
        let mut created_id = None;
        for i in 0..CREATE_LIMIT {
            let response = create_call(&server, json!({})).await;
            if i == 0 {
                assert_eq!(response.status(), reqwest::StatusCode::CREATED);
                let body: Value = response.json().await.unwrap();
                created_id = Some(body["id"].as_str().unwrap().to_string());
            } else {
                assert_eq!(response.status(), reqwest::StatusCode::CONFLICT);
            }
        }
        let over = create_call(&server, json!({})).await;
        assert_eq!(over.status(), reqwest::StatusCode::TOO_MANY_REQUESTS);
        if let Some(id) = created_id {
            server
                .client
                .post(format!("{}/api/calls/{id}/end", server.base))
                .bearer_auth(bearer())
                .send()
                .await
                .unwrap();
        }
        server.join.abort();
        let _ = std::fs::remove_dir_all(server.dir);
    }

    #[tokio::test]
    async fn ws_bearer_pcm_framing_and_odd_frame_close() {
        let _lock = TEST_LOCK.get_or_init(|| AsyncMutex::new(())).lock().await;
        let server = test_app().await;
        let cookie = login(&server).await;
        let created: Value = create_call(&server, json!({"caller": "API"}))
            .await
            .json()
            .await
            .unwrap();
        let id = created["id"].as_str().unwrap().to_string();

        let mut ws = create_ws(&server, &id, None, None, true)
            .await
            .expect("ws upgrade with bearer");
        // Начальное состояние — ringing.
        let msg = tokio::time::timeout(Duration::from_secs(2), ws.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let WsMessage::Text(text) = msg else {
            panic!("expected state text")
        };
        let state: Value = serde_json::from_str(text.as_str()).unwrap();
        assert_eq!(state["type"], "state");
        assert_eq!(state["state"], "ringing");
        // В RING двоичные кадры не идут в плеер.
        ws.send(WsMessage::Binary(vec![1u8; 640].into()))
            .await
            .unwrap();

        // Второе WS одновременно — 409.
        assert!(create_ws(&server, &id, None, None, true).await.is_err());

        let accept = server
            .client
            .post(format!("{}/api/calls/{id}/accept", server.base))
            .header("Cookie", &cookie)
            .header("X-Jarvis", "1")
            .send()
            .await
            .unwrap();
        assert_eq!(accept.status(), reqwest::StatusCode::OK);

        // Событие live и бинарный PCM 20 мс = 640 байт.
        let mut saw_live = false;
        let mut saw_binary = false;
        for _ in 0..20 {
            let Some(msg) = tokio::time::timeout(Duration::from_secs(2), ws.next())
                .await
                .unwrap()
            else {
                break;
            };
            let msg = msg.unwrap();
            match msg {
                WsMessage::Text(text) => {
                    let v: Value = serde_json::from_str(text.as_str()).unwrap();
                    if v["type"] == "state" && v["state"] == "live" {
                        saw_live = true;
                    }
                }
                WsMessage::Binary(bytes) => {
                    assert_eq!(bytes.len(), 640);
                    saw_binary = true;
                    break;
                }
                _ => {}
            }
        }
        assert!(saw_live && saw_binary);

        // Входящий PCM доходит до «плеера» (mock).
        let before = server
            .app
            .calls
            .active()
            .unwrap()
            .mock_in
            .lock()
            .unwrap()
            .len();
        let mut frame = vec![0u8; 640];
        for (i, chunk) in frame.chunks_exact_mut(2).enumerate() {
            chunk.copy_from_slice(&(i as i16 * 100).to_le_bytes());
        }
        ws.send(WsMessage::Binary(frame.into())).await.unwrap();
        wait_for(|| {
            server
                .app
                .calls
                .active()
                .is_some_and(|a| a.mock_in.lock().unwrap().len() >= before + 320)
        })
        .await;

        // Нечётный кадр → error JSON и close 1003.
        ws.send(WsMessage::Binary(vec![1u8, 2, 3].into()))
            .await
            .unwrap();
        let mut got_error = false;
        let mut close_code_seen = None;
        for _ in 0..10 {
            let Some(msg) = tokio::time::timeout(Duration::from_secs(2), ws.next())
                .await
                .unwrap()
            else {
                break;
            };
            match msg.unwrap() {
                WsMessage::Text(text) => {
                    let v: Value = serde_json::from_str(text.as_str()).unwrap();
                    if v["type"] == "error" && v["code"] == "bad_frame" {
                        got_error = true;
                    }
                }
                WsMessage::Close(frame) => {
                    close_code_seen = frame.map(|f| u16::from(f.code));
                    break;
                }
                _ => {}
            }
        }
        assert!(got_error);
        assert_eq!(close_code_seen, Some(close_code::UNSUPPORTED));
        // Закрытие WS в LIVE завершает звонок и освобождает слот.
        wait_for(|| server.app.calls.current.lock().unwrap().is_none()).await;
        assert_eq!(
            create_call(&server, json!({})).await.status(),
            reqwest::StatusCode::CREATED
        );
        server.join.abort();
        let _ = std::fs::remove_dir_all(server.dir);
    }

    #[tokio::test]
    async fn ws_session_origin_single_connection_and_ring_reconnect() {
        let _lock = TEST_LOCK.get_or_init(|| AsyncMutex::new(())).lock().await;
        let server = test_app().await;
        let cookie = login(&server).await;
        let created = server
            .client
            .post(format!("{}/api/calls", server.base))
            .header("Cookie", &cookie)
            .header("X-Jarvis", "1")
            .json(&json!({"caller": "Панель"}))
            .send()
            .await
            .unwrap();
        assert_eq!(created.status(), reqwest::StatusCode::CREATED);
        let id = created.json::<Value>().await.unwrap()["id"]
            .as_str()
            .unwrap()
            .to_string();

        // Cookie без Origin и с чужим Origin — 403.
        assert!(
            create_ws(&server, &id, Some(&cookie), None, false)
                .await
                .is_err()
        );
        assert!(
            create_ws(&server, &id, Some(&cookie), Some("http://evil.test"), false)
                .await
                .is_err()
        );
        assert!(create_ws(&server, &id, None, None, false).await.is_err());

        let origin = format!("http://127.0.0.1:{}", server.port);
        let mut ws = create_ws(&server, &id, Some(&cookie), Some(&origin), false)
            .await
            .expect("same-origin session ws");
        let WsMessage::Text(first) = ws.next().await.unwrap().unwrap() else {
            panic!("expected text")
        };
        assert!(first.as_str().contains("\"state\":\"ringing\""));
        // Второе WS — 409, пока первое открыто.
        assert!(
            create_ws(&server, &id, Some(&cookie), Some(&origin), false)
                .await
                .is_err()
        );
        // Закрытие WS в RING не отменяет звонок; можно переподключиться.
        ws.close(None).await.unwrap();
        let _ = ws.next().await;
        wait_for(|| !server.app.calls.get(&id).unwrap().ws_attached.load(Acquire)).await;
        let mut ws = create_ws(&server, &id, Some(&cookie), Some(&origin), false)
            .await
            .expect("reconnect in ringing");
        let WsMessage::Text(first) = ws.next().await.unwrap().unwrap() else {
            panic!("expected text")
        };
        assert!(first.as_str().contains("\"state\":\"ringing\""));
        assert!(server.app.calls.active().is_some());
        let end = server
            .client
            .post(format!("{}/api/calls/{id}/end", server.base))
            .header("Cookie", &cookie)
            .header("X-Jarvis", "1")
            .send()
            .await
            .unwrap();
        assert_eq!(end.status(), reqwest::StatusCode::OK);
        // После end приходит state ended и закрытие.
        let mut ended = false;
        for _ in 0..10 {
            let Some(msg) = tokio::time::timeout(Duration::from_secs(2), ws.next())
                .await
                .unwrap()
            else {
                break;
            };
            match msg.unwrap() {
                WsMessage::Text(text) => {
                    if text.as_str().contains("\"state\":\"ended\"") {
                        ended = true;
                    }
                }
                WsMessage::Close(_) => break,
                _ => {}
            }
        }
        assert!(ended);
        server.join.abort();
        let _ = std::fs::remove_dir_all(server.dir);
    }

    #[tokio::test]
    async fn csp_allows_same_origin_ws_and_restricts_hosts() {
        let _lock = TEST_LOCK.get_or_init(|| AsyncMutex::new(())).lock().await;
        let server = test_app().await;
        assert_eq!(
            super::super::csp_connect_src(Some("127.0.0.1:18080")),
            "'self' ws://127.0.0.1:18080 wss://127.0.0.1:18080"
        );
        assert_eq!(
            super::super::csp_connect_src(Some("[::1]:8080")),
            "'self' ws://[::1]:8080 wss://[::1]:8080"
        );
        // Заголовок с разделителями директив не попадает в CSP.
        assert_eq!(
            super::super::csp_connect_src(Some("evil.test; script-src 'unsafe-inline'")),
            "'self'"
        );
        assert_eq!(super::super::csp_connect_src(None), "'self'");

        let response = server
            .client
            .get(format!("{}/api/calls/current", server.base))
            .bearer_auth(bearer())
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::OK);
        let csp = response
            .headers()
            .get("content-security-policy")
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        let connect = csp
            .split(';')
            .map(str::trim)
            .find(|d| d.starts_with("connect-src "))
            .unwrap();
        assert_eq!(
            connect,
            format!(
                "connect-src 'self' ws://127.0.0.1:{} wss://127.0.0.1:{}",
                server.port, server.port
            )
        );
        // Нет широких схем на любые хосты.
        assert!(
            !connect
                .split_whitespace()
                .any(|s| s == "ws:" || s == "wss:" || s == "*")
        );
        server.join.abort();
        let _ = std::fs::remove_dir_all(server.dir);
    }

    #[test]
    fn auth_backoff_delay_grows_and_caps() {
        assert_eq!(auth_backoff_delay(0), Duration::ZERO);
        assert_eq!(auth_backoff_delay(4), Duration::ZERO);
        assert_eq!(auth_backoff_delay(5), Duration::from_secs(30));
        assert_eq!(auth_backoff_delay(6), Duration::from_secs(60));
        assert_eq!(auth_backoff_delay(33), Duration::from_secs(870));
        assert_eq!(auth_backoff_delay(34), Duration::from_secs(900));
        assert_eq!(auth_backoff_delay(100), Duration::from_secs(900));

        let server = CallServer::new();
        let ip: IpAddr = "10.0.0.9".parse().unwrap();
        for _ in 0..5 {
            server.auth_fail(ip);
        }
        assert!(server.locked(ip).is_some());
        // Окно истекло, счётчик n сохраняется; следующая ошибка увеличивает паузу.
        {
            let mut fails = server.fails.lock().unwrap();
            let f = fails.get_mut(&ip).unwrap();
            assert_eq!(f.n, 5);
            f.until = Some(Instant::now() - Duration::from_millis(1));
        }
        assert!(server.locked(ip).is_none());
        server.auth_fail(ip);
        {
            let fails = server.fails.lock().unwrap();
            let f = fails.get(&ip).unwrap();
            assert_eq!(f.n, 6);
            let left = f.until.unwrap().saturating_duration_since(Instant::now());
            assert!(
                left > Duration::from_secs(55) && left <= Duration::from_secs(60),
                "{left:?}"
            );
        }
        server.auth_ok(ip);
        assert_eq!(server.locked(ip), None);
        assert!(!server.fails.lock().unwrap().contains_key(&ip));
    }

    #[tokio::test]
    async fn ws_idle_timeout_emits_ws_timeout_and_cleans_up() {
        let _lock = TEST_LOCK.get_or_init(|| AsyncMutex::new(())).lock().await;
        let server = test_app().await;
        server.app.calls.set_ws_idle(Duration::from_millis(120));
        let created: Value = create_call(&server, json!({})).await.json().await.unwrap();
        let id = created["id"].as_str().unwrap().to_string();
        let active = server.app.calls.active().unwrap();
        let mut events = active.events.subscribe();
        let mut ws = create_ws(&server, &id, None, None, true)
            .await
            .expect("ws upgrade");
        let WsMessage::Text(first) = ws.next().await.unwrap().unwrap() else {
            panic!("expected initial state");
        };
        assert!(first.as_str().contains("\"state\":\"ringing\""));

        let mut close_frame = None;
        let mut saw_timeout_error = false;
        for _ in 0..10 {
            let Some(msg) = tokio::time::timeout(Duration::from_secs(2), ws.next())
                .await
                .unwrap()
            else {
                break;
            };
            match msg.unwrap() {
                WsMessage::Text(text) => {
                    let v: Value = serde_json::from_str(text.as_str()).unwrap();
                    if v["type"] == "error" && v["code"] == "timeout" {
                        saw_timeout_error = true;
                    }
                }
                WsMessage::Close(frame) => {
                    close_frame = frame;
                    break;
                }
                _ => {}
            }
        }
        assert!(saw_timeout_error);
        let frame = close_frame.expect("close frame");
        assert_eq!(u16::from(frame.code), close_code::AWAY);
        assert_eq!(frame.reason.as_str(), "heartbeat timeout");

        let event = tokio::time::timeout(Duration::from_secs(2), events.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(event.state, "ended");
        assert_eq!(event.reason.as_deref(), Some("ws_timeout"));
        wait_for(|| server.app.calls.current.lock().unwrap().is_none()).await;
        // Слот освобождён: можно создать новый звонок.
        assert_eq!(
            create_call(&server, json!({})).await.status(),
            reqwest::StatusCode::CREATED
        );
        server.join.abort();
        let _ = std::fs::remove_dir_all(server.dir);
    }

    #[tokio::test]
    async fn ws_oversize_frames_close_1009() {
        let _lock = TEST_LOCK.get_or_init(|| AsyncMutex::new(())).lock().await;
        let server = test_app().await;
        for text_case in [false, true] {
            let created: Value = create_call(&server, json!({})).await.json().await.unwrap();
            let id = created["id"].as_str().unwrap().to_string();
            let mut ws = create_ws(&server, &id, None, None, true)
                .await
                .expect("ws upgrade");
            let _ = ws.next().await.unwrap().unwrap();
            if text_case {
                ws.send(WsMessage::Text("x".repeat(4097).into()))
                    .await
                    .unwrap();
            } else {
                ws.send(WsMessage::Binary(vec![0u8; 4098].into()))
                    .await
                    .unwrap();
            }
            let mut error_code = None;
            let mut close_code_seen = None;
            for _ in 0..10 {
                let Some(msg) = tokio::time::timeout(Duration::from_secs(2), ws.next())
                    .await
                    .unwrap()
                else {
                    break;
                };
                match msg.unwrap() {
                    WsMessage::Text(text) => {
                        let v: Value = serde_json::from_str(text.as_str()).unwrap();
                        if v["type"] == "error" {
                            error_code = v["code"].as_str().map(str::to_string);
                        }
                    }
                    WsMessage::Close(frame) => {
                        close_code_seen = frame.map(|f| u16::from(f.code));
                        break;
                    }
                    _ => {}
                }
            }
            assert_eq!(
                error_code.as_deref(),
                Some(if text_case {
                    "text_too_large"
                } else {
                    "bad_frame"
                })
            );
            assert_eq!(close_code_seen, Some(close_code::SIZE));
            let end = server
                .client
                .post(format!("{}/api/calls/{id}/end", server.base))
                .bearer_auth(bearer())
                .send()
                .await
                .unwrap();
            assert_eq!(end.status(), reqwest::StatusCode::OK);
        }
        server.join.abort();
        let _ = std::fs::remove_dir_all(server.dir);
    }

    #[tokio::test]
    async fn api_call_voice_target_and_led_cleanup_ignore_broken_home_file() {
        let _lock = TEST_LOCK.get_or_init(|| AsyncMutex::new(())).lock().await;
        let server = test_app().await;
        crate::multiroom::house::test_reset_network();
        std::fs::write(server.dir.join("speaker-home.json"), b"{not-json").unwrap();
        crate::multiroom::house::start(&server.app);
        assert!(!crate::multiroom::house::test_network_ready());
        let registered = crate::call::call_app().expect("call app registered before home read");
        assert!(Arc::ptr_eq(&registered, &server.app));

        // Голосовой ответ видит активный звонок даже без house NET.
        let line = call::Line::take("API", call::RING).unwrap();
        assert!(crate::multiroom::house::answer_target().is_some());
        // Снятие подсветки при освобождении слота работает без house NET.
        server.app.engine.leds.set(crate::led::Mode::Alarm);
        assert_eq!(server.app.engine.leds.phase(), crate::led::Mode::Alarm);
        drop(line);
        assert_eq!(server.app.engine.leds.phase(), crate::led::Mode::Off);
        assert!(crate::multiroom::house::answer_target().is_none());
        server.join.abort();
        let _ = std::fs::remove_dir_all(server.dir);
    }
}
