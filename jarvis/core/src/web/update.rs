use super::{App, bad, ok, reply};
use axum::{
    Json,
    body::Bytes,
    extract::{Query, State},
    http::StatusCode,
    response::Response,
};
use serde::Deserialize;

pub async fn get(State(app): State<App>) -> Response {
    reply(StatusCode::OK, app.updater.snapshot())
}

#[derive(Deserialize)]
pub struct Settings {
    repo: Option<String>,
    check: Option<bool>,
    auto: Option<bool>,
    auto_official: Option<bool>,
    stats: Option<bool>,
}

pub async fn put(State(app): State<App>, Json(input): Json<Settings>) -> Response {
    let repo = input.repo.as_deref().map(str::trim);
    if repo.is_some_and(|r| !r.is_empty() && !crate::plugins::catalog::valid_repo(r)) {
        return bad("Репозиторий должен быть в формате владелец/имя");
    }
    let next_repo = repo.map(|r| {
        if r.is_empty() {
            crate::DEFAULT_REPO.to_owned()
        } else {
            r.to_owned()
        }
    });
    let current_repo = app.store.with(|settings| settings.update_repo.clone());
    let changing_repo = next_repo.as_ref().is_some_and(|next| *next != current_repo);
    // Смена репозитория не должна пересекаться с идущей установкой (и наоборот).
    let _operation_guard = if changing_repo {
        match app.updater.try_lock_operation() {
            Ok(guard) => Some(guard),
            Err(error) => return bad(error),
        }
    } else {
        None
    };
    let mut repo_changed = false;
    let updated = app.store.update(|settings| -> std::io::Result<()> {
        if let Some(next) = next_repo {
            if settings.update_repo != next {
                settings.update_repo = next;
                repo_changed = true;
            }
        }
        if let Some(check) = input.check {
            settings.update_check = check;
        }
        // Автообновление ядра не трогает выбор для официальных плагинов. У плагинов сообщества он свой у каждого.
        if let Some(auto) = input.auto {
            if input.auto_official.is_none() && settings.update_auto_official.is_none() {
                settings.update_auto_official = Some(settings.update_auto);
            }
            settings.update_auto = auto;
        }
        if let Some(on) = input.auto_official {
            settings.update_auto_official = Some(on);
        }
        if let Some(stats) = input.stats {
            settings.no_stats = !stats;
        }
        Ok(())
    });
    match updated {
        Ok(()) => {
            if repo_changed {
                app.updater.repo_changed();
            }
            let mut snapshot = app.updater.snapshot();
            // Совместимость со старыми клиентами, проверявшими {"ok": true}.
            snapshot["ok"] = serde_json::json!(true);
            reply(StatusCode::OK, snapshot)
        }
        Err(error) => bad(error.to_string()),
    }
}

pub async fn check(State(app): State<App>) -> Response {
    match app.updater.check().await {
        Ok(()) => get(State(app)).await,
        Err(error) => bad(error),
    }
}

pub async fn versions(State(app): State<App>) -> Response {
    match app.updater.list_versions().await {
        Ok(payload) => reply(StatusCode::OK, payload),
        Err(error) => bad(error),
    }
}

#[derive(Deserialize, Default)]
pub struct InstallQuery {
    version: Option<String>,
}

#[derive(Deserialize)]
pub struct InstallBody {
    version: Option<String>,
}

fn parse_install_version(
    query: Option<String>,
    body: &[u8],
) -> Result<Option<String>, String> {
    if body.len() > 4096 {
        return Err("Неверный запрос".into());
    }
    let from_body = if body.is_empty() {
        None
    } else {
        let input: InstallBody =
            serde_json::from_slice(body).map_err(|_| "Неверный запрос".to_string())?;
        input.version
    };
    let Some(raw) = from_body.or(query) else {
        return Ok(None);
    };
    let version = crate::updates::normalize_direct_version(&raw);
    if !crate::updates::valid_direct_version(version) {
        return Err("Неверный формат версии".into());
    }
    Ok(Some(version.to_owned()))
}

pub async fn install(
    State(app): State<App>,
    Query(query): Query<InstallQuery>,
    body: Bytes,
) -> Response {
    let version = match parse_install_version(query.version, &body) {
        Ok(version) => version,
        Err(error) => return bad(error),
    };
    if app.engine.talking() || app.engine.music.playing() {
        return bad("Остановите разговор и музыку перед обновлением");
    }
    crate::led::station_event("update_downloading");
    let result = match version.as_deref() {
        Some(version) => app.updater.install_version(version).await,
        None => app.updater.install_build(None).await,
    };
    match result {
        Ok(()) => ok(),
        Err(error) => bad(error),
    }
}

#[derive(Deserialize)]
pub struct Upload {
    module: Option<String>,
}

pub async fn upload(State(app): State<App>, Query(input): Query<Upload>, data: Bytes) -> Response {
    if app.engine.talking() || app.engine.music.playing() {
        return bad("Остановите разговор и музыку перед обновлением");
    }
    if input
        .module
        .as_deref()
        .is_some_and(|id| !crate::plugins::valid_id(id))
    {
        return bad("Неверный идентификатор нового модуля");
    }
    crate::led::station_event("update_applying");
    match app.updater.upload(data, input.module.as_deref()).await {
        Ok(()) => ok(),
        Err(error) => bad(error),
    }
}

pub fn automatic(app: App) {
    if !app.updater.can_self_update()
        || std::env::var_os("JARVIS_NO_AUTOUPDATE").is_some()
    {
        return;
    }
    let data = app.data_dir.clone();
    // The supervisor keeps the old image until startup is confirmed. Afterwards,
    // its copy could still contain the machine code of a removed module.
    if std::env::var_os("JARVIS_READY_PATH").is_some() {
        let (store, plugins) = (app.store.clone(), app.plugins.clone());
        tokio::spawn(async move {
            // Сборка может упасть и позже запуска: на первом слове или на плагине. Прежнюю держим
            // до конца испытания, чтобы jarvis-supervisor мог к ней вернуться.
            tokio::time::sleep(jarvis_station::PROBATION).await;
            if !data.join(jarvis_station::PENDING).exists() {
                let _ = tokio::fs::remove_file(data.join(jarvis_station::PREVIOUS)).await;
                // Возвращаться больше некуда, ключи на диске можно спрятать.
                let _ = tokio::task::spawn_blocking(move || {
                    store.resave();
                    plugins.resave();
                })
                .await;
            }
        });
    }
    tokio::spawn(async move {
        use std::time::Duration;
        tokio::time::sleep(Duration::from_secs(120)).await;
        if app.data_dir.join(jarvis_station::PREVIOUS).exists() {
            // Прежняя сборка ещё занимает место, и обновлению плагинов его может не хватить.
            tokio::time::sleep(jarvis_station::PROBATION).await;
        }
        let mut plugins_checked = None;
        loop {
            let (enabled, core, plugins, now) = app
                .store
                .with(|s| (s.update_check, s.update_auto, s.auto_official_plugins() || app.plugins.auto_updating(), s.now()));
            if enabled {
                if app.updater.check_due() {
                    let _ = app.updater.check().await;
                }
                if (core || plugins) && (3..6).contains(&now.hour()) && super::plugins::idle(&app) {
                    let installing_core = core && app.updater.available() && app.updater.install_build(None).await.is_ok();
                    if !installing_core && plugins && plugins_checked != Some(now.date()) && super::plugins::automatic(&app).await {
                        plugins_checked = Some(now.date());
                    }
                }
            }
            tokio::time::sleep(Duration::from_secs(20 * 60)).await;
        }
    });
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
        settings::{Store, default_led, rand_hex},
        timers::Timers,
        tools::Tools,
        vpn::Proxy,
        wake::Listener,
    };
    use std::{path::PathBuf, sync::Arc};

    struct TempDir(PathBuf);

    impl TempDir {
        fn new(prefix: &str) -> Self {
            let dir = std::env::temp_dir().join(format!("{prefix}-{}", rand_hex(6)));
            std::fs::create_dir_all(&dir).unwrap();
            Self(dir)
        }
        fn path(&self) -> &std::path::Path {
            &self.0
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn test_app() -> (App, TempDir) {
        let temp = TempDir::new("jarvis-update-web");
        let dir = temp.path().to_path_buf();
        let store = Store::open(dir.join("settings.json")).unwrap();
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
        let app = super::super::Web::new(store, host, proxy, dir, engine, timers, bio);
        (app, temp)
    }

    async fn body_json(response: Response) -> serde_json::Value {
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .unwrap();
        serde_json::from_slice(&bytes).unwrap()
    }

    fn settings_with(repo: Option<&str>) -> Settings {
        Settings {
            repo: repo.map(str::to_owned),
            check: None,
            auto: None,
            auto_official: None,
            stats: None,
        }
    }

    #[tokio::test]
    async fn put_repo_resets_to_default_and_validates_format() {
        let (app, _dir) = test_app();
        let response = put(State(app.clone()), Json(settings_with(Some("  ")))).await;
        assert_eq!(response.status(), StatusCode::OK);
        let body = body_json(response).await;
        assert_eq!(body["ok"], true);
        assert_eq!(body["repo"], crate::DEFAULT_REPO);
        assert_eq!(body["default_repo"], crate::DEFAULT_REPO);
        assert_eq!(body["previous"], false);
        assert_eq!(app.updater.repo(), crate::DEFAULT_REPO);

        let response = put(State(app.clone()), Json(settings_with(Some("bad repo")))).await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let body = body_json(response).await;
        assert!(body["error"].as_str().unwrap().contains("владелец/имя"));
    }

    #[tokio::test]
    async fn changing_repo_clears_candidate_error_and_previous_repo() {
        let (app, dir) = test_app();
        app.store
            .update(|s| -> std::io::Result<()> {
                s.update_repo = "not-valid".into();
                Ok(())
            })
            .unwrap();
        // Невалидный репозиторий в настройках даёт ошибку проверки без обращения к сети.
        let error = app.updater.check().await.unwrap_err();
        assert!(error.contains("владелец/имя"), "{error}");
        let before = app.updater.snapshot();
        assert!(before["error"].as_str().unwrap().contains("владелец/имя"));

        let response = put(State(app.clone()), Json(settings_with(Some("owner/repo")))).await;
        assert_eq!(response.status(), StatusCode::OK);
        let body = body_json(response).await;
        assert_eq!(body["repo"], "owner/repo");
        assert_eq!(body["error"], "");
        assert_eq!(body["latest"], serde_json::Value::Null);
        assert_eq!(body["available"], false);

        // Файл предыдущей сборки отражается в снимке для ручного отката.
        std::fs::write(dir.path().join(jarvis_station::PREVIOUS), b"prev").unwrap();
        assert_eq!(app.updater.snapshot()["previous"], true);
    }

    #[test]
    fn install_version_parser_keeps_bodyless_flow_and_validates_input() {
        assert_eq!(parse_install_version(None, b"").unwrap(), None);
        assert_eq!(
            parse_install_version(Some(" 0.11.8 ".into()), b"").unwrap(),
            Some("0.11.8".into())
        );
        assert_eq!(
            parse_install_version(Some(" v0.12.0 ".into()), b"").unwrap(),
            Some("0.12.0".into())
        );
        assert_eq!(
            parse_install_version(None, br#"{"version":"V0.12.0"}"#).unwrap(),
            Some("0.12.0".into())
        );
        assert_eq!(
            parse_install_version(None, br#"{"version":"0.12.0"}"#).unwrap(),
            Some("0.12.0".into())
        );
        assert_eq!(
            parse_install_version(Some("0.11.8".into()), br#"{"version":"0.12.0"}"#).unwrap(),
            Some("0.12.0".into())
        );
        assert_eq!(
            parse_install_version(None, b"{bad").unwrap_err(),
            "Неверный запрос"
        );
        assert!(parse_install_version(None, &vec![b'x'; 5000]).is_err());
        assert_eq!(
            parse_install_version(None, br#"{"version":"../evil"}"#).unwrap_err(),
            "Неверный формат версии"
        );
        assert_eq!(
            parse_install_version(None, br#"{"version":""}"#).unwrap_err(),
            "Неверный формат версии"
        );
        assert_eq!(
            parse_install_version(Some("0.11.8/evil".into()), b"").unwrap_err(),
            "Неверный формат версии"
        );
    }

    #[tokio::test]
    async fn repo_change_is_rejected_while_operation_is_running() {
        let (app, _dir) = test_app();
        let guard = app.updater.try_lock_operation().unwrap();
        let response = put(
            State(app.clone()),
            Json(settings_with(Some("owner/repo"))),
        )
        .await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let body = body_json(response).await;
        assert_eq!(body["error"], "Обновление уже идёт");
        assert_eq!(app.updater.repo(), crate::DEFAULT_REPO);

        // Обычные настройки (не repo) при занятой операции по-прежнему сохраняются.
        let response = put(
            State(app.clone()),
            Json(Settings {
                repo: None,
                check: Some(true),
                auto: None,
                auto_official: None,
                stats: None,
            }),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        drop(guard);
        assert_eq!(app.updater.repo(), crate::DEFAULT_REPO);
    }

    #[tokio::test]
    async fn install_handler_rejects_bad_version_and_keeps_bodyless_path() {
        let (app, _dir) = test_app();
        let response = install(
            State(app.clone()),
            Query(InstallQuery {
                version: Some("../evil".into()),
            }),
            axum::body::Bytes::new(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let body = body_json(response).await;
        assert_eq!(body["error"], "Неверный формат версии");

        // Без тела и версии — прежний путь «последняя доступная».
        let response = install(
            State(app.clone()),
            Query(InstallQuery::default()),
            axum::body::Bytes::new(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let body = body_json(response).await;
        assert_eq!(
            body["error"],
            "Сначала обновите службу запуска установщиком",
            "без тела должен вызываться старый install_build"
        );
    }
}
