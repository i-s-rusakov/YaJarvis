use crate::{
    net,
    plugins::{self, Host},
    settings::Store,
};
use jarvis_station::{FAILURE, IDENTITY, Image, MAX_BINARY, NEXT, PENDING, PREVIOUS, Pending};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::io::AsyncWriteExt;

const MAX_NOTES_CHARS: usize = 32_000;
const VERSIONS_TTL: Duration = Duration::from_secs(5 * 60);
const MAX_RELEASES: usize = 30;
/// Метаданные релиза (rust-builds.json, SHA256SUMS) — небольшие.
const MAX_API_BYTES: usize = 256 << 10;
/// Ответы GitHub API релизов: список из 30 релизов с ассетами и заметками — несколько МиБ.
const MAX_GITHUB_API_BYTES: usize = 8 << 20;

/// Обрезает текст релиза по границе строки, не разрывая Markdown-разметку посередине.
pub(crate) fn trim_release_notes(raw: &str, max_chars: usize) -> String {
    if raw.chars().count() <= max_chars {
        return raw.to_owned();
    }
    let head: String = raw.chars().take(max_chars).collect();
    if let Some(pos) = head.rfind('\n').filter(|&p| p > 0) {
        format!("{}\n\n…", head[..pos].trim_end())
    } else {
        format!("{}…", head.trim_end())
    }
}

#[derive(Deserialize, Clone)]
struct Release {
    tag_name: String,
    #[serde(default)]
    body: Option<String>,
    #[serde(default)]
    assets: Vec<Asset>,
    #[serde(default)]
    prerelease: bool,
    #[serde(default)]
    published_at: Option<String>,
}

#[derive(Deserialize, Clone)]
struct Asset {
    name: String,
    browser_download_url: String,
}

#[derive(Deserialize)]
pub struct Build {
    arch: String,
    asset: String,
    modules: Vec<String>,
    bytes: u64,
}

#[derive(Deserialize)]
struct Builds {
    version: String,
    builds: Vec<Build>,
}

struct Candidate {
    image: Image,
    url: String,
    digest: String,
    notes: String,
    tap: Option<(String, String)>,
    vqe: Option<(String, String)>,
    bio: Option<(String, String)>,
    jarvisd_sh: Option<(String, String)>,
}

/// Снимает один ведущий `v`/`V` (тег релиза или ввод пользователя), чтобы версия была без префикса.
pub(crate) fn normalize_direct_version(raw: &str) -> &str {
    let raw = raw.trim();
    raw.strip_prefix('v')
        .or_else(|| raw.strip_prefix('V'))
        .unwrap_or(raw)
}

pub(crate) fn valid_direct_version(v: &str) -> bool {
    !v.is_empty()
        && v.len() <= 32
        && !matches!(v.as_bytes().first(), Some(b'v' | b'V'))
        && !v.contains("..")
        && v.bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'.' | b'-' | b'_'))
}

fn detect_userland_in(paths: &[&Path]) -> Option<&'static str> {
    for candidate in paths {
        let Ok(mut f) = std::fs::File::open(candidate) else {
            continue;
        };
        let mut hdr = [0u8; 5];
        if std::io::Read::read_exact(&mut f, &mut hdr).is_ok() && &hdr[..4] == b"\x7fELF" {
            match hdr[4] {
                1 => return Some("armhf"),
                2 => return Some("arm64"),
                _ => {}
            }
        }
    }
    None
}

fn detect_userland(data: &Path) -> Option<&'static str> {
    let tap = data.join("vqe_tap.so");
    detect_userland_in(&[
        Path::new("/system/vendor/quasar/libs/libyandex_evil.so"),
        Path::new("/system/vendor/quasar/maind"),
        tap.as_path(),
    ])
}

#[derive(Default)]
struct Status {
    checked: Option<Instant>,
    candidate: Option<Candidate>,
    error: String,
    busy: String,
}

struct VersionsCache {
    repo: String,
    checked: Instant,
    list: Vec<Value>,
}

pub struct Updater {
    data: PathBuf,
    legacy_run: PathBuf,
    store: Store,
    host: Arc<Host>,
    status: Mutex<Status>,
    versions: Mutex<Option<VersionsCache>>,
    throttle: Mutex<HashMap<&'static str, Instant>>,
    operation: tokio::sync::Mutex<()>,
}

impl Updater {
    fn can_apply(&self, image: &Image) -> bool {
        plugins::newer(&image.version, crate::version())
            || (image.version == crate::version()
                && !same_modules(&image.modules, &plugins::compiled_modules()))
    }

    pub fn new(data: PathBuf, store: Store, host: Arc<Host>) -> Self {
        Self {
            data,
            legacy_run: PathBuf::from("/tmp/jarvisd"),
            store,
            host,
            status: Mutex::default(),
            versions: Mutex::default(),
            throttle: Mutex::default(),
            operation: tokio::sync::Mutex::new(()),
        }
    }

    fn legacy_next_path(&self) -> Option<PathBuf> {
        let script = std::fs::read_to_string(self.data.join("jarvisd.sh")).ok()?;
        (script.contains("apply_update") && script.contains("jarvisd.next"))
            .then(|| self.legacy_run.join("jarvisd.next"))
    }

    pub fn can_self_update(&self) -> bool {
        std::env::var_os("JARVIS_READY_PATH").is_some() || self.legacy_next_path().is_some()
    }

    pub fn repo(&self) -> String {
        self.store.with(|s| {
            if s.update_repo.is_empty() {
                crate::DEFAULT_REPO.to_owned()
            } else {
                s.update_repo.clone()
            }
        })
    }

    fn required(&self) -> Vec<String> {
        self.host
            .inner
            .lock()
            .unwrap()
            .plugins
            .values()
            .filter(|p| p.manifest.kind == "module")
            .map(|p| p.manifest.id.clone())
            .collect()
    }

    pub fn available(&self) -> bool {
        self.status
            .lock()
            .unwrap()
            .candidate
            .as_ref()
            .is_some_and(|c| self.can_apply(&c.image))
    }

    pub fn invalidate(&self) {
        let mut status = self.status.lock().unwrap();
        status.checked = None;
        status.candidate = None;
        *self.versions.lock().unwrap() = None;
    }

    /// Смена репозитория: старый кандидат, ошибка и список версий больше не относятся к делу.
    pub fn repo_changed(&self) {
        let mut status = self.status.lock().unwrap();
        status.checked = None;
        status.candidate = None;
        status.error.clear();
        *self.versions.lock().unwrap() = None;
    }

    /// Захват блокировки операции для смены репозитория: не даёт поменять repo
    /// во время идущей установки и не даёт установке стартовать в момент смены.
    pub fn try_lock_operation(&self) -> Result<tokio::sync::MutexGuard<'_, ()>, String> {
        self.operation
            .try_lock()
            .map_err(|_| "Обновление уже идёт".into())
    }

    fn throttle(&self, key: &'static str, min: Duration) -> Result<(), String> {
        let mut guard = self.throttle.lock().unwrap();
        let now = Instant::now();
        if let Some(last) = guard.get(key).filter(|last| now.duration_since(**last) < min) {
            let wait = min.saturating_sub(now.duration_since(*last)).as_secs().max(1);
            return Err(format!("Слишком часто — повторите через {wait} с"));
        }
        guard.insert(key, now);
        Ok(())
    }

    pub fn check_due(&self) -> bool {
        self.status
            .lock()
            .unwrap()
            .checked
            .is_none_or(|checked| checked.elapsed() >= Duration::from_secs(6 * 3600))
    }

    pub fn snapshot(&self) -> Value {
        let s = self.status.lock().unwrap();
        let settings = self.store.get();
        let previous = std::fs::read_to_string(self.data.join(FAILURE)).unwrap_or_default();
        json!({"version":crate::version(),"repo":self.repo(),"default_repo":crate::DEFAULT_REPO,
            "check":settings.update_check,"auto":settings.update_auto,
            "auto_official":settings.auto_official_plugins(),
            "asset":format!("jarvisd-{}", jarvis_station::arch()), "stats":!settings.no_stats,
            "latest":s.candidate.as_ref().map(|c| &c.image.version),"notes":s.candidate.as_ref().map(|c| &c.notes),
            "available":s.candidate.as_ref().is_some_and(|c| self.can_apply(&c.image)),
            "previous":self.data.join(PREVIOUS).is_file(),
            "checked":s.checked.map(|t| if t.elapsed()<Duration::from_secs(3600) {"недавно"} else {"ранее"}),
            "busy":s.busy,"error":if s.error.is_empty() { previous } else { s.error.clone() }})
    }

    /// Список релизов выбранного репозитория с проверкой совместимости по manifest/SHA256SUMS.
    /// Бинарники не скачиваются и не запускаются; результат кэшируется на 5 минут.
    pub async fn list_versions(&self) -> Result<Value, String> {
        let repo = self.repo();
        if !plugins::catalog::valid_repo(&repo) {
            return Err("Репозиторий должен быть в формате владелец/имя".into());
        }
        {
            let cache = self.versions.lock().unwrap();
            if let Some(cached) = cache.as_ref() {
                if cached.repo == repo && cached.checked.elapsed() < VERSIONS_TTL {
                    return Ok(json!({"repo": repo, "default_repo": crate::DEFAULT_REPO,
                        "current": crate::version(), "versions": cached.list}));
                }
            }
        }
        self.throttle("versions", Duration::from_secs(2))?;
        let required = self.required();
        let userland = detect_userland(&self.data);
        let api_base = plugins::catalog::github_api();
        let web_base = plugins::catalog::github_web();
        let list = fetch_versions_from(&api_base, &web_base, &repo, &required, userland).await?;
        *self.versions.lock().unwrap() = Some(VersionsCache {
            repo: repo.clone(),
            checked: Instant::now(),
            list: list.clone(),
        });
        Ok(json!({"repo": repo, "default_repo": crate::DEFAULT_REPO,
            "current": crate::version(), "versions": list}))
    }

    async fn candidate(&self, required: Vec<String>) -> Result<Candidate, String> {
        let repo = self.repo();
        if !plugins::catalog::valid_repo(&repo) {
            return Err("Репозиторий должен быть в формате владелец/имя".into());
        }
        let userland = detect_userland(&self.data);
        match self.candidate_api(&repo, &required, userland).await {
            Ok(candidate) => Ok(candidate),
            Err(api_err) => {
                if plugins::catalog::github_api() == "https://api.github.com" {
                    match candidate_direct_from("https://github.com", &repo, &required, userland).await {
                        Ok(candidate) => return Ok(candidate),
                        Err(direct_err) => {
                            log::debug!("обновление (прямой fallback): {direct_err}");
                        }
                    }
                }
                Err(api_err)
            }
        }
    }

    async fn candidate_api(
        &self,
        repo: &str,
        required: &[String],
        userland: Option<&str>,
    ) -> Result<Candidate, String> {
        let release: Release = serde_json::from_value(
            net::get_json(&format!(
                "{}/repos/{repo}/releases/latest",
                plugins::catalog::github_api()
            ))
            .await?,
        )
        .map_err(|_| "Некорректный ответ о релизе")?;
        let find = |name: &str| -> Result<&str, String> {
            release
                .assets
                .iter()
                .find(|a| a.name == name)
                .map(|a| a.browser_download_url.as_str())
                .ok_or_else(|| format!("В релизе нет {name}"))
        };
        let manifest = net::download(find("rust-builds.json")?, 256 << 10).await?;
        let builds: Builds =
            serde_json::from_slice(&manifest).map_err(|_| "Некорректный каталог Rust-сборок")?;
        if release.tag_name.trim_start_matches('v') != builds.version {
            return Err("Версия каталога не совпадает с релизом".into());
        }
        let build = select(&builds.builds, jarvis_station::arch(), required)
            .ok_or("В релизе нет сборки ровно с выбранными Rust-модулями")?;
        let catalog = net::download(find("SHA256SUMS")?, 256 << 10).await?;
        let catalog_str = std::str::from_utf8(&catalog).map_err(|_| "Некорректный SHA256SUMS")?;
        let digest = jarvis_station::checksum(catalog_str, &build.asset)
            .ok_or("В SHA256SUMS нет контрольной суммы сборки")?;
        let opt_asset = |name: &str| -> Option<(String, String)> {
            let url = find(name).ok()?;
            let sum = jarvis_station::checksum(catalog_str, name)?;
            Some((url.into(), sum))
        };
        let tap = userland.and_then(|ul| opt_asset(&format!("vqe_tap-{ul}.so")));
        let vqe = userland.and_then(|ul| opt_asset(&format!("jarvis-vqe-{ul}")));
        let bio = userland.and_then(|ul| opt_asset(&format!("jarvis-bio-{ul}")));
        let jarvisd_sh = opt_asset("jarvisd.sh");
        Ok(Candidate {
            image: Image {
                format: IDENTITY.into(),
                version: builds.version,
                arch: build.arch.clone(),
                modules: build.modules.clone(),
            },
            url: find(&build.asset)?.into(),
            digest,
            notes: trim_release_notes(release.body.as_deref().unwrap_or(""), MAX_NOTES_CHARS),
            tap,
            vqe,
            bio,
            jarvisd_sh,
        })
    }

    fn write_companion_atomic(
        &self,
        target: &Path,
        bytes: &[u8],
        expected_digest: &str,
    ) -> bool {
        let fname = target.file_name().and_then(|s| s.to_str()).unwrap_or("companion");
        let part = self.data.join(format!("{fname}.new"));
        let wrote = (|| -> std::io::Result<()> {
            use std::io::Write;
            let mut opts = std::fs::OpenOptions::new();
            opts.write(true).create(true).truncate(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                opts.mode(0o755);
            }
            let mut f = opts.open(&part)?;
            f.write_all(bytes)?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                f.set_permissions(std::fs::Permissions::from_mode(0o755))?;
            }
            f.sync_all()
        })();
        if wrote.is_err() {
            let _ = std::fs::remove_file(&part);
            return false;
        }
        let ok_digest = jarvis_station::sha256(&part).is_ok_and(|got| got == expected_digest);
        if !ok_digest || std::fs::rename(&part, target).is_err() {
            let _ = std::fs::remove_file(&part);
            return false;
        }
        let _ = jarvis_station::sync_dir(&self.data);
        true
    }

    async fn update_elf_companion(
        &self,
        target_name: &str,
        url: &str,
        expected_digest: &str,
        max_bytes: usize,
        log_msg: &str,
    ) {
        let target = self.data.join(target_name);
        if jarvis_station::sha256(&target).is_ok_and(|cur| cur == expected_digest) {
            return;
        }
        let Ok(bytes) = net::download(url, max_bytes).await else {
            return;
        };
        if bytes.len() < 5 || &bytes[..4] != b"\x7fELF" {
            return;
        }
        if self.write_companion_atomic(&target, &bytes, expected_digest) {
            log::info!("{log_msg}");
        }
    }

    async fn update_script_companion(
        &self,
        target_name: &str,
        url: &str,
        expected_digest: &str,
    ) {
        let target = self.data.join(target_name);
        if !target.is_file() {
            return;
        }
        if jarvis_station::sha256(&target).is_ok_and(|cur| cur == expected_digest) {
            return;
        }
        let Ok(bytes) = net::download(url, 128 << 10).await else {
            return;
        };
        if !bytes.starts_with(b"#!/bin/sh") || bytes.contains(&b'\r') {
            return;
        }
        if self.write_companion_atomic(&target, &bytes, expected_digest) {
            log::info!("обновление: скрипт {target_name} обновлён");
        }
    }

    pub async fn check(&self) -> Result<(), String> {
        let result = self.candidate(self.required()).await;
        let mut s = self.status.lock().unwrap();
        s.checked = Some(Instant::now());
        let result = match result {
            Ok(candidate) => {
                s.candidate = Some(candidate);
                s.error.clear();
                Ok(())
            }
            Err(error) => {
                s.candidate = None;
                s.error = error.clone();
                Err(error)
            }
        };
        result
    }

    pub async fn install_build(&self, module: Option<&str>) -> Result<(), String> {
        let _guard = self
            .operation
            .try_lock()
            .map_err(|_| "Обновление уже идёт")?;
        self.require_supervisor(module)?;
        self.status.lock().unwrap().busy = "скачиваю обновление".into();
        let result = async {
            let mut required = self.required();
            if let Some(id) = module {
                required.push(id.to_string());
            }
            let candidate = self.candidate(required).await?;
            if !self.can_apply(&candidate.image) {
                return Err(if module.is_some() {
                    "Для этой версии ядра сборка модуля ещё не опубликована"
                } else {
                    "Обновлений нет"
                }
                .into());
            }
            let path = std::env::temp_dir()
                .join(format!("jarvis-update-{}", crate::settings::rand_hex(6)));
            let result = async {
                // Ядро весит 11 МБ, общей минуты медленному интернету не хватает.
                let mut response = net::fetch(&candidate.url, std::time::Duration::from_secs(900), None)
                    .await
                    .map_err(|e| net::short(&e))?
                    .error_for_status()
                    .map_err(|e| net::short(&e))?;
                let mut file = tokio::fs::File::create(&path)
                    .await
                    .map_err(|e| e.to_string())?;
                let mut received = 0u64;
                while let Some(chunk) = response.chunk().await.map_err(|e| net::short(&e))? {
                    received += chunk.len() as u64;
                    if received > MAX_BINARY {
                        return Err("Сборка больше 32 МБ".into());
                    }
                    file.write_all(&chunk).await.map_err(|e| e.to_string())?;
                }
                file.flush().await.map_err(|e| e.to_string())?;
                drop(file);
                if module.is_none()
                    && (std::env::var_os("JARVIS_READY_PATH").is_some()
                        || self.data.join("jarvisd.sh").is_file())
                {
                    if let Some((tap_url, tap_digest)) = &candidate.tap {
                        self.update_elf_companion(
                            "vqe_tap.so",
                            tap_url,
                            tap_digest,
                            512 << 10,
                            "микрофон: vqe_tap.so обновлён — перезагрузите колонку, чтобы применить",
                        )
                        .await;
                    }
                    if let Some((vqe_url, vqe_digest)) = &candidate.vqe {
                        self.update_elf_companion(
                            "jarvis-vqe",
                            vqe_url,
                            vqe_digest,
                            512 << 10,
                            "автономный режим: jarvis-vqe установлен/обновлён",
                        )
                        .await;
                    }
                    if let Some((bio_url, bio_digest)) = &candidate.bio {
                        self.update_elf_companion(
                            "jarvis-bio",
                            bio_url,
                            bio_digest,
                            512 << 10,
                            "биометрия: jarvis-bio установлен/обновлён",
                        )
                        .await;
                    }
                    if let Some((sh_url, sh_digest)) = &candidate.jarvisd_sh {
                        self.update_script_companion("jarvisd.sh", sh_url, sh_digest).await;
                    }
                }
                self.stage(&path, Some(&candidate), module).await
            }
            .await;
            let _ = tokio::fs::remove_file(path).await;
            result
        }
        .await;
        self.status.lock().unwrap().busy.clear();
        result
    }

    /// Ручная установка выбранной версии из репозитория (в том числе понижение как откат).
    /// Модель доверия прежняя: HTTPS GitHub API, SHA256SUMS релиза и `core-info` перед стадией.
    pub async fn install_version(&self, version: &str) -> Result<(), String> {
        let version = normalize_direct_version(version);
        if !valid_direct_version(version) {
            return Err("Неверный формат версии".into());
        }
        let _guard = self
            .operation
            .try_lock()
            .map_err(|_| "Обновление уже идёт")?;
        self.require_supervisor(None)?;
        self.throttle("install", Duration::from_secs(2))?;
        self.status.lock().unwrap().busy = "скачиваю обновление".into();
        let result = async {
            let repo = self.repo();
            if !plugins::catalog::valid_repo(&repo) {
                return Err("Репозиторий должен быть в формате владелец/имя".into());
            }
            let required = self.required();
            let userland = detect_userland(&self.data);
            let api_base = plugins::catalog::github_api();
            let web_base = plugins::catalog::github_web();
            let candidate = match candidate_version_at(
                &api_base,
                &web_base,
                &repo,
                version,
                &required,
                userland,
            )
            .await
            {
                Ok(candidate) => candidate,
                Err(api_err) => {
                    if api_base.trim_end_matches('/') == "https://api.github.com" {
                        match candidate_direct_download(
                            &web_base,
                            &repo,
                            Some(version),
                            &required,
                            userland,
                        )
                        .await
                        {
                            Ok(candidate) => candidate,
                            Err(direct_err) => {
                                log::debug!("обновление версии (прямой fallback): {direct_err}");
                                return Err(api_err);
                            }
                        }
                    } else {
                        return Err(api_err);
                    }
                }
            };
            if candidate.image.version != version {
                return Err("Версия каталога не совпадает с релизом".into());
            }
            let path = std::env::temp_dir()
                .join(format!("jarvis-update-{}", crate::settings::rand_hex(6)));
            let dl = async {
                let api = api_base.clone();
                let web = web_base.clone();
                let client = update_client(&api, &web)?;
                let mut response = client
                    .get(&candidate.url)
                    .timeout(Duration::from_secs(300))
                    .send()
                    .await
                    .map_err(|e| net::short(&e))?
                    .error_for_status()
                    .map_err(|e| net::short(&e))?;
                let mut file = tokio::fs::File::create(&path)
                    .await
                    .map_err(|e| e.to_string())?;
                let mut received = 0u64;
                while let Some(chunk) = response.chunk().await.map_err(|e| net::short(&e))? {
                    received += chunk.len() as u64;
                    if received > MAX_BINARY {
                        return Err("Сборка больше 32 МБ".into());
                    }
                    file.write_all(&chunk).await.map_err(|e| e.to_string())?;
                }
                file.flush().await.map_err(|e| e.to_string())?;
                drop(file);
                if std::env::var_os("JARVIS_READY_PATH").is_some()
                    || self.data.join("jarvisd.sh").is_file()
                {
                    if let Some((tap_url, tap_digest)) = &candidate.tap {
                        self.update_elf_companion(
                            "vqe_tap.so",
                            tap_url,
                            tap_digest,
                            512 << 10,
                            "микрофон: vqe_tap.so обновлён — перезагрузите колонку, чтобы применить",
                        )
                        .await;
                    }
                    if let Some((vqe_url, vqe_digest)) = &candidate.vqe {
                        self.update_elf_companion(
                            "jarvis-vqe",
                            vqe_url,
                            vqe_digest,
                            512 << 10,
                            "автономный режим: jarvis-vqe установлен/обновлён",
                        )
                        .await;
                    }
                    if let Some((bio_url, bio_digest)) = &candidate.bio {
                        self.update_elf_companion(
                            "jarvis-bio",
                            bio_url,
                            bio_digest,
                            512 << 10,
                            "биометрия: jarvis-bio установлен/обновлён",
                        )
                        .await;
                    }
                    if let Some((sh_url, sh_digest)) = &candidate.jarvisd_sh {
                        self.update_script_companion("jarvisd.sh", sh_url, sh_digest).await;
                    }
                }
                self.stage(&path, Some(&candidate), None).await
            }
            .await;
            let _ = tokio::fs::remove_file(path).await;
            dl
        }
        .await;
        self.status.lock().unwrap().busy.clear();
        result
    }

    pub async fn upload(
        &self,
        data: axum::body::Bytes,
        module: Option<&str>,
    ) -> Result<(), String> {
        let _guard = self
            .operation
            .try_lock()
            .map_err(|_| "Обновление уже идёт")?;
        self.require_supervisor(module)?;
        let path =
            std::env::temp_dir().join(format!("jarvis-upload-{}", crate::settings::rand_hex(6)));
        let written = tokio::fs::write(&path, &data)
            .await
            .map_err(|e| e.to_string());
        drop(data);
        let result = match written {
            Ok(()) => self.stage(&path, None, module).await,
            Err(e) => Err(e),
        };
        let _ = tokio::fs::remove_file(path).await;
        result
    }

    fn require_supervisor(&self, module: Option<&str>) -> Result<(), String> {
        if std::env::var_os("JARVIS_READY_PATH").is_some() {
            if self.data.join(PENDING).exists() {
                return Err("Сборка уже ждёт перезапуска".into());
            }
            return Ok(());
        }
        if let Some(next) = self.legacy_next_path() {
            if module.is_some() {
                return Err(
                    "Для установки Rust-модуля сначала обновите службу запуска установщиком".into(),
                );
            }
            if next.exists() {
                return Err("Сборка уже ждёт перезапуска".into());
            }
            return Ok(());
        }
        Err("Сначала обновите службу запуска установщиком".into())
    }

    async fn stage(
        &self,
        path: &Path,
        official: Option<&Candidate>,
        module: Option<&str>,
    ) -> Result<(), String> {
        let digest = jarvis_station::sha256(path).map_err(|e| e.to_string())?;
        if official.is_some_and(|candidate| candidate.digest != digest) {
            return Err("Контрольная сумма не совпала".into());
        }
        let image = identify(path).await?;
        let mut expected = self.required();
        if let Some(id) = module {
            if !expected.iter().any(|m| m == id) {
                expected.push(id.to_owned());
            }
        }
        if let Some(candidate) = official {
            if candidate.image.version != image.version
                || !same_modules(&candidate.image.modules, &image.modules)
            {
                return Err("Сборка отличается от каталога релиза".into());
            }
        }
        if !same_modules(&expected, &image.modules) {
            return Err(
                "Загруженная сборка должна содержать ровно установленные и выбранные Rust-модули"
                    .into(),
            );
        }
        // Хук сам проверяет, умеет ли ядро фильтровать DNS, поэтому обновлению он не помеха.
        if let Err(e) = crate::dns::restore_hook(&self.data) {
            log::warn!("DNS: {e}");
        }
        if std::env::var_os("JARVIS_READY_PATH").is_some() {
            let pending = Pending {
                version: image.version,
                sha256: digest,
                module: module.map(str::to_owned),
            };
            let next = self.data.join(NEXT);
            let saved = self.data.join(PREVIOUS);
            if saved.exists() {
                std::fs::remove_file(saved)
                    .or_else(|e| {
                        if e.kind() == std::io::ErrorKind::NotFound {
                            Ok(())
                        } else {
                            Err(e)
                        }
                    })
                    .map_err(|e| e.to_string())?;
            }
            let copied = (|| -> std::io::Result<()> {
                std::fs::copy(path, &next)?;
                std::fs::File::open(&next)?.sync_all()?;
                jarvis_station::atomic(
                    &self.data.join(PENDING),
                    &serde_json::to_vec(&pending).map_err(std::io::Error::other)?,
                )
            })();
            if let Err(error) = copied {
                if !self.data.join(PENDING).exists() {
                    let _ = std::fs::remove_file(next);
                }
                return Err(error.to_string());
            }
        } else if let Some(next) = self.legacy_next_path() {
            if module.is_some() {
                return Err(
                    "Для установки Rust-модуля сначала обновите службу запуска установщиком".into(),
                );
            }
            if let Some(parent) = next.parent() {
                std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
            }
            let part = next.with_extension("next.part");
            let copied = (|| -> std::io::Result<()> {
                std::fs::copy(path, &part)?;
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    std::fs::set_permissions(&part, std::fs::Permissions::from_mode(0o755))?;
                }
                std::fs::File::open(&part)?.sync_all()?;
                std::fs::rename(&part, &next)
            })();
            if let Err(error) = copied {
                let _ = std::fs::remove_file(&part);
                return Err(error.to_string());
            }
        } else {
            return Err("Сначала обновите службу запуска установщиком".into());
        }
        let _ = std::fs::remove_file(self.data.join(FAILURE));
        self.store.resave();
        self.host.resave();
        if let Err(e) = crate::secrets::open_files(&self.data) {
            log::warn!("секреты: ключи остались зашифрованными: {e}");
        }
        let host = self.host.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(800)).await;
            crate::home::save_now();
            let _ = tokio::time::timeout(Duration::from_secs(5), host.stop_all()).await;
            crate::led::release_for_exit();
            std::process::exit(0);
        });
        Ok(())
    }
}

fn update_client(api_base: &str, web_base: &str) -> Result<reqwest::Client, String> {
    let api = api_base.to_owned();
    let web = web_base.to_owned();
    net::client_with_redirect_check(move |url| asset_url_allowed(url.as_str(), &api, &web))
}

fn asset_url_allowed(raw: &str, api_base: &str, web_base: &str) -> bool {
    let Ok(url) = reqwest::Url::parse(raw) else {
        return false;
    };
    if !url.username().is_empty() || url.password().is_some() {
        return false;
    }
    let Some(host) = url.host_str().map(str::to_ascii_lowercase) else {
        return false;
    };
    let configured = |base: &str| {
        reqwest::Url::parse(base).ok().is_some_and(|b| {
            b.scheme() == url.scheme()
                && b.host_str().map(str::to_ascii_lowercase).as_deref() == Some(host.as_str())
                && b.port_or_known_default() == url.port_or_known_default()
        })
    };
    if configured(api_base) || configured(web_base) {
        return true;
    }
    if url.scheme() != "https" {
        return false;
    }
    matches!(
        host.as_str(),
        "github.com" | "api.github.com" | "objects.githubusercontent.com" | "githubusercontent.com"
    ) || host.ends_with(".githubusercontent.com")
}

fn has_companion(assets: &[Asset], base: &str, userland: Option<&str>, suffix: &str) -> bool {
    match userland {
        Some(ul) => assets
            .iter()
            .any(|a| a.name == format!("{base}-{ul}{suffix}")),
        None => assets.iter().any(|a| {
            a.name.starts_with(&format!("{base}-")) && a.name.ends_with(suffix)
        }),
    }
}

async fn candidate_from_release(
    client: &reqwest::Client,
    release: Release,
    required: &[String],
    userland: Option<&str>,
    api_base: &str,
    web_base: &str,
    expected: Option<&str>,
) -> Result<Candidate, String> {
    let tag = release.tag_name.trim();
    let version = tag.strip_prefix('v').unwrap_or(tag);
    if let Some(expected) = expected {
        if version != expected {
            return Err("Версия каталога не совпадает с релизом".into());
        }
    }
    let find = |name: &str| -> Result<&str, String> {
        let url = release
            .assets
            .iter()
            .find(|a| a.name == name)
            .map(|a| a.browser_download_url.as_str())
            .ok_or_else(|| format!("В релизе нет {name}"))?;
        if !asset_url_allowed(url, api_base, web_base) {
            return Err("Ссылка на файл релиза не с GitHub".into());
        }
        Ok(url)
    };
    let manifest =
        net::download_with(client, find("rust-builds.json")?, MAX_API_BYTES).await?;
    let builds: Builds =
        serde_json::from_slice(&manifest).map_err(|_| "Некорректный каталог Rust-сборок")?;
    if version != builds.version {
        return Err("Версия каталога не совпадает с релизом".into());
    }
    let build = select(&builds.builds, jarvis_station::arch(), required)
        .ok_or("Нет сборки под установленные модули")?;
    let catalog = net::download_with(client, find("SHA256SUMS")?, MAX_API_BYTES).await?;
    let catalog_str = std::str::from_utf8(&catalog).map_err(|_| "Некорректный SHA256SUMS")?;
    let digest = jarvis_station::checksum(catalog_str, &build.asset)
        .ok_or("В SHA256SUMS нет контрольной суммы сборки")?;
    let opt_asset = |name: &str| -> Option<(String, String)> {
        let url = find(name).ok()?;
        let sum = jarvis_station::checksum(catalog_str, name)?;
        Some((url.into(), sum))
    };
    let tap = userland.and_then(|ul| opt_asset(&format!("vqe_tap-{ul}.so")));
    let vqe = userland.and_then(|ul| opt_asset(&format!("jarvis-vqe-{ul}")));
    let bio = userland.and_then(|ul| opt_asset(&format!("jarvis-bio-{ul}")));
    let jarvisd_sh = opt_asset("jarvisd.sh");
    Ok(Candidate {
        image: Image {
            format: IDENTITY.into(),
            version: builds.version,
            arch: build.arch.clone(),
            modules: build.modules.clone(),
        },
        url: find(&build.asset)?.into(),
        digest,
        notes: trim_release_notes(release.body.as_deref().unwrap_or(""), MAX_NOTES_CHARS),
        tap,
        vqe,
        bio,
        jarvisd_sh,
    })
}

async fn candidate_version_at(
    api_base: &str,
    web_base: &str,
    repo: &str,
    version: &str,
    required: &[String],
    userland: Option<&str>,
) -> Result<Candidate, String> {
    if !valid_direct_version(version) || !plugins::catalog::valid_repo(repo) {
        return Err("Неверный формат версии".into());
    }
    let client = update_client(api_base, web_base)?;
    let url = format!(
        "{}/repos/{repo}/releases/tags/v{version}",
        api_base.trim_end_matches('/')
    );
    let raw = net::get_json_with(
        &client,
        &url,
        MAX_GITHUB_API_BYTES,
        Duration::from_secs(15),
    )
    .await
    .map_err(|error| {
        if error.contains("404") {
            "Версия не найдена в репозитории".into()
        } else {
            error
        }
    })?;
    let release: Release =
        serde_json::from_value(raw).map_err(|_| "Некорректный ответ о релизе".to_string())?;
    candidate_from_release(
        &client,
        release,
        required,
        userland,
        api_base,
        web_base,
        Some(version),
    )
    .await
}

async fn fetch_versions_from(
    api_base: &str,
    web_base: &str,
    repo: &str,
    required: &[String],
    userland: Option<&str>,
) -> Result<Vec<Value>, String> {
    use futures_util::stream::{self, StreamExt};
    let url = format!(
        "{}/repos/{repo}/releases?per_page={MAX_RELEASES}",
        api_base.trim_end_matches('/')
    );
    let client = update_client(api_base, web_base)?;
    let raw = net::get_json_with(
        &client,
        &url,
        MAX_GITHUB_API_BYTES,
        Duration::from_secs(12),
    )
    .await
    .map_err(|error| {
        if error.contains("404") {
            "Репозиторий не найден или недоступен".into()
        } else {
            error
        }
    })?;
    let releases: Vec<Release> =
        serde_json::from_value(raw).map_err(|_| "Некорректный ответ со списком релизов".to_string())?;
    let mut valid = Vec::new();
    for release in releases.into_iter().take(MAX_RELEASES) {
        let tag = release.tag_name.trim().to_string();
        let Some(version) = tag.strip_prefix('v') else {
            continue;
        };
        if !valid_direct_version(version) {
            continue;
        }
        let version = version.to_string();
        valid.push((release, version));
    }
    let items = stream::iter(valid.into_iter().map(|(release, version)| {
        let required = required.to_vec();
        let userland = userland.map(str::to_owned);
        let api_base = api_base.to_string();
        let web_base = web_base.to_string();
        let client = client.clone();
        async move {
            let has_companions = json!({
                "vqe_tap": has_companion(&release.assets, "vqe_tap", userland.as_deref(), ".so"),
                "jarvis_vqe": has_companion(&release.assets, "jarvis-vqe", userland.as_deref(), ""),
                "jarvis_bio": has_companion(&release.assets, "jarvis-bio", userland.as_deref(), ""),
                "jarvisd_sh": release.assets.iter().any(|a| a.name == "jarvisd.sh"),
            });
            let find = |name: &str| release.assets.iter().find(|a| a.name == name);
            let manifest = find("rust-builds.json");
            let sums = find("SHA256SUMS");
            let (compatible, reason) = match (manifest, sums) {
                (None, _) => (false, Some("В релизе нет rust-builds.json".to_string())),
                (_, None) => (false, Some("В релизе нет SHA256SUMS".to_string())),
                (Some(manifest), Some(sums)) => {
                    if !asset_url_allowed(&manifest.browser_download_url, &api_base, &web_base)
                        || !asset_url_allowed(&sums.browser_download_url, &api_base, &web_base)
                    {
                        (false, Some("Ссылка на файлы релиза не с GitHub".to_string()))
                    } else {
                        let fetched = tokio::time::timeout(
                            Duration::from_secs(10),
                            net::download_with(
                                &client,
                                &manifest.browser_download_url,
                                MAX_API_BYTES,
                            ),
                        )
                        .await;
                        match fetched {
                            Ok(Ok(bytes)) => match serde_json::from_slice::<Builds>(&bytes) {
                                Ok(builds) if builds.version == version => {
                                    if select(&builds.builds, jarvis_station::arch(), &required)
                                        .is_some()
                                    {
                                        (true, None)
                                    } else {
                                        (
                                            false,
                                            Some(
                                                "Нет сборки под эту архитектуру и модули".to_string(),
                                            ),
                                        )
                                    }
                                }
                                Ok(_) => (
                                    false,
                                    Some("Версия каталога не совпадает с релизом".to_string()),
                                ),
                                Err(_) => (
                                    false,
                                    Some("Некорректный каталог Rust-сборок".to_string()),
                                ),
                            },
                            Ok(Err(error)) => {
                                (false, Some(format!("Каталог сборок недоступен: {error}")))
                            }
                            Err(_) => (
                                false,
                                Some("Каталог сборок не скачался вовремя".to_string()),
                            ),
                        }
                    }
                }
            };
            let mut entry = json!({
                "version": version,
                "tag": release.tag_name.trim(),
                "notes": trim_release_notes(release.body.as_deref().unwrap_or(""), MAX_NOTES_CHARS),
                "published_at": release.published_at,
                "prerelease": release.prerelease,
                "compatible": compatible,
                "has_companions": has_companions,
            });
            if let Some(reason) = reason {
                entry["reason"] = json!(reason);
            }
            entry
        }
    }))
    .buffered(4)
    .collect::<Vec<Value>>()
    .await;
    Ok(items)
}


async fn candidate_direct_download(
    base: &str,
    repo: &str,
    expected: Option<&str>,
    required: &[String],
    userland: Option<&str>,
) -> Result<Candidate, String> {
    let base = base.trim_end_matches('/');
    let client = update_client(base, base)?;
    let manifest_url = match expected {
        Some(version) => format!("{base}/{repo}/releases/download/v{version}/rust-builds.json"),
        None => format!("{base}/{repo}/releases/latest/download/rust-builds.json"),
    };
    let manifest = net::download_with(&client, &manifest_url, MAX_API_BYTES).await?;
    let builds: Builds =
        serde_json::from_slice(&manifest).map_err(|_| "Некорректный каталог Rust-сборок")?;
    if !valid_direct_version(&builds.version) {
        return Err("Некорректная версия каталога".into());
    }
    if let Some(expected) = expected {
        if builds.version != expected {
            return Err("Версия каталога не совпадает с релизом".into());
        }
    }
    let ver = &builds.version;
    let build = select(&builds.builds, jarvis_station::arch(), required)
        .ok_or("Нет сборки под установленные модули")?;
    let catalog = net::download_with(
        &client,
        &format!("{base}/{repo}/releases/download/v{ver}/SHA256SUMS"),
        MAX_API_BYTES,
    )
    .await?;
    let catalog_str = std::str::from_utf8(&catalog).map_err(|_| "Некорректный SHA256SUMS")?;
    let digest = jarvis_station::checksum(catalog_str, &build.asset)
        .ok_or("В SHA256SUMS нет контрольной суммы сборки")?;
    let opt_direct = |name: &str| -> Option<(String, String)> {
        let sum = jarvis_station::checksum(catalog_str, name)?;
        Some((format!("{base}/{repo}/releases/download/v{ver}/{name}"), sum))
    };
    let tap = userland.and_then(|ul| opt_direct(&format!("vqe_tap-{ul}.so")));
    let vqe = userland.and_then(|ul| opt_direct(&format!("jarvis-vqe-{ul}")));
    let bio = userland.and_then(|ul| opt_direct(&format!("jarvis-bio-{ul}")));
    let jarvisd_sh = opt_direct("jarvisd.sh");
    Ok(Candidate {
        image: Image {
            format: IDENTITY.into(),
            version: ver.clone(),
            arch: build.arch.clone(),
            modules: build.modules.clone(),
        },
        url: format!("{base}/{repo}/releases/download/v{ver}/{}", build.asset),
        digest,
        notes: String::new(),
        tap,
        vqe,
        bio,
        jarvisd_sh,
    })
}


async fn candidate_direct_from(
    base: &str,
    repo: &str,
    required: &[String],
    userland: Option<&str>,
) -> Result<Candidate, String> {
    let base = base.trim_end_matches('/');
    let manifest = net::download(
        &format!("{base}/{repo}/releases/latest/download/rust-builds.json"),
        256 << 10,
    )
    .await?;
    let builds: Builds =
        serde_json::from_slice(&manifest).map_err(|_| "Некорректный каталог Rust-сборок")?;
    if !valid_direct_version(&builds.version) {
        return Err("Некорректная версия каталога".into());
    }
    let ver = &builds.version;
    let build = select(&builds.builds, jarvis_station::arch(), required)
        .ok_or("В релизе нет сборки ровно с выбранными Rust-модулями")?;
    let catalog = net::download(
        &format!("{base}/{repo}/releases/download/v{ver}/SHA256SUMS"),
        256 << 10,
    )
    .await?;
    let catalog_str = std::str::from_utf8(&catalog).map_err(|_| "Некорректный SHA256SUMS")?;
    let digest = jarvis_station::checksum(catalog_str, &build.asset)
        .ok_or("В SHA256SUMS нет контрольной суммы сборки")?;
    let opt_direct = |name: &str| -> Option<(String, String)> {
        let sum = jarvis_station::checksum(catalog_str, name)?;
        Some((format!("{base}/{repo}/releases/download/v{ver}/{name}"), sum))
    };
    let tap = userland.and_then(|ul| opt_direct(&format!("vqe_tap-{ul}.so")));
    let vqe = userland.and_then(|ul| opt_direct(&format!("jarvis-vqe-{ul}")));
    let bio = userland.and_then(|ul| opt_direct(&format!("jarvis-bio-{ul}")));
    let jarvisd_sh = opt_direct("jarvisd.sh");
    Ok(Candidate {
        image: Image {
            format: IDENTITY.into(),
            version: ver.clone(),
            arch: build.arch.clone(),
            modules: build.modules.clone(),
        },
        url: format!("{base}/{repo}/releases/download/v{ver}/{}", build.asset),
        digest,
        notes: String::new(),
        tap,
        vqe,
        bio,
        jarvisd_sh,
    })
}

pub(crate) fn same_modules(left: &[String], right: &[String]) -> bool {
    left.len() == right.len()
        && left.iter().all(|id| right.contains(id))
        && right.iter().all(|id| left.contains(id))
}

fn select<'a>(builds: &'a [Build], arch: &str, required: &[String]) -> Option<&'a Build> {
    builds
        .iter()
        .filter(|b| {
            b.arch == arch
                && (1..=MAX_BINARY).contains(&b.bytes)
                && b.asset.starts_with("jarvisd-")
                && same_modules(&b.modules, required)
        })
        .min_by_key(|b| b.bytes)
}

async fn identify(path: &Path) -> Result<Image, String> {
    let bytes = tokio::fs::metadata(path)
        .await
        .map_err(|e| e.to_string())?
        .len();
    if !(1 << 20..=MAX_BINARY).contains(&bytes) {
        return Err("Неверный размер сборки".into());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        tokio::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))
            .await
            .map_err(|e| e.to_string())?;
    }
    let mut cmd = tokio::process::Command::new(path);
    let output = tokio::time::timeout(
        Duration::from_secs(6),
        cmd.arg("core-info").kill_on_drop(true).output(),
    )
    .await
    .map_err(|_| "Проверка сборки заняла слишком много времени")?
    .map_err(|_| "Сборка не запускается на колонке")?;
    let image: Image =
        serde_json::from_slice(&output.stdout).map_err(|_| "Ожидается сборка ядра Rust")?;
    if !output.status.success()
        || image.format != IDENTITY
        || image.arch != jarvis_station::arch()
        || image.version.is_empty()
    {
        return Err("Неподходящая сборка ядра".into());
    }
    Ok(image)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn error_text<T>(result: Result<T, String>) -> String {
        match result {
            Ok(_) => panic!("ожидалась ошибка"),
            Err(error) => error,
        }
    }
    #[test]
    fn published_jarvisd_sh_still_runs_legacy_installs() {
        // Ядро 0.10.36+ ставит этот скрипт обновлением и на колонки без jarvis-supervisor (#101).
        let script = include_str!("../../../station/jarvisd.sh");
        assert!(script.contains("apply_update") && script.contains("jarvisd.next"), "старая схема обновления");
        assert!(script.contains("legacy_loop"), "запуск без jarvis-supervisor");
        assert!(script.contains("no_alice_on") && script.contains("jarvis-vqe"), "режим без Алисы");
        assert!(!script.contains('\r'));
    }

    #[test]
    fn selects_only_the_exact_installed_module_set() {
        let mk = |arch: &str, bytes, ids: &[&str]| Build {
            arch: arch.into(),
            asset: format!("jarvisd-{arch}-{bytes}"),
            bytes,
            modules: ids.iter().map(|id| id.to_string()).collect(),
        };
        let builds = [
            mk("arm64", 100, &[]),
            mk("arm64", 200, &["vpn", "training"]),
            mk("armv7", 10, &["training"]),
        ];
        assert_eq!(select(&builds, "arm64", &[]).unwrap().bytes, 100);
        assert_eq!(
            select(&builds, "arm64", &["training".into(), "vpn".into()])
                .unwrap()
                .bytes,
            200
        );
        assert!(select(&builds, "arm64", &["training".into()]).is_none());
        assert!(select(&builds, "arm64", &["unavailable".into()]).is_none());
    }

    #[test]
    fn detects_legacy_jarvisd_sh_only_with_apply_update() {
        let dir =
            std::env::temp_dir().join(format!("jarvis-upd-{}", crate::settings::rand_hex(6)));
        std::fs::create_dir_all(&dir).unwrap();
        let store = Store::open(dir.join("settings.json")).unwrap();
        let host = crate::plugins::Host::new(dir.clone(), crate::plugins::Hooks::default());
        let updater = Updater::new(dir.clone(), store, host);

        assert!(updater.legacy_next_path().is_none());

        std::fs::write(dir.join("jarvisd.sh"), "exec \"$D/jarvis-supervisor\"").unwrap();
        assert!(updater.legacy_next_path().is_none());

        std::fs::write(
            dir.join("jarvisd.sh"),
            "apply_update() { cp \"$RUN/jarvisd.next\" \"$D/jarvisd\"; }",
        )
        .unwrap();
        assert_eq!(
            updater.legacy_next_path(),
            Some(PathBuf::from("/tmp/jarvisd/jarvisd.next"))
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn detects_elf_userland_and_validates_versions() {
        let dir = std::env::temp_dir().join(format!("jarvis-elf-{}", crate::settings::rand_hex(6)));
        std::fs::create_dir_all(&dir).unwrap();
        let bin = dir.join("vqe_tap.so");
        std::fs::write(&bin, b"\x7fELF\x01\x01\x01\x00").unwrap();
        assert_eq!(detect_userland_in(&[bin.as_path()]), Some("armhf"));
        std::fs::write(&bin, b"\x7fELF\x02\x01\x01\x00").unwrap();
        assert_eq!(detect_userland_in(&[bin.as_path()]), Some("arm64"));
        std::fs::write(&bin, b"not-elf").unwrap();
        assert_eq!(detect_userland_in(&[bin.as_path()]), None);
        assert!(valid_direct_version("0.10.27"));
        assert!(valid_direct_version("0.10.27-rc1"));
        assert!(!valid_direct_version("../0.10.27"));
        assert!(!valid_direct_version("0.10.27/evil"));
        assert!(!valid_direct_version(""));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn direct_fallback_resolves_build_and_tap() {
        use axum::{Router, routing::get};

        let arch = jarvis_station::arch();
        let asset = format!("jarvisd-{arch}");
        let hex_core = "a".repeat(64);
        let hex_tap = "b".repeat(64);
        let hex_vqe = "c".repeat(64);
        let hex_bio = "d".repeat(64);
        let hex_sh = "e".repeat(64);
        let manifest = json!({
            "version": "0.10.27",
            "builds": [{"arch": arch, "asset": asset, "modules": [], "bytes": 1234567}]
        })
        .to_string();
        let sums = format!(
            "{hex_core}  {asset}\n{hex_tap}  vqe_tap-arm64.so\n{hex_vqe}  jarvis-vqe-arm64\n{hex_bio}  jarvis-bio-arm64\n{hex_sh}  jarvisd.sh\n"
        );

        let app = Router::new()
            .route(
                "/newfpv/YaJarvis/releases/latest/download/rust-builds.json",
                get(move || async move { manifest }),
            )
            .route(
                "/newfpv/YaJarvis/releases/download/v0.10.27/SHA256SUMS",
                get(move || async move { sums }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let c = candidate_direct_from(
            &format!("http://{addr}"),
            "newfpv/YaJarvis",
            &[],
            Some("arm64"),
        )
        .await
        .unwrap();
        assert_eq!(c.image.version, "0.10.27");
        assert_eq!(c.digest, hex_core);
        assert_eq!(
            c.url,
            format!("http://{addr}/newfpv/YaJarvis/releases/download/v0.10.27/{asset}")
        );
        assert_eq!(
            c.tap,
            Some((
                format!("http://{addr}/newfpv/YaJarvis/releases/download/v0.10.27/vqe_tap-arm64.so"),
                hex_tap
            ))
        );
        assert_eq!(
            c.vqe,
            Some((
                format!("http://{addr}/newfpv/YaJarvis/releases/download/v0.10.27/jarvis-vqe-arm64"),
                hex_vqe
            ))
        );
        assert_eq!(
            c.bio,
            Some((
                format!("http://{addr}/newfpv/YaJarvis/releases/download/v0.10.27/jarvis-bio-arm64"),
                hex_bio
            ))
        );
        assert_eq!(
            c.jarvisd_sh,
            Some((
                format!("http://{addr}/newfpv/YaJarvis/releases/download/v0.10.27/jarvisd.sh"),
                hex_sh
            ))
        );
        server.abort();
    }

    #[tokio::test]
    async fn companion_updaters_verify_sha256_elf_and_lf_scripts() {
        use axum::{Router, routing::get};
        use sha2::{Digest, Sha256};

        let dir = std::env::temp_dir().join(format!("jarvis-comp-{}", crate::settings::rand_hex(6)));
        std::fs::create_dir_all(&dir).unwrap();
        let store = Store::open(dir.join("settings.json")).unwrap();
        let host = crate::plugins::Host::new(dir.clone(), crate::plugins::Hooks::default());
        let updater = Updater::new(dir.clone(), store, host);

        let valid_elf = b"\x7fELF\x02\x01\x01\x00test-vqe";
        let valid_elf_hex = format!("{:x}", Sha256::digest(valid_elf));
        let bad_elf = b"not-elf-binary";
        let bad_elf_hex = format!("{:x}", Sha256::digest(bad_elf));

        let valid_sh = b"#!/bin/sh\necho ok\n";
        let valid_sh_hex = format!("{:x}", Sha256::digest(valid_sh));
        let crlf_sh = b"#!/bin/sh\r\necho crlf\r\n";
        let crlf_sh_hex = format!("{:x}", Sha256::digest(crlf_sh));

        let app = Router::new()
            .route("/elf-ok", get(move || async move { valid_elf.as_slice() }))
            .route("/elf-bad", get(move || async move { bad_elf.as_slice() }))
            .route("/sh-ok", get(move || async move { valid_sh.as_slice() }))
            .route("/sh-crlf", get(move || async move { crlf_sh.as_slice() }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let base = format!("http://{addr}");

        // Reject wrong digest
        updater
            .update_elf_companion("jarvis-vqe", &format!("{base}/elf-ok"), &"f".repeat(64), 4096, "vqe")
            .await;
        assert!(!dir.join("jarvis-vqe").exists());

        // Reject non-ELF payload even with matching digest
        updater
            .update_elf_companion("jarvis-vqe", &format!("{base}/elf-bad"), &bad_elf_hex, 4096, "vqe")
            .await;
        assert!(!dir.join("jarvis-vqe").exists());

        // Accept valid ELF with matching digest
        updater
            .update_elf_companion("jarvis-vqe", &format!("{base}/elf-ok"), &valid_elf_hex, 4096, "vqe")
            .await;
        assert_eq!(std::fs::read(dir.join("jarvis-vqe")).unwrap(), valid_elf);

        // Script updater skips if jarvisd.sh does not exist
        updater
            .update_script_companion("jarvisd.sh", &format!("{base}/sh-ok"), &valid_sh_hex)
            .await;
        assert!(!dir.join("jarvisd.sh").exists());

        // Script updater rejects CRLF and wrong hash, updates on valid LF script
        std::fs::write(dir.join("jarvisd.sh"), "#!/bin/sh\necho old\n").unwrap();
        updater
            .update_script_companion("jarvisd.sh", &format!("{base}/sh-crlf"), &crlf_sh_hex)
            .await;
        assert_eq!(std::fs::read_to_string(dir.join("jarvisd.sh")).unwrap(), "#!/bin/sh\necho old\n");

        updater
            .update_script_companion("jarvisd.sh", &format!("{base}/sh-ok"), &valid_sh_hex)
            .await;
        assert_eq!(std::fs::read(dir.join("jarvisd.sh")).unwrap(), valid_sh);

        server.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn trim_release_notes_keeps_long_changelog_and_cuts_at_line_boundary() {
        let long = format!("# Релиз\n\n{}", "п".repeat(6000));
        assert_eq!(trim_release_notes(&long, MAX_NOTES_CHARS), long);

        let multi = "Первая строка\n- **Вторая строка полностью**\n- **Недорезанная строка";
        let cut = trim_release_notes(multi, 52);
        assert_eq!(cut, "Первая строка\n- **Вторая строка полностью**\n\n…");

        let single = "Длинная строка без переносов";
        let cut_single = trim_release_notes(single, 14);
        assert_eq!(cut_single, "Длинная строка…");
    }

    #[test]
    fn only_trusted_https_release_asset_urls_are_allowed() {
        assert!(asset_url_allowed(
            "https://github.com/newfpv/YaJarvis/releases/download/v0.12.0/rust-builds.json",
            "https://api.github.com",
            "https://github.com"
        ));
        assert!(asset_url_allowed(
            "https://objects.githubusercontent.com/github-production-release-asset/x",
            "https://api.github.com",
            "https://github.com"
        ));
        assert!(asset_url_allowed(
            "http://127.0.0.1:1234/dl/rust-builds.json",
            "http://127.0.0.1:1234",
            "http://127.0.0.1:1234"
        ));
        assert!(!asset_url_allowed(
            "http://github.com/newfpv/YaJarvis/releases/download/v0.12.0/rust-builds.json",
            "https://api.github.com",
            "https://github.com"
        ));
        assert!(!asset_url_allowed(
            "https://github.com.evil.example/file",
            "https://api.github.com",
            "https://github.com"
        ));
        assert!(!asset_url_allowed(
            "https://user:pass@github.com/file",
            "https://api.github.com",
            "https://github.com"
        ));
        assert!(!asset_url_allowed(
            "http://127.0.0.1:9999/file",
            "https://api.github.com",
            "https://github.com"
        ));
    }

    #[tokio::test]
    async fn list_versions_marks_compatibility_from_manifest_without_downloading_binaries() {
        use axum::{Router, routing::get};

        let arch = jarvis_station::arch();
        let wrong_arch = if arch == "armv7" { "arm64" } else { "armv7" };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let base = format!("http://{addr}");
        let release_json = |tag: &str, body: &str, assets: Vec<Value>, prerelease: bool| {
            json!({
                "tag_name": tag,
                "body": body,
                "assets": assets,
                "prerelease": prerelease,
                "published_at": "2026-12-20T10:00:00Z"
            })
        };
        let good_assets = vec![
            json!({"name": "jarvisd-arm64", "browser_download_url": format!("{base}/dl/0.12.0/jarvisd-arm64")}),
            json!({"name": "vqe_tap-arm64.so", "browser_download_url": format!("{base}/dl/0.12.0/vqe_tap-arm64.so")}),
            json!({"name": "jarvis-vqe-arm64", "browser_download_url": format!("{base}/dl/0.12.0/jarvis-vqe-arm64")}),
            json!({"name": "jarvis-bio-arm64", "browser_download_url": format!("{base}/dl/0.12.0/jarvis-bio-arm64")}),
            json!({"name": "jarvisd.sh", "browser_download_url": format!("{base}/dl/0.12.0/jarvisd.sh")}),
            json!({"name": "rust-builds.json", "browser_download_url": format!("{base}/dl/0.12.0/rust-builds.json")}),
            json!({"name": "SHA256SUMS", "browser_download_url": format!("{base}/dl/0.12.0/SHA256SUMS")}),
        ];
        let wrong_assets = vec![
            json!({"name": "rust-builds.json", "browser_download_url": format!("{base}/dl/0.11.9/rust-builds.json")}),
            json!({"name": "SHA256SUMS", "browser_download_url": format!("{base}/dl/0.11.9/SHA256SUMS")}),
        ];
        let missing_sums_assets = vec![
            json!({"name": "rust-builds.json", "browser_download_url": format!("{base}/dl/0.11.8/rust-builds.json")}),
        ];
        let releases = json!([
            release_json("v0.12.0", "# 0.12.0\n\nНовости", good_assets, false),
            release_json("v0.11.9", "Без сборки", wrong_assets, true),
            release_json("v0.11.8", "Без сумм", missing_sums_assets, false),
            release_json("weird-tag", "Плохой тег", vec![], false),
        ]);
        let good_manifest = json!({
            "version": "0.12.0",
            "builds": [{"arch": arch, "asset": "jarvisd-x", "modules": [], "bytes": 1234567}]
        })
        .to_string();
        let wrong_manifest = json!({
            "version": "0.11.9",
            "builds": [{"arch": wrong_arch, "asset": "jarvisd-x", "modules": [], "bytes": 1234567}]
        })
        .to_string();
        let app = Router::new()
            .route(
                "/repos/test/repo/releases",
                get(move || {
                    let releases = releases.clone();
                    async move { axum::Json(releases) }
                }),
            )
            .route(
                "/dl/0.12.0/rust-builds.json",
                get(move || {
                    let good_manifest = good_manifest.clone();
                    async move { good_manifest }
                }),
            )
            .route(
                "/dl/0.11.9/rust-builds.json",
                get(move || {
                    let wrong_manifest = wrong_manifest.clone();
                    async move { wrong_manifest }
                }),
            )
            .route("/dl/0.11.9/SHA256SUMS", get(|| async { "" }))
            .route("/dl/0.11.8/rust-builds.json", get(|| async { "{}" }));
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let list = fetch_versions_from(
            &base,
            &base,
            "test/repo",
            &[],
            Some("arm64"),
        )
        .await
        .unwrap();
        assert_eq!(list.len(), 3, "плохой тег отфильтрован");
        assert_eq!(list[0]["version"], "0.12.0");
        assert_eq!(list[0]["tag"], "v0.12.0");
        assert_eq!(list[0]["compatible"], true);
        assert_eq!(list[0]["prerelease"], false);
        assert_eq!(list[0]["published_at"], "2026-12-20T10:00:00Z");
        assert!(list[0]["notes"].as_str().unwrap().contains("Новости"));
        assert_eq!(list[0]["has_companions"]["vqe_tap"], true);
        assert_eq!(list[0]["has_companions"]["jarvis_vqe"], true);
        assert_eq!(list[0]["has_companions"]["jarvis_bio"], true);
        assert_eq!(list[0]["has_companions"]["jarvisd_sh"], true);
        assert!(list[0].get("reason").is_none());

        assert_eq!(list[1]["version"], "0.11.9");
        assert_eq!(list[1]["compatible"], false);
        assert_eq!(list[1]["prerelease"], true);
        assert!(list[1]["reason"].as_str().unwrap().contains("Нет сборки под"));

        assert_eq!(list[2]["version"], "0.11.8");
        assert_eq!(list[2]["compatible"], false);
        assert!(list[2]["reason"].as_str().unwrap().contains("SHA256SUMS"));
        server.abort();
    }

    #[tokio::test]
    async fn release_list_accepts_realistic_multi_megabyte_github_payload() {
        use axum::{Router, routing::get};

        let long_body = "ж".repeat(70_000);
        let assets = || -> Vec<Value> {
            (0..30)
                .map(|i| {
                    let url = format!(
                        "https://github.com/newfpv/YaJarvis/releases/download/v0.12.0/asset-{i}.bin"
                    );
                    json!({
                        "name": format!("asset-{i}.bin"),
                        "browser_download_url": url
                    })
                })
                .collect()
        };
        let releases: Vec<Value> = (0..30)
            .map(|i| {
                json!({
                    "tag_name": format!("v0.{}.0", 30 - i),
                    "body": long_body,
                    "assets": assets(),
                    "prerelease": false,
                    "published_at": "2026-12-20T10:00:00Z"
                })
            })
            .collect();
        let payload = serde_json::to_string(&releases).unwrap();
        assert!(payload.len() > 2_000_000, "payload {}", payload.len());
        assert!(payload.len() > MAX_API_BYTES);
        assert!(payload.len() < MAX_GITHUB_API_BYTES);
        assert!(MAX_GITHUB_API_BYTES > 2_067_654);

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = Router::new().route(
            "/repos/test/repo/releases",
            get(move || {
                let payload = payload.clone();
                async move { payload }
            }),
        );
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let list = fetch_versions_from(
            &format!("http://{addr}"),
            &format!("http://{addr}"),
            "test/repo",
            &[],
            Some("arm64"),
        )
        .await
        .unwrap();
        assert_eq!(list.len(), 30);
        assert_eq!(list[0]["version"], "0.30.0");
        assert_eq!(list[0]["compatible"], false);
        assert!(list[0]["notes"].as_str().unwrap().chars().count() <= MAX_NOTES_CHARS + 2);
        server.abort();
    }

    #[tokio::test]
    async fn update_downloads_follow_only_allowed_redirects() {
        use axum::{
            Router,
            response::Redirect,
            routing::get,
        };
        use std::sync::atomic::{AtomicBool, Ordering};

        let evil_hit = Arc::new(AtomicBool::new(false));
        let evil_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let evil_addr = evil_listener.local_addr().unwrap();
        let evil_flag = evil_hit.clone();
        let evil_app = Router::new().route(
            "/secret",
            get(move || {
                let flag = evil_flag.clone();
                async move {
                    flag.store(true, Ordering::SeqCst);
                    "secret"
                }
            }),
        );
        let evil_server = tokio::spawn(async move {
            axum::serve(evil_listener, evil_app).await.unwrap();
        });
        let evil_url = format!("http://{evil_addr}/secret");

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = Router::new()
            .route(
                "/allow",
                get(|| async { Redirect::temporary("/final") }),
            )
            .route("/final", get(|| async { "ok" }))
            .route(
                "/api-allow",
                get(|| async { Redirect::temporary("/api-final") }),
            )
            .route(
                "/api-final",
                get(|| async { axum::Json(json!({"ok": true})) }),
            )
            .route(
                "/blocked",
                get(move || {
                    let target = evil_url.clone();
                    async move { Redirect::temporary(&target) }
                }),
            );
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let base = format!("http://{addr}");
        let client = update_client(&base, &base).unwrap();

        let ok = net::download_with(&client, &format!("{base}/allow"), 64)
            .await
            .unwrap();
        assert_eq!(ok, b"ok");
        let value = net::get_json_with(
            &client,
            &format!("{base}/api-allow"),
            1024,
            Duration::from_secs(5),
        )
        .await
        .unwrap();
        assert_eq!(value["ok"], true);

        let error = error_text(
            net::download_with(&client, &format!("{base}/blocked"), 64).await,
        );
        assert!(
            error.contains("недоверенный") || error.contains("редирект"),
            "ожидалась ошибка редиректа: {error}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!evil_hit.load(Ordering::SeqCst), "запрос на запрещённый хост прошёл");
        server.abort();
        evil_server.abort();
    }

    #[tokio::test]
    async fn install_stage_rejects_checksum_mismatch_before_identify() {
        let dir = std::env::temp_dir().join(format!("jarvis-sha-{}", crate::settings::rand_hex(6)));
        std::fs::create_dir_all(&dir).unwrap();
        let store = Store::open(dir.join("settings.json")).unwrap();
        let host = crate::plugins::Host::new(dir.clone(), crate::plugins::Hooks::default());
        let updater = Updater::new(dir.clone(), store, host);
        let path = dir.join("fake-binary");
        std::fs::write(&path, b"not-a-real-elf").unwrap();
        let candidate = Candidate {
            image: Image {
                format: IDENTITY.into(),
                version: "0.12.0".into(),
                arch: jarvis_station::arch().into(),
                modules: Vec::new(),
            },
            url: "https://github.com/newfpv/YaJarvis/releases/download/v0.12.0/jarvisd".into(),
            digest: "0".repeat(64),
            notes: String::new(),
            tap: None,
            vqe: None,
            bio: None,
            jarvisd_sh: None,
        };
        assert_eq!(
            updater.stage(&path, Some(&candidate), None).await.unwrap_err(),
            "Контрольная сумма не совпала"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn install_version_validates_and_checks_busy_or_supervisor() {
        let dir =
            std::env::temp_dir().join(format!("jarvis-ver-{}", crate::settings::rand_hex(6)));
        std::fs::create_dir_all(&dir).unwrap();
        let store = Store::open(dir.join("settings.json")).unwrap();
        let host = crate::plugins::Host::new(dir.clone(), crate::plugins::Hooks::default());
        let updater = Updater::new(dir.clone(), store, host);
        assert_eq!(
            updater.install_version("../evil").await.unwrap_err(),
            "Неверный формат версии"
        );
        {
            let _busy = updater.operation.try_lock().unwrap();
            assert_eq!(
                updater.install_version("0.11.8").await.unwrap_err(),
                "Обновление уже идёт"
            );
            // Ведущий v нормализуется до проверки формата.
            assert_eq!(
                updater.install_version("v0.11.8").await.unwrap_err(),
                "Обновление уже идёт"
            );
        }
        assert_eq!(
            updater.install_version("0.11.8").await.unwrap_err(),
            "Сначала обновите службу запуска установщиком"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn version_candidate_and_direct_fallback_check_manifest_and_tag() {
        use axum::{Router, routing::get};

        let arch = jarvis_station::arch();
        let asset = format!("jarvisd-{arch}");
        let hex_core = "a".repeat(64);
        let manifest = json!({
            "version": "0.12.0",
            "builds": [{"arch": arch, "asset": asset, "modules": [], "bytes": 1234567}]
        })
        .to_string();
        let sums = format!("{hex_core}  {asset}\n");
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let base = format!("http://{addr}");
        let release = json!({
            "tag_name": "v0.12.0",
            "body": "# 0.12.0\n\nЗаметки",
            "assets": [
                {"name": "rust-builds.json", "browser_download_url": format!("{base}/dl/v0.12.0/rust-builds.json")},
                {"name": "SHA256SUMS", "browser_download_url": format!("{base}/dl/v0.12.0/SHA256SUMS")},
                {"name": asset, "browser_download_url": format!("{base}/dl/v0.12.0/{asset}")},
            ]
        });
        let manifest_route = manifest.clone();
        let manifest_for_mismatch = manifest.clone();
        let manifest_for_release = manifest.clone();
        let sums_route = sums.clone();
        let sums_for_release = sums.clone();
        let asset_route = asset.clone();
        let dl_asset_route = format!("/dl/v0.12.0/{asset_route}");
        let app = Router::new()
            .route(
                "/repos/test/repo/releases/tags/v0.12.0",
                get(move || {
                    let release = release.clone();
                    async move { axum::Json(release) }
                }),
            )
            .route(
                "/test/repo/releases/download/v0.12.0/rust-builds.json",
                get(move || {
                    let manifest_route = manifest_route.clone();
                    async move { manifest_route }
                }),
            )
            .route(
                "/test/repo/releases/download/v0.12.0/SHA256SUMS",
                get(move || {
                    let sums_route = sums_route.clone();
                    async move { sums_route }
                }),
            )
            // Для проверки несовпадения версии: тот же манифест под другим тегом.
            .route(
                "/test/repo/releases/download/v0.11.0/rust-builds.json",
                get(move || {
                    let manifest = manifest_for_mismatch.clone();
                    async move { manifest }
                }),
            )
            .route(
                "/dl/v0.12.0/rust-builds.json",
                get(move || {
                    let manifest = manifest_for_release.clone();
                    async move { manifest }
                }),
            )
            .route(
                "/dl/v0.12.0/SHA256SUMS",
                get(move || {
                    let sums = sums_for_release.clone();
                    async move { sums }
                }),
            )
            .route(dl_asset_route.as_str(), get(move || async { "" }));
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let candidate =
            candidate_version_at(&base, &base, "test/repo", "0.12.0", &[], Some("arm64"))
                .await
                .unwrap();
        assert_eq!(candidate.image.version, "0.12.0");
        assert_eq!(candidate.digest, hex_core);
        assert_eq!(candidate.url, format!("{base}/dl/v0.12.0/{asset}"));
        assert_eq!(candidate.notes, "# 0.12.0\n\nЗаметки");

        let missing = error_text(
            candidate_version_at(&base, &base, "test/repo", "9.9.9", &[], None).await,
        );
        assert!(missing.contains("Версия не найдена"), "{missing}");

        let direct = candidate_direct_download(&base, "test/repo", Some("0.12.0"), &[], None)
            .await
            .unwrap();
        assert_eq!(direct.image.version, "0.12.0");
        assert_eq!(direct.digest, hex_core);
        let mismatch = error_text(
            candidate_direct_download(&base, "test/repo", Some("0.11.0"), &[], None).await,
        );
        assert!(
            mismatch.contains("не совпадает"),
            "ожидалась ошибка версии каталога: {mismatch}"
        );
        server.abort();
    }
}
