<script>
  import SettingSelect from "#components/SettingSelect.svelte";
  import { onMount } from "svelte";
  import { api, icon, toast, upload, waitRestart } from "#helpers/core.js";
  import { ask } from "#helpers/ask.js";
  import { renderMarkdown } from "#helpers/markdown.js";
  import styles from "./Updates.module.css";

  const controller = new AbortController();
  const { signal } = controller;
  let update = $state.raw(null);
  let loadError = $state("");
  let pending = $state("");
  let repoDraft = $state("");
  let repoError = $state("");
  let versionsData = $state.raw(null);
  let versionsError = $state("");
  let versionsLoading = $state(false);
  let selectedVersion = $state("");

  const AUTO = [
    ["auto", "Ядро Джарвиса", "Новая версия ставится сама, Джарвис перезапускается за 20 секунд"],
    ["auto_official", "Официальные плагины", "Погода, музыка, умный дом и другие плагины YaJarvis"],
  ];
  let releasesUrl = $derived(
    update?.repo ? `https://github.com/${update.repo}/releases` : "https://github.com/newfpv/YaJarvis/releases"
  );
  let releaseUrl = $derived(
    update?.repo && update?.latest ? `https://github.com/${update.repo}/releases/tag/v${update.latest}` : releasesUrl
  );
  let cleanNotes = $derived(stripLeadingTitle(update?.notes, update?.latest));
  let versions = $derived(Array.isArray(versionsData?.versions) ? versionsData.versions : []);
  let currentVersion = $derived(String(versionsData?.current ?? update?.version ?? "").replace(/^v/i, ""));
  let selected = $derived(versions.find((item) => item.version === selectedVersion) ?? null);
  let selectedNotes = $derived(stripLeadingTitle(selected?.notes, selected?.version));
  let selectedIsRollback = $derived(!!selected && compareVersions(selected.version, currentVersion) < 0);

  onMount(() => {
    // Список версий грузится только по явному нажатию: при выключенной проверке
    // обновлений открытие вкладки не должно обращаться к GitHub.
    void load();
    return () => controller.abort();
  });

  function stripLeadingTitle(raw, latest) {
    const text = String(raw ?? "").trim();
    if (!text) return "";
    const lines = text.split(/\r?\n/);
    const first = lines[0]?.trim() || "";
    const ver = String(latest ?? "").trim().replace(/^v/i, "");
    if (/^#{1,3}\s+/.test(first) && ver && first.toLowerCase().includes(ver.toLowerCase())) {
      return lines.slice(1).join("\n").trim();
    }
    return text;
  }

  // Та же проверка, что и на сервере: только владелец/имя без URL и лишних слэшей.
  function validRepo(value) {
    const parts = String(value ?? "").split("/");
    if (parts.length !== 2) return false;
    return parts.every((part) =>
      part.length > 0 && part.length <= 100 &&
      /^[A-Za-z0-9_.-]+$/.test(part) && part !== "." && part !== ".."
    );
  }

  function comparePrerelease(left, right) {
    if (left === right) return 0;
    if (!left) return 1;
    if (!right) return -1;
    const tokens = (value) =>
      String(value)
        .split(/(\d+)/)
        .filter(Boolean)
        .map((part) => (/^\d+$/.test(part) ? Number.parseInt(part, 10) : part.toLowerCase()));
    const a = tokens(left);
    const b = tokens(right);
    for (let i = 0; i < Math.max(a.length, b.length); i++) {
      if (i >= a.length) return -1;
      if (i >= b.length) return 1;
      const x = a[i];
      const y = b[i];
      if (typeof x === "number" && typeof y === "number") {
        if (x !== y) return x - y;
      } else {
        const xs = String(x);
        const ys = String(y);
        if (xs !== ys) return xs.localeCompare(ys);
      }
    }
    return 0;
  }

  function compareVersions(left, right) {
    const parse = (value) => {
      const clean = String(value ?? "").trim().replace(/^v/i, "");
      const dash = clean.indexOf("-");
      const core = dash === -1 ? clean : clean.slice(0, dash);
      const pre = dash === -1 ? "" : clean.slice(dash + 1);
      return { parts: core.split(".").map((n) => Number.parseInt(n, 10) || 0), pre };
    };
    const a = parse(left);
    const b = parse(right);
    for (let i = 0; i < Math.max(a.parts.length, b.parts.length); i++) {
      const diff = (a.parts[i] || 0) - (b.parts[i] || 0);
      if (diff) return diff;
    }
    return comparePrerelease(a.pre, b.pre);
  }

  async function load() {
    try {
      update = await api("GET", "/api/update", undefined, { signal });
      if (signal.aborted) return;
      repoDraft = update?.repo ?? "";
    } catch (error) {
      if (!signal.aborted) loadError = error.message;
    }
  }

  async function loadVersions() {
    if (versionsLoading) return;
    versionsLoading = true;
    versionsError = "";
    try {
      const data = await api("GET", "/api/update/versions", undefined, { signal });
      if (signal.aborted) return;
      versionsData = data;
      const list = Array.isArray(data?.versions) ? data.versions : [];
      if (!list.some((item) => item.version === selectedVersion)) {
        const preferred = list.find((item) => item.compatible) || list[0];
        selectedVersion = preferred?.version ?? "";
      }
    } catch (error) {
      if (!signal.aborted) {
        versionsError = error.message;
        versionsData = null;
        selectedVersion = "";
      }
    } finally {
      versionsLoading = false;
    }
  }

  async function run(operation, action) {
    if (pending) return;
    pending = operation;
    try {
      await action();
    } catch (error) {
      if (!signal.aborted) toast(error.message, true);
    } finally {
      pending = "";
    }
  }

  function savePreferences(changes, message) {
    void run("preferences", async () => {
      const next = await api("PUT", "/api/update", changes);
      if (signal.aborted) return;
      update = next && typeof next === "object" && "version" in next ? next : { ...update, ...changes };
      toast(message);
    });
  }

  function saveRepo() {
    const value = repoDraft.trim();
    if (!validRepo(value)) {
      repoError = "Репозиторий должен быть в формате владелец/имя";
      return;
    }
    repoError = "";
    void run("repo", async () => {
      const next = await api("PUT", "/api/update", { repo: value });
      if (signal.aborted) return;
      update = next;
      repoDraft = update?.repo ?? value;
      versionsData = null;
      versionsError = "";
      selectedVersion = "";
      toast("Репозиторий обновлений сохранён");
    });
  }

  function resetRepo() {
    repoError = "";
    void run("repo", async () => {
      const next = await api("PUT", "/api/update", { repo: "" });
      if (signal.aborted) return;
      update = next;
      repoDraft = update?.repo ?? update?.default_repo ?? "";
      versionsData = null;
      versionsError = "";
      selectedVersion = "";
      toast("Репозиторий сброшен на стандартный");
    });
  }

  function setAuto(key, title, on) {
    // Без проверки нечего ставить: включая автообновление, включаем и проверку.
    savePreferences(on ? { [key]: on, check: true } : { [key]: on }, `${title}: ${on ? "обновляются сами" : "вручную"}`);
  }

  function setCheck(on) {
    savePreferences({ check: on }, on ? "Буду сообщать о новых версиях" : "Проверка обновлений выключена");
  }

  function setStats(stats) {
    savePreferences({ stats }, stats ? "Счётчик включён" : "Счётчик выключен");
  }

  function checkNow() {
    void run("check", async () => {
      const next = await api("POST", "/api/update/check");
      if (!signal.aborted) update = next;
    });
  }

  function install() {
    void run("install", async () => {
      await api("POST", "/api/update/install");
      await waitRestart("Обновление скачано — Джарвис перезапускается");
    });
  }

  async function installVersion() {
    const version = selected?.version;
    if (!version || !selected?.compatible) return;
    const prompt = selectedIsRollback
      ? `Откатить Джарвис до версии ${version}? Текущая версия ${currentVersion} будет заменена.`
      : `Установить версию ${version}? Колонка перезапустится.`;
    const ok = await ask({
      text: `${prompt}\n\nСборки не подписаны — ставьте только версии из доверенного репозитория.`,
      ok: selectedIsRollback ? "Откатить" : "Установить",
    });
    if (!ok) return;
    void run("install", async () => {
      await api("POST", "/api/update/install", { version });
      await waitRestart(`Версия ${version} скачана — Джарвис перезапускается`);
    });
  }

  function installFile(event) {
    const input = event.currentTarget;
    const file = input.files[0];
    input.value = "";
    if (!file) return;
    void run("upload", async () => {
      toast("Загружаю на колонку…");
      await upload("PUT", "/api/update/upload", file);
      await waitRestart("Файл принят — Джарвис перезапускается");
    });
  }
</script>

<div class="updates">
  {#if loadError}
    <p class="err" role="alert">{loadError}</p>
  {:else if update}
    <section class="sec">
      <div class="sec-h"><h2>Версия Джарвиса</h2><p>Прошивка колонки, ручное обновление и проверка релизов</p></div>
      <div class="sec-b">
        <div class="f">
          <label for="upd-check">Текущая версия</label>
          <span class="ctl upd-ctl">
            <button id="upd-check" class="btn" type="button" disabled={!!pending} onclick={checkNow}>
              {@html icon("refresh")}
              {pending === "check" ? "Проверяю…" : "Проверить"}
            </button>
            <label class={["btn ghost upd-file", styles.file]} data-tip={`Поставить файл ${update.asset} с компьютера`}>
              {@html icon("upload")}
              Файлом…
              <input type="file" disabled={!!pending} onchange={installFile}>
            </label>
            <a class="btn ghost" href={releasesUrl} target="_blank" rel="noopener noreferrer" data-tip="Все релизы на GitHub">
              GitHub {@html icon("ext")}
            </a>
          </span>
          <small class="upd-ver">
            <strong class="mono">{update.version}</strong>
            {#if update.busy}
              <span class={[styles.pill, styles.pillBusy]}><span class="spin"></span>{update.busy}…</span>
            {:else if update.available}
              <span class={[styles.pill, styles.pillAccent]}>Доступна {update.latest}</span>
            {:else if update.latest}
              <span class={[styles.pill, styles.pillOk]}>Актуальная</span>
            {/if}
            {#if update.checked}<span>· проверено {update.checked}</span>{/if}
            {#if update.previous}<span>· предыдущая сборка сохранена</span>{/if}
          </small>
          <small>Через «Файлом…» можно установить новую сборку или откатиться на прошлую версию (скачайте <span class="mono">{update.asset}</span> из релизов GitHub). Сборки не подписаны — проверяются только SHA-256 и <span class="mono">core-info</span>.</small>
        </div>

        {#if update.error}
          <p class="err" role="alert">{update.error}</p>
        {/if}

        {#if update.available}
          <div class="f">
            <label for="upd-install">Доступна версия {update.latest}</label>
            <button id="upd-install" class="btn primary" type="button" disabled={!!pending} onclick={install}>
              {pending === "install" ? "Скачиваю…" : `Обновить до ${update.latest}`}
            </button>
            <small>Обновление по воздуху · <a href={releaseUrl} target="_blank" rel="noopener noreferrer">Страница релиза ↗</a></small>
          </div>
        {/if}

        {#if cleanNotes}
          <div class="f upd-notes-row">
            <span class="lbl">Что нового{update.latest ? ` в ${update.latest}` : ""}</span>
            <div class={styles.notes}>{@html renderMarkdown(cleanNotes)}</div>
          </div>
        {/if}
      </div>
    </section>

    <section class="sec">
      <div class="sec-h"><h2>Репозиторий обновлений</h2><p>Откуда колонка берёт релизы, проверку версий и установку по воздуху</p></div>
      <div class="sec-b">
        <form class={["f", styles.repoForm]} onsubmit={(event) => { event.preventDefault(); saveRepo(); }}>
          <label for="upd-repo">Репозиторий GitHub</label>
          <div class={styles.repoRow}>
            <input id="upd-repo" type="text" inputmode="text" autocomplete="off" autocapitalize="off" spellcheck="false"
              placeholder="newfpv/YaJarvis" maxlength="201" aria-describedby="upd-repo-hint"
              aria-invalid={repoError ? "true" : "false"} bind:value={repoDraft}
              disabled={!!pending || !!update.busy} />
            <button class="btn primary" type="submit" disabled={!!pending || !!update.busy || repoDraft.trim() === (update.repo ?? "")}>Сохранить</button>
            <button class="btn ghost" type="button" disabled={!!pending || !!update.busy} onclick={resetRepo}>Сбросить на стандартный</button>
          </div>
          {#if repoError}
            <p class="err" role="alert">{repoError}</p>
          {/if}
          <small id="upd-repo-hint">Формат <span class="mono">владелец/имя</span>, сейчас <span class="mono">{update.repo || update.default_repo || "newfpv/YaJarvis"}</span>. Сборки не подписаны — доверяйте только своему репозиторию: колонка исполняет скачанный файл для проверки <span class="mono">core-info</span> до установки.</small>
          <small class={styles.warning}>После смены репозитория найденное обновление и ошибка сбрасываются. Уже скачанная сборка, ждущая перезапуска, не меняется.</small>
        </form>
      </div>
    </section>

    <section class="sec">
      <div class="sec-h"><h2>Доступные версии</h2><p>Ручной выбор версии из репозитория, в том числе откат на предыдущую сборку</p></div>
      <div class="sec-b">
        <div class="f">
          <div class={styles.versionToolbar}>
            <button class="btn ghost" type="button" disabled={versionsLoading || !!pending} onclick={loadVersions}>
              {@html icon("refresh")}
              {versionsLoading ? "Загружаю…" : (versionsData ? "Обновить список" : "Загрузить список")}
            </button>
            {#if currentVersion}<small>Текущая: <span class="mono">{currentVersion}</span></small>{/if}
          </div>

          {#if versionsError}
            <p class="err" role="alert">{versionsError}</p>
            <small>Список версий недоступен. Можно скачать файл <span class="mono">{update.asset}</span> из релизов и установить кнопкой «Файлом…».</small>
          {:else if versionsData && versions.length === 0}
            <p class="note" role="status">В этом репозитории пока нет подходящих релизов.</p>
          {:else if versionsData}
            <label for="upd-version">Версия для установки</label>
            <select id="upd-version" aria-describedby="upd-version-hint" bind:value={selectedVersion}
              disabled={!!pending || !!update.busy || versionsLoading}>
              {#each versions as item (item.version)}
                <option value={item.version} disabled={!item.compatible}>
                  {item.version}{item.version === currentVersion ? " · текущая" : ""}{item.compatible ? "" : ` · несовместима: ${item.reason || "нет сборки"}`}{item.prerelease ? " · предварительная" : ""}
                </option>
              {/each}
            </select>
            <small id="upd-version-hint">Совместимость проверяется по <span class="mono">rust-builds.json</span> и <span class="mono">SHA256SUMS</span> для текущей архитектуры и модулей; бинарники заранее не скачиваются.</small>

            {#if selected}
              <div class={styles.versionMeta}>
                {#if selected.version === currentVersion}
                  <span class={[styles.pill, styles.pillOk]}>Текущая</span>
                {/if}
                {#if selected.compatible}
                  <span class={[styles.pill, styles.pillAccent]}>Совместима</span>
                {:else}
                  <span class={[styles.pill, styles.pillBusy]}>Нет сборки под модули</span>
                {/if}
                {#if selected.prerelease}
                  <span class={[styles.pill, styles.pillBusy]}>Предварительная</span>
                {/if}
                {#if selected.published_at}
                  <span class={styles.versionDate}>{String(selected.published_at).slice(0, 10)}</span>
                {/if}
              </div>

              {#if !selected.compatible}
                <p class="err" role="alert">{selected.reason || "Нет сборки под установленные модули"}</p>
              {:else if selected.version === currentVersion}
                <small>Эта версия уже установлена. Выберите другую для обновления или отката.</small>
              {:else}
                <div class={styles.versionActions}>
                  <button id="upd-install-version" class="btn primary" type="button" disabled={!!pending || !!update.busy} onclick={installVersion}>
                    {pending === "install" ? "Скачиваю…" : (selectedIsRollback ? `Откатить до ${selected.version}` : `Установить ${selected.version}`)}
                  </button>
                </div>
                <small>{selectedIsRollback ? "Понижение версии разрешено как ручной откат." : "После установки колонка перезапустится."} Перед заменой supervisor сохранит текущую сборку для автоматического отката.</small>
              {/if}

              {#if selectedNotes}
                <div class={styles.notes}>{@html renderMarkdown(selectedNotes)}</div>
              {/if}
            {/if}
          {:else}
            <p class="note" role="status">{versionsLoading ? "Загружаю список версий…" : "Нажмите «Загрузить список», чтобы увидеть релизы репозитория."}</p>
          {/if}
        </div>
      </div>
    </section>

    <section class="sec">
      <div class="sec-h"><h2>Автообновление</h2><p>Проверка расписания и ночная установка с 3 до 6 утра</p></div>
      <div class="sec-b">
        <div class="f">
          <label for="upd-notify">Сообщать о новых версиях</label>
          <SettingSelect id="upd-notify" label="Сообщать о новых версиях" value={!!update.check} disabled={!!pending}
            onchange={setCheck} />
          <small>{update.repo ? "Раз в 6 часов колонка смотрит GitHub и показывает на главной, что вышло." : "Укажите репозиторий обновлений или выберите файл с компьютера."}</small>
        </div>
        {#each AUTO as [key, title, hint] (key)}
          <div class="f">
            <label for={"upd-" + key}>{title}</label>
            <SettingSelect id={"upd-" + key} label={title} value={!!update.check && !!update[key]} disabled={!!pending}
              onchange={(on) => setAuto(key, title, on)} />
            <small>{hint}</small>
          </div>
        {/each}
        <div class="f">
          <label for="upd-stats">Счётчик установок</label>
          <SettingSelect id="upd-stats" label="Счётчик установок" value={update.stats} disabled={!!pending}
            onchange={setStats} />
          <small>При первом запуске и обновлении колонка один раз запрашивает пустой файл на GitHub по модели и версии — без IP-адресов, ключей и идентификаторов.</small>
        </div>
      </div>
    </section>
  {:else}
    <p class="note">Загружаю сведения об обновлениях…</p>
  {/if}
</div>

<style>
  .updates {display:grid;gap:0}
  .upd-ctl {width:auto !important;flex-wrap:wrap !important}
  .upd-ver {display:flex;align-items:center;gap:8px;flex-wrap:wrap}
  .upd-ver strong {color:var(--fg);font-size:13px}
  .upd-file {position:relative;cursor:pointer}
  .upd-notes-row {display:grid !important;gap:8px}
</style>
