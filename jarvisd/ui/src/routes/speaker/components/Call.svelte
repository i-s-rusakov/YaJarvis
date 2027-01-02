<script>
  import { onMount } from "svelte";
  import SettingSelect from "#components/SettingSelect.svelte";
  import { api, toast } from "#helpers/core.js";
  import { speaker } from "#state/panelState.js";

  const SECURE_HINT = "Микрофон браузера работает только по HTTPS или на http://localhost. Откройте панель через SSH-туннель: ssh -L 18080:127.0.0.1:8080 root@<адрес-колонки> и зайдите на http://localhost:18080.";

  let secure = $state(true);
  let hasMic = $state(true);
  let phase = $state("idle");
  let localId = $state(null);
  let callCaller = $state("");
  let callElapsed = $state(0);
  let callRemaining = $state(0);
  let current = $state.raw(null);
  let busy = $state(false);
  let error = $state("");
  let notice = $state("");
  let muted = $state(false);
  let pttMode = $state(false);
  let holding = $state(false);
  let micLevel = $state(0);
  let newToken = $state("");
  let autoOverride = $state(null);
  let tokenOverride = $state(null);

  let ws = null;
  let audio = null;
  let pollTimer = 0;
  let tickTimer = 0;
  let pingTimer = 0;
  let pollBusy = false;
  let reconnectCount = 0;

  let wakeWord = $derived($speaker?.settings?.wake_word || "Джарвис");
  let autoAccept = $derived(
    autoOverride !== null
      ? autoOverride
      : !!($speaker?.calls?.auto_accept ?? $speaker?.settings?.calls_auto_accept),
  );
  let tokenSet = $derived(tokenOverride ? tokenOverride.set : !!$speaker?.calls?.token_set);
  let tokenTail = $derived(tokenOverride ? tokenOverride.tail : ($speaker?.calls?.token_tail || ""));

  function formatTime(seconds) {
    const total = Math.max(0, Math.floor(Number(seconds) || 0));
    const m = Math.floor(total / 60);
    const s = total % 60;
    return `${m}:${String(s).padStart(2, "0")}`;
  }

  function endReasonText(reason) {
    const reasons = {
      ended: "Звонок завершён",
      ring_timeout: "Никто не ответил — звонок отменён",
      live_timeout: "Время разговора истекло (10 минут)",
      ws_closed: "Связь с колонкой потеряна",
      ws_timeout: "Связь с колонкой потеряна — нет ответа",
      busy: "Колонка была занята, звонок завершён",
      no_mic: "Микрофон колонки не на связи",
      audio: "Не удалось запустить звук на колонке",
      audio_timeout: "Колонка не ответила",
      timer: "Звонок прерван таймером на колонке",
    };
    return reasons[reason] || "Звонок завершён";
  }

  function micErrorText(err) {
    const name = err?.name || "";
    if (name === "NotAllowedError" || name === "SecurityError") {
      return "Доступ к микрофону запрещён. Разрешите микрофон в браузере и попробуйте снова.";
    }
    if (name === "NotFoundError" || name === "DevicesNotFoundError") {
      return "Микрофон не найден. Подключите микрофон или проверьте настройки браузера.";
    }
    if (name === "NotReadableError") {
      return "Микрофон занят другим приложением.";
    }
    if (name === "NotSupportedError") {
      return "Браузер не поддерживает захват звука для звонка.";
    }
    return err?.message || "Не удалось получить доступ к микрофону";
  }

  function updateLevel(buffer) {
    const pcm = new Int16Array(buffer);
    let sum = 0;
    let count = 0;
    for (let i = 0; i < pcm.length; i += 4) {
      const v = pcm[i] / 32768;
      sum += v * v;
      count++;
    }
    const rms = Math.sqrt(sum / (count || 1));
    micLevel = Math.min(100, Math.round(rms * 320));
  }

  function sendPcm(buffer) {
    if (ws && ws.readyState === 1 && phase === "live") {
      try {
        ws.send(buffer);
      } catch {
        /* соединение закрывается — обработает onclose */
      }
    }
  }

  function releaseAudio() {
    const a = audio;
    audio = null;
    if (!a) return;
    try {
      if (a.input) a.input.port.onmessage = null;
      if (a.output) a.output.port.onmessage = null;
      a.source?.disconnect();
      a.input?.disconnect();
      a.sink?.disconnect();
      a.output?.disconnect();
    } catch {
      /* уже отключено */
    }
    try {
      a.stream?.getTracks().forEach((track) => track.stop());
    } catch {
      /* дорожки уже остановлены */
    }
    try {
      const closing = a.ctx?.close();
      if (closing && typeof closing.catch === "function") closing.catch(() => {});
    } catch {
      /* контекст уже закрыт */
    }
  }

  async function startAudio() {
    if (audio) return;
    if (!window.isSecureContext && !navigator.mediaDevices?.getUserMedia) throw new Error(SECURE_HINT);
    if (!navigator.mediaDevices?.getUserMedia) throw new Error(SECURE_HINT);
    const stream = await navigator.mediaDevices.getUserMedia({
      audio: { echoCancellation: true, noiseSuppression: true, autoGainControl: false },
    });
    let ctx;
    try {
      const AudioCtx = window.AudioContext || window.webkitAudioContext;
      if (!AudioCtx) throw new Error("Браузер не поддерживает Web Audio");
      ctx = new AudioCtx();
      if (ctx.state === "suspended") await ctx.resume();
      if (!ctx.audioWorklet) throw new Error("Браузер не поддерживает AudioWorklet");
      await ctx.audioWorklet.addModule("/call-worklet.js");
      const source = ctx.createMediaStreamSource(stream);
      const input = new AudioWorkletNode(ctx, "call-input", {
        numberOfInputs: 1,
        numberOfOutputs: 1,
        outputChannelCount: [1],
      });
      const sink = ctx.createGain();
      sink.gain.value = 0;
      source.connect(input);
      input.connect(sink);
      sink.connect(ctx.destination);
      const output = new AudioWorkletNode(ctx, "call-output", {
        numberOfInputs: 0,
        numberOfOutputs: 1,
        outputChannelCount: [1],
      });
      output.connect(ctx.destination);
      let frames = 0;
      input.port.onmessage = (event) => {
        const pcm = event.data;
        if (!(pcm instanceof ArrayBuffer)) return;
        frames++;
        if (phase === "live" && !muted && (!pttMode || holding)) {
          if (frames % 3 === 0) updateLevel(pcm);
          sendPcm(pcm);
        } else if (micLevel !== 0 && frames % 6 === 0) {
          micLevel = 0;
        }
      };
      audio = { ctx, stream, source, input, output, sink };
    } catch (err) {
      try {
        stream.getTracks().forEach((track) => track.stop());
      } catch {
        /* уже остановлено */
      }
      try {
        const closing = ctx?.close();
        if (closing && typeof closing.catch === "function") closing.catch(() => {});
      } catch {
        /* уже закрыто */
      }
      throw err;
    }
  }

  function clearTick() {
    if (tickTimer) {
      clearInterval(tickTimer);
      tickTimer = 0;
    }
  }

  function startTick() {
    clearTick();
    tickTimer = setInterval(() => {
      if (phase === "live") {
        callElapsed += 1;
        if (callRemaining > 0) callRemaining -= 1;
      }
    }, 1000);
  }

  function closeSocket() {
    if (pingTimer) {
      clearInterval(pingTimer);
      pingTimer = 0;
    }
    const socket = ws;
    ws = null;
    if (!socket) return;
    socket.onopen = null;
    socket.onmessage = null;
    socket.onerror = null;
    socket.onclose = null;
    try {
      socket.close();
    } catch {
      /* уже закрыт */
    }
  }

  function endLocal(text = "", isError = false) {
    const oldId = localId;
    localId = null;
    phase = "idle";
    reconnectCount = 0;
    clearTick();
    closeSocket();
    releaseAudio();
    muted = false;
    holding = false;
    pttMode = false;
    micLevel = 0;
    callCaller = "";
    callElapsed = 0;
    callRemaining = 0;
    if (current?.id === oldId) current = null;
    if (text) {
      if (isError) error = text;
      else notice = text;
    }
  }

  function handleSocketMessage(id, event) {
    if (typeof event.data === "string") {
      let msg;
      try {
        msg = JSON.parse(event.data);
      } catch {
        return;
      }
      if (msg.type === "state") {
        if (msg.state === "ringing") {
          if (phase !== "live") phase = "ringing";
        } else if (msg.state === "live") {
          if (phase !== "live") {
            phase = "live";
            error = "";
            notice = "";
            startTick();
          }
        } else if (msg.state === "ended") {
          endLocal(endReasonText(msg.reason), msg.reason !== "ended");
        }
      } else if (msg.type === "error" && msg.message) {
        error = msg.message;
      }
      return;
    }
    if (event.data instanceof ArrayBuffer && phase === "live" && audio?.output) {
      try {
        audio.output.port.postMessage(event.data, [event.data]);
      } catch {
        /* буфер уже занят или ворклет остановлен */
      }
    }
  }

  function startPing(id) {
    if (pingTimer) clearInterval(pingTimer);
    pingTimer = setInterval(() => {
      if (!ws || ws.readyState !== 1 || localId !== id) return;
      try {
        ws.send(JSON.stringify({ type: "ping" }));
      } catch {
        /* закроется по onclose */
      }
    }, 10000);
  }

  function openSocket(id) {
    closeSocket();
    if (localId !== id) return;
    const proto = location.protocol === "https:" ? "wss:" : "ws:";
    let socket;
    try {
      socket = new WebSocket(`${proto}//${location.host}/api/calls/${encodeURIComponent(id)}/ws`);
    } catch {
      endBeacon(id);
      endLocal("Не удалось открыть соединение с колонкой", true);
      return;
    }
    socket.binaryType = "arraybuffer";
    ws = socket;
    socket.onopen = () => {
      if (ws !== socket || localId !== id) return;
      reconnectCount = 0;
      notice = "";
      startPing(id);
      try {
        socket.send(JSON.stringify({ type: "ping" }));
      } catch {
        /* закроется по onclose */
      }
    };
    socket.onmessage = (event) => {
      if (ws !== socket || localId !== id) return;
      handleSocketMessage(id, event);
    };
    socket.onerror = () => {
      if (localId === id) error = "Ошибка соединения с колонкой";
    };
    socket.onclose = () => {
      if (ws === socket) ws = null;
      if (pingTimer) {
        clearInterval(pingTimer);
        pingTimer = 0;
      }
      if (localId !== id) return;
      if (phase === "ringing" && reconnectCount < 3) {
        reconnectCount++;
        notice = "Переподключаюсь к колонке…";
        setTimeout(() => {
          if (localId === id && phase === "ringing" && !ws) openSocket(id);
        }, 500);
        return;
      }
      // Не оставляем серверный звонок в ringing до 30-секундного таймаута:
      // при обрыве/исчерпании реконнектов освобождаем слот запросом /end.
      endBeacon(id);
      endLocal(phase === "live" ? "Связь с колонкой потеряна" : "Соединение с колонкой закрыто", true);
    };
  }

  async function pollCurrent() {
    if (pollBusy) return;
    pollBusy = true;
    try {
      const data = await api("GET", "/api/calls/current");
      const active = data?.active ? data : null;
      current = active;
      if (localId) {
        if (!active || active.id !== localId) {
          endLocal(phase === "live" ? "Связь с колонкой потеряна" : "Звонок завершён", phase === "live");
        } else {
          if (typeof active.remaining_s === "number") callRemaining = active.remaining_s;
          if (typeof active.caller === "string") callCaller = active.caller;
          if (active.state === "live" && phase !== "live") {
            phase = "live";
            error = "";
            if (active.elapsed_s != null) callElapsed = active.elapsed_s;
            startTick();
          } else if (active.state === "live" && active.elapsed_s != null) {
            callElapsed = Math.max(callElapsed, active.elapsed_s);
          }
        }
      }
    } catch {
      /* временная ошибка опроса не должна сбрасывать звонок */
    } finally {
      pollBusy = false;
    }
  }

  async function callSpeaker() {
    if (busy) return;
    busy = true;
    error = "";
    notice = "";
    newToken = "";
    let microphoneStage = true;
    try {
      secure = !!window.isSecureContext;
      hasMic = !!navigator.mediaDevices?.getUserMedia;
      if (!hasMic) throw new Error(SECURE_HINT);
      await startAudio();
      microphoneStage = false;
      const data = await api("POST", "/api/calls", { caller: "Браузер" });
      localId = data.id;
      phase = data.state || "ringing";
      callCaller = "Браузер";
      callElapsed = 0;
      callRemaining = Number(data.expires_in) || 30;
      reconnectCount = 0;
      openSocket(data.id);
      if (phase === "live") startTick();
      void pollCurrent();
    } catch (err) {
      releaseAudio();
      localId = null;
      phase = "idle";
      error = microphoneStage ? micErrorText(err) : (err?.message || "Не удалось позвонить колонке");
    } finally {
      busy = false;
    }
  }

  async function acceptCall() {
    if (busy) return;
    const id = localId || current?.id;
    if (!id) return;
    busy = true;
    error = "";
    let microphoneStage = false;
    try {
      if (localId && !audio) {
        microphoneStage = true;
        await startAudio();
        microphoneStage = false;
      }
      await api("POST", `/api/calls/${encodeURIComponent(id)}/accept`);
      if (localId === id && phase !== "live") {
        phase = "live";
        startTick();
      }
      await pollCurrent();
    } catch (err) {
      error = microphoneStage ? micErrorText(err) : (err?.message || "Не удалось принять звонок");
      await pollCurrent();
    } finally {
      busy = false;
    }
  }

  async function hangup() {
    if (busy) return;
    const id = localId || current?.id;
    if (!id) return;
    busy = true;
    error = "";
    try {
      await api("POST", `/api/calls/${encodeURIComponent(id)}/end`);
      if (localId === id) endLocal("Звонок завершён", false);
      else {
        current = null;
        notice = "Звонок завершён";
      }
    } catch (err) {
      if (localId === id) endLocal(err?.message || "Не удалось завершить звонок", true);
      else error = err?.message || "Не удалось завершить звонок";
    } finally {
      busy = false;
      void pollCurrent();
    }
  }

  async function toggleAutoAccept(next) {
    const previous = autoAccept;
    autoOverride = next;
    try {
      await api("PUT", "/api/settings", { calls_auto_accept: next });
      toast(next ? "Автоприём звонков включён" : "Автоприём звонков выключен");
    } catch (err) {
      autoOverride = previous;
      toast(err.message, true);
    }
  }

  async function rotateToken() {
    if (busy) return;
    busy = true;
    error = "";
    newToken = "";
    try {
      const data = await api("POST", "/api/calls/token");
      newToken = data.token || "";
      tokenOverride = { set: true, tail: data.tail || "задан" };
      toast("Токен звонков создан");
    } catch (err) {
      toast(err.message, true);
    } finally {
      busy = false;
    }
  }

  async function clearToken() {
    if (busy) return;
    busy = true;
    error = "";
    newToken = "";
    try {
      await api("DELETE", "/api/calls/token");
      tokenOverride = { set: false, tail: "" };
      toast("Токен звонков удалён");
    } catch (err) {
      toast(err.message, true);
    } finally {
      busy = false;
    }
  }

  function endBeacon(id) {
    try {
      fetch(`/api/calls/${encodeURIComponent(id)}/end`, {
        method: "POST",
        headers: { "X-Jarvis": "1" },
        credentials: "same-origin",
        keepalive: true,
      }).catch(() => {});
    } catch {
      /* страница уже закрывается */
    }
  }

  function onPageHide() {
    if (!localId) return;
    const id = localId;
    endBeacon(id);
    localId = null;
    phase = "idle";
    clearTick();
    closeSocket();
    releaseAudio();
  }

  onMount(() => {
    secure = !!window.isSecureContext;
    hasMic = !!navigator.mediaDevices?.getUserMedia;
    void pollCurrent();
    pollTimer = setInterval(() => {
      if (!document.hidden) void pollCurrent();
    }, 2000);
    window.addEventListener("pagehide", onPageHide);
    return () => {
      clearInterval(pollTimer);
      pollTimer = 0;
      clearTick();
      window.removeEventListener("pagehide", onPageHide);
      const id = localId;
      localId = null;
      phase = "idle";
      if (id) endBeacon(id);
      closeSocket();
      releaseAudio();
    };
  });
</script>

<section class="sec" aria-labelledby="call-title">
  <div class="sec-h">
    <h2 id="call-title">Звонок с браузером</h2>
    <p>Позвоните колонке с компьютера или телефона: звук идёт напрямую через WebSocket колонки, без облака и записи.</p>
  </div>
  <div class="sec-b">
    {#if !secure || !hasMic}
      <p class="call-warn" id="call-secure-note" role="note">{SECURE_HINT}</p>
    {/if}
    {#if error}
      <p class="call-err" id="call-error" role="alert">{error}</p>
    {/if}
    {#if notice}
      <p class="call-notice" id="call-notice" role="status" aria-live="polite">{notice}</p>
    {/if}

    {#if localId}
      <div class="f">
        <label for="call-status">Звонок</label>
        <p id="call-status" class="call-status" aria-live="polite" data-state={phase}>
          {#if phase === "ringing"}
            <b>Вызов колонке…</b>
            <span>Нажмите кнопку паузы на колонке, скажите «{wakeWord}, ответь» или нажмите «Принять».</span>
          {:else if phase === "live"}
            <b>Разговор идёт</b>
            <span>{callCaller || "Браузер"} · {formatTime(callElapsed)}</span>
          {:else}
            <b>Соединение с колонкой…</b>
          {/if}
        </p>
        <div class="call-actions">
          {#if phase === "ringing"}
            <button id="call-accept" type="button" class="btn primary" disabled={busy} onclick={acceptCall}>Принять</button>
          {/if}
          {#if phase === "live"}
            <button id="call-mute" type="button" class="btn" aria-pressed={muted} disabled={busy} onclick={() => muted = !muted}>
              {muted ? "Включить микрофон" : "Выключить микрофон"}
            </button>
            <label class="call-ptt" for="call-ptt-mode">
              <input id="call-ptt-mode" type="checkbox" checked={pttMode}
                onchange={(e) => { pttMode = e.currentTarget.checked; holding = false; }} />
              Только по кнопке
            </label>
            {#if pttMode}
              <button id="call-talk" type="button" class="btn" disabled={busy || muted}
                onpointerdown={(e) => { e.preventDefault(); holding = true; }}
                onpointerup={() => holding = false}
                onpointerleave={() => holding = false}
                onpointercancel={() => holding = false}
                onkeydown={(e) => { if (e.key === " " || e.key === "Enter") { e.preventDefault(); holding = true; } }}
                onkeyup={(e) => { if (e.key === " " || e.key === "Enter") holding = false; }}>
                Удерживайте, чтобы говорить
              </button>
            {/if}
            <label class="call-level-label" for="call-mic-level">Уровень микрофона</label>
            <progress id="call-mic-level" max="100" value={micLevel}></progress>
          {/if}
          <button id="call-hangup" type="button" class="btn danger" disabled={busy} onclick={hangup}>
            {phase === "ringing" ? "Отменить вызов" : "Завершить"}
          </button>
        </div>
        <small>Звук не записывается. Разговор ограничен 10 минутами, ожидание ответа — 30 секундами.</small>
      </div>
    {:else if current?.active}
      <div class="f">
        <label for="call-status">Звонок</label>
        <p id="call-status" class="call-status" aria-live="polite" data-state={current.state}>
          {#if current.state === "live"}
            <b>Идёт звонок</b>
            <span>{current.caller || "Внешний клиент"} · {formatTime(current.elapsed_s || 0)}</span>
          {:else}
            <b>Входящий звонок</b>
            <span>{current.caller || "Внешний клиент"}</span>
          {/if}
        </p>
        <div class="call-actions">
          {#if current.state === "ringing"}
            <button id="call-accept" type="button" class="btn primary" disabled={busy} onclick={acceptCall}>Принять</button>
          {/if}
          <button id="call-hangup" type="button" class="btn danger" disabled={busy} onclick={hangup}>
            {current.state === "ringing" ? "Отклонить" : "Завершить"}
          </button>
        </div>
        <small>Звонок создан другим клиентом. Принять его можно отсюда, кнопкой паузы на колонке или голосом.</small>
      </div>
    {:else}
      <div class="f">
        <label for="call-button">Позвонить колонке</label>
        <div class="call-actions">
          <button id="call-button" type="button" class="btn primary" disabled={busy} onclick={callSpeaker}>
            {busy ? "Подключаюсь…" : "Позвонить колонке"}
          </button>
        </div>
        <small>Колонка подаст сигнал. Микрофон и динамик включатся только после приёма на колонке или кнопкой «Принять». Разрешение на микрофон браузер спросит только при нажатии.</small>
      </div>
    {/if}

    <div class="f">
      <label for="call-auto-accept">Автоматически принимать звонки</label>
      <SettingSelect id="call-auto-accept" label="Автоматически принимать звонки" value={autoAccept}
        disabled={busy} onchange={toggleAutoAccept} />
      <small>Для сценариев без панели: колонка начнёт принимать звонок сразу, без подтверждения. По умолчанию выключено — микрофон и динамик комнаты не включаются без разрешения.</small>
    </div>

    <div class="f">
      <label for="call-token">Токен для внешних сервисов</label>
      <div class="call-actions">
        {#if tokenSet}
          <code id="call-token">{tokenTail || "задан"}</code>
          <button id="call-token-rotate" type="button" class="btn" disabled={busy} onclick={rotateToken}>Перевыпустить</button>
          <button id="call-token-clear" type="button" class="btn ghost danger" disabled={busy} onclick={clearToken}>Удалить</button>
        {:else}
          <button id="call-token-create" type="button" class="btn" disabled={busy} onclick={rotateToken}>Создать токен</button>
        {/if}
      </div>
      {#if newToken}
        <p class="call-token-once">Скопируйте токен сейчас — он показывается один раз: <code id="call-token-value">{newToken}</code></p>
      {/if}
      <small>Отдельный Bearer-токен для внешних сервисов звонков; не совпадает с паролем панели и токеном моста.</small>
    </div>
  </div>
</section>

<style>
  .call-warn{margin:0;padding:10px 12px;border-radius:10px;background:#3a2c14;color:#ffd38a;overflow-wrap:anywhere}
  .call-err{margin:0;color:#ff9a9a;overflow-wrap:anywhere}
  .call-notice{margin:0;color:var(--fg2);overflow-wrap:anywhere}
  .call-status{display:flex;flex-wrap:wrap;gap:4px 10px;margin:0;overflow-wrap:anywhere}
  .call-status span{color:var(--fg2)}
  .call-actions{display:flex;flex-wrap:wrap;align-items:center;gap:8px}
  .call-ptt{display:inline-flex;align-items:center;gap:6px;color:var(--fg2)}
  .call-ptt input{width:auto}
  .call-level-label{color:var(--fg2)}
  .call-level{width:min(180px,100%)}
  .call-token-once{margin:0;overflow-wrap:anywhere}
  code{overflow-wrap:anywhere;word-break:break-all}
  progress{width:120px;max-width:100%}
</style>
