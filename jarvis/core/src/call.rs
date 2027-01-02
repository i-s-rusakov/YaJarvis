//! Общий слот звонка колонки: дом-звонки и API-звонки используют одну и ту же
//! «трубку» (не больше одного звонка), голосовой тракт с AEC3/AGC и очистку.

use crate::web::App;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicU8, Ordering::*},
};
use std::time::Duration;

pub(crate) const RING: u8 = 0;
pub(crate) const WAIT: u8 = 1;
pub(crate) const ACCEPT: u8 = 2;
pub(crate) const LIVE: u8 = 3;
pub(crate) const END: u8 = 4;
pub(crate) const CONFIRM: u8 = 5;

pub(crate) struct Call {
    pub(crate) name: String,
    pub(crate) phase: AtomicU8,
    pub(crate) announcing: AtomicBool,
    pub(crate) listening: AtomicBool,
}

impl Call {
    pub(crate) fn phase(&self) -> u8 {
        self.phase.load(Acquire)
    }
}

static CALL: Mutex<Option<Arc<Call>>> = Mutex::new(None);
/// Ссылка на веб-приложение для звонкового тракта, не зависящая от house `NET`
/// (дом может не инициализироваться из-за отсутствующего/битого home.json).
static CALL_APP: Mutex<Option<std::sync::Weak<crate::web::Web>>> = Mutex::new(None);

pub(crate) fn register_app(app: &App) {
    *CALL_APP.lock().unwrap() = Some(Arc::downgrade(app));
}

/// Приложение для голосового ответа на звонок и снятия LED при освобождении слота.
pub(crate) fn call_app() -> Option<App> {
    CALL_APP.lock().unwrap().as_ref().and_then(|w| w.upgrade())
}

pub(crate) fn call() -> Option<Arc<Call>> {
    CALL.lock().unwrap().clone()
}

/// Идёт ли сейчас звонок (кольцо, разговор или завершение).
pub fn in_call() -> bool {
    call().is_some()
}

/// Идёт ли сейчас именно разговор (есть звук).
pub fn on_call() -> bool {
    call().is_some_and(|c| c.phase() == LIVE)
}

/// Кнопка паузы/действия во время звонка: принимает кольцо или завершает его.
pub fn call_button() -> bool {
    let Some(c) = call() else { return false };
    match c.phase.compare_exchange(RING, ACCEPT, AcqRel, Acquire) {
        Ok(_) | Err(ACCEPT | CONFIRM) => {}
        Err(_) => c.phase.store(END, Release),
    }
    true
}

/// Звонковый слот. Пока `Line` жив, другой звонок не начать; при удалении слот освобождается.
pub(crate) struct Line(pub(crate) Arc<Call>);

impl Line {
    pub(crate) fn take(name: &str, phase: u8) -> Option<Self> {
        let mut slot = CALL.lock().unwrap();
        if slot.is_some() {
            return None;
        }
        let c = Arc::new(Call {
            name: name.into(),
            phase: phase.into(),
            announcing: false.into(),
            listening: false.into(),
        });
        *slot = Some(c.clone());
        Some(Self(c))
    }

    pub(crate) fn phase(&self) -> u8 {
        self.0.phase()
    }
}

impl Drop for Line {
    fn drop(&mut self) {
        self.0.phase.store(END, Release);
        *CALL.lock().unwrap() = None;
        crate::multiroom::house::call_slot_released();
    }
}

/// Колонка занята так, что звонок начинать нельзя.
pub(crate) fn busy(app: &App) -> bool {
    app.engine.talking()
        || app.timers.is_ringing()
        || app.engine.music_playing()
        || crate::multiroom::receiving()
        || app.engine.player.playing()
        || app.store.with(|s| s.dnd())
}

/// Занятость для приёма уже звонящего звонка: собственный сигнал вызова в плеере не мешает.
pub(crate) fn busy_voice(app: &App) -> bool {
    app.engine.talking()
        || app.timers.is_ringing()
        || app.engine.music_playing()
        || crate::multiroom::receiving()
        || app.store.with(|s| s.dnd())
}

pub(crate) fn signal_pcm(tones: &[(f32, usize)]) -> Vec<i16> {
    let mut pcm = Vec::new();
    for &(hz, ms) in tones {
        let n = ms * 16;
        for i in 0..n {
            let fade = (i.min(n - 1 - i) as f32 / 160.).min(1.);
            let wave = (std::f32::consts::TAU * hz * i as f32 / 16000.).sin();
            pcm.push((fade * wave * 5100.) as i16);
        }
    }
    pcm
}

pub(crate) const CONNECTED: &[(f32, usize)] = &[(660., 75), (0., 30), (990., 115)];
pub(crate) const RINGBACK: &[(f32, usize)] = &[(425., 620)];
pub(crate) const RINGTONE: &[(f32, usize)] =
    &[(740., 135), (988., 165), (0., 90), (740., 135), (988., 165)];

pub(crate) async fn chime(app: &App, line: &Line, tones: &'static [(f32, usize)]) {
    let app = app.clone();
    let phase = line.phase();
    let c = line.0.clone();
    let _ = tokio::task::spawn_blocking(move || {
        let e = &app.engine;
        if e.talking()
            || e.player.playing()
            || e.timers.is_ringing()
            || c.phase.load(Acquire) != phase
        {
            return;
        }
        if e.player.start(16000).is_err() {
            return;
        }
        let pcm = signal_pcm(tones);
        for b in pcm.chunks(320) {
            if e.timers.is_ringing() {
                return;
            }
            if c.phase.load(Acquire) != phase || e.talking() {
                e.player.interrupt_now();
                return;
            }
            if e.player.write(b).is_err() {
                break;
            }
            std::thread::sleep(Duration::from_millis(19));
        }
        e.player.finish(Duration::from_millis(700));
    })
    .await;
}

/// Снимает подписку на микрофон и останавливает плеер/подсветку звонка.
pub(crate) struct CallAudio(pub(crate) App, pub(crate) u64);

impl Drop for CallAudio {
    fn drop(&mut self) {
        let e = &self.0.engine;
        e.mic.unsubscribe(self.1);
        if !e.timers.is_ringing() {
            e.player.interrupt_now();
            e.leds.set(crate::led::Mode::Off);
        }
    }
}

/// Голос в звонок: как в живом разговоре с ассистентом — эхо динамика (голос собеседника)
/// вычитается AEC3 по референсу плеера, фон убирает шумодав, затем речь подтягивается
/// к ровной громкости. Работает в своём потоке, чтобы не тормозить сеть.
pub(crate) fn call_voice(
    app: App,
    mic: std::sync::mpsc::Receiver<crate::audio::Frame>,
) -> std::sync::mpsc::Receiver<Vec<i16>> {
    let (tx, rx) = std::sync::mpsc::sync_channel::<Vec<i16>>(24);
    let spawned = std::thread::Builder::new()
        .name("call-voice".into())
        .stack_size(256 * 1024)
        .spawn(move || {
            let e = &app.engine;
            let mut vp = jarvis_dsp::echo::VoiceProcessor::new();
            let mut agc = jarvis_dsp::agc::Agc::new();
            let mut render = Vec::with_capacity(1024);
            let mut clean = Vec::with_capacity(320);
            let mut out = Vec::with_capacity(320);
            let mut last_gen = 0;
            let mut stats = (0u32, 0.0f32, 0.0f32);
            // старый хвост референса (сигналы вызова) к звонку не относится
            let _ = e.player.take_render(&mut render);
            loop {
                let frame = match mic.recv_timeout(Duration::from_millis(300)) {
                    Ok(f) => f,
                    Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                        if tx.try_send(Vec::new()).is_err_and(|e| {
                            matches!(e, std::sync::mpsc::TrySendError::Disconnected(_))
                        }) {
                            break;
                        }
                        continue;
                    }
                    Err(_) => break,
                };
                let (generation, playing) = e.player.take_render(&mut render);
                if generation != last_gen {
                    vp.reset_playback();
                    last_gen = generation;
                }
                if !render.is_empty() {
                    vp.feed_render(&render);
                }
                let st = vp.process_capture(&frame, &mut clean, playing);
                agc.process(&clean, &mut out);
                stats.0 += 1;
                stats.1 += st.erle_db;
                stats.2 += agc.gain();
                match tx.try_send(std::mem::take(&mut out)) {
                    Ok(()) | Err(std::sync::mpsc::TrySendError::Full(_)) => {}
                    Err(std::sync::mpsc::TrySendError::Disconnected(_)) => break,
                }
            }
            if stats.0 > 0 {
                let n = stats.0 as f32;
                log::info!(
                    "Колонки: звонок — эхоподавление ERLE ~{:.1} дБ, усиление речи ~{:.1} дБ",
                    stats.1 / n,
                    20.0 * (stats.2 / n).max(1.0).log10()
                );
            }
        });
    if let Err(err) = spawned {
        log::warn!("Колонки: обработка голоса звонка не запустилась: {err}");
    }
    rx
}

/// Проверка и разбор двоичного кадра PCM16 mono LE 16 кГц.
/// 20 мс = 320 отсчётов = 640 байт; допускаются кратные кадры до 4096 байт.
pub(crate) const FRAME_SAMPLES: usize = 320;
pub(crate) const FRAME_BYTES: usize = 640;
pub(crate) const MAX_FRAME_BYTES: usize = 4096;

pub(crate) fn pcm_bytes_to_samples(bytes: &[u8]) -> Result<Vec<i16>, &'static str> {
    if bytes.is_empty() {
        return Ok(Vec::new());
    }
    if bytes.len() > MAX_FRAME_BYTES {
        return Err("Кадр больше 4096 байт");
    }
    if bytes.len() % 2 != 0 {
        return Err("Кадр PCM должен содержать целое число 16-битных отсчётов");
    }
    Ok(bytes
        .chunks_exact(2)
        .map(|x| i16::from_le_bytes([x[0], x[1]]))
        .collect())
}

/// Собирает ~10 мс кадры голосового тракта в 20 мс кадры для WebSocket.
/// При переполнении старые отсчёты отбрасываются, память не растёт.
pub(crate) struct PcmAggregator {
    pending: Vec<i16>,
    pub(crate) dropped_samples: u64,
    pub(crate) sent_frames: u64,
}

impl PcmAggregator {
    const MAX_PENDING_SAMPLES: usize = FRAME_SAMPLES * 4;

    pub(crate) fn new() -> Self {
        Self {
            pending: Vec::with_capacity(FRAME_SAMPLES * 2),
            dropped_samples: 0,
            sent_frames: 0,
        }
    }

    pub(crate) fn push(&mut self, samples: &[i16]) {
        self.pending.extend_from_slice(samples);
        if self.pending.len() > Self::MAX_PENDING_SAMPLES {
            let excess = self.pending.len() - Self::MAX_PENDING_SAMPLES;
            self.pending.drain(..excess);
            self.dropped_samples += excess as u64;
        }
    }

    pub(crate) fn next_frame(&mut self) -> Option<[u8; FRAME_BYTES]> {
        if self.pending.len() < FRAME_SAMPLES {
            return None;
        }
        let mut out = [0u8; FRAME_BYTES];
        for (i, sample) in self.pending.drain(..FRAME_SAMPLES).enumerate() {
            out[i * 2..i * 2 + 2].copy_from_slice(&sample.to_le_bytes());
        }
        self.sent_frames += 1;
        Some(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pcm_frames_are_20ms_640_bytes_and_little_endian() {
        let mut agg = PcmAggregator::new();
        let one = [0x1234i16; 160];
        agg.push(&one);
        assert!(agg.next_frame().is_none());
        agg.push(&one);
        let frame = agg.next_frame().unwrap();
        assert_eq!(frame.len(), FRAME_BYTES);
        assert_eq!(&frame[0..2], &0x1234i16.to_le_bytes());
        assert_eq!(agg.sent_frames, 1);
        assert!(agg.next_frame().is_none());
    }

    #[test]
    fn pcm_frames_reject_odd_and_oversized_and_drop_on_overflow() {
        assert!(pcm_bytes_to_samples(&[0; 641]).is_err());
        assert!(pcm_bytes_to_samples(&vec![0; MAX_FRAME_BYTES + 2]).is_err());
        let samples = pcm_bytes_to_samples(&[0; 640]).unwrap();
        assert_eq!(samples.len(), FRAME_SAMPLES);
        assert_eq!(
            pcm_bytes_to_samples(&[0; 1280]).unwrap().len(),
            FRAME_SAMPLES * 2
        );
        assert_eq!(
            pcm_bytes_to_samples(&[0; MAX_FRAME_BYTES]).unwrap().len(),
            MAX_FRAME_BYTES / 2
        );
        assert!(pcm_bytes_to_samples(&[]).unwrap().is_empty());

        let mut agg = PcmAggregator::new();
        for _ in 0..10 {
            agg.push(&vec![0i16; 160]);
        }
        assert!(agg.dropped_samples > 0);
        assert!(agg.next_frame().is_some());
    }

    #[test]
    fn ringtone_has_expected_shape() {
        let pcm = signal_pcm(RINGTONE);
        assert!(pcm.len() > 1600);
        assert!(pcm.iter().any(|s| *s != 0));
    }
}
