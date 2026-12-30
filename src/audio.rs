//! Потоковый аудиодвижок Deezer: HTTP -> Blowfish-CBC -> Symphonia (MP3/FLAC) -> 48kHz stereo PCM -> `music.pcm` / `aplay`.

use std::io::{self, Read};
use std::path::Path;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex, mpsc as std_mpsc};
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use jarvis_plugin_sdk::process::HostLink;
use jarvis_plugin_sdk::{Value, json};
use symphonia::core::audio::{AudioBufferRef, SampleBuffer};
use symphonia::core::codecs::{CODEC_TYPE_NULL, DecoderOptions};
use symphonia::core::errors::Error as SymphoniaError;
use symphonia::core::formats::FormatOptions;
use symphonia::core::io::{MediaSourceStream, ReadOnlySource};
use symphonia::core::meta::MetadataOptions;
use symphonia::core::probe::Hint;
use tokio::io::AsyncWriteExt;
use tokio::process::{Child, ChildStdin, Command};
use tokio::sync::{Mutex as AsyncMutex, Notify, mpsc};
use tokio::task::JoinHandle;

use crate::crypto::DeezerDecryptor;
use crate::net::stream_client;
use crate::types::StreamInfo;

/// Выходная частота дискретизации YaJarvis (48 kHz, stereo S16_LE).
pub const TARGET_RATE: u32 = 48_000;
/// Байт на один стерео-фрейм S16_LE (2 канала * 2 байта).
const BYTES_PER_FRAME: usize = 4;
/// 100 мс 48 kHz stereo S16_LE = 4800 фреймов * 4 байта = 19 200 байт (25 600 base64 символов).
pub const PCM_CHUNK_BYTES: usize = 19_200;
/// Длительность плавного нарастания в начале трека (150 мс = 7200 фреймов при 48 kHz).
const FADE_IN_FRAMES: u64 = (TARGET_RATE as u64 * 150) / 1000;
/// Шаг плавного изменения громкости на один фрейм (~30 мс на полный диапазон 0..1).
const GAIN_RAMP_STEP: f32 = 1.0 / (TARGET_RATE as f32 * 0.03);
/// Громкость по умолчанию.
const DEFAULT_GAIN: f32 = 0.475;
/// Максимум итераций дожимания буфера `music.pcm` в конце трека.
const MAX_DRAIN_ITERS: usize = 50;
/// Помощник вывода PCM на Яндекс Станции Мини 1.
const MINI1_PCM_PATH: &str = "/data/opt/jarvisd/mini1-pcm";
/// Безопасный `PATH` для запуска `aplay` / `mini1-pcm` (Rule 5).
const CLEAN_PATH_ENV: &str = "/opt/sbin:/opt/bin:/usr/sbin:/usr/bin:/sbin:/bin";

/// Текущее состояние воспроизведения аудиодвижка.
#[derive(Clone, Debug, Default)]
pub struct AudioStatus {
    pub active: bool,
    pub playing: bool,
    pub buffering: bool,
    pub ended: bool,
    pub pos: f64,
    pub dur: f64,
    pub error: Option<String>,
    pub generation: u64,
}

struct ActiveTask {
    cancel: Arc<AtomicBool>,
    cancel_notify: Arc<Notify>,
    handle: JoinHandle<()>,
}

struct EngineInner {
    host: HostLink,
    status: StdMutex<AudioStatus>,
    gain_bits: Arc<AtomicU32>,
    generation: AtomicU64,
    ended_tx: mpsc::UnboundedSender<u64>,
    active_task: AsyncMutex<Option<ActiveTask>>,
}

/// Асинхронный аудиодвижок воспроизведения потоков Deezer.
#[derive(Clone)]
pub struct AudioEngine {
    inner: Arc<EngineInner>,
}

impl AudioEngine {
    /// Создаёт движок и канал уведомлений о естественном завершении трека (передаёт `generation`).
    pub fn new(host: HostLink) -> (Self, mpsc::UnboundedReceiver<u64>) {
        let (ended_tx, ended_rx) = mpsc::unbounded_channel();
        let engine = Self {
            inner: Arc::new(EngineInner {
                host,
                status: StdMutex::new(AudioStatus::default()),
                gain_bits: Arc::new(AtomicU32::new(DEFAULT_GAIN.to_bits())),
                generation: AtomicU64::new(0),
                ended_tx,
                active_task: AsyncMutex::new(None),
            }),
        };
        (engine, ended_rx)
    }

    /// Запускает воспроизведение нового потока, предварительно остановив предыдущий.
    pub async fn play(
        &self,
        stream: StreamInfo,
        start_sec: f64,
        duration_hint: u64,
    ) -> Result<u64, String> {
        let start_sec = if start_sec.is_finite() && start_sec > 0.0 {
            start_sec
        } else {
            0.0
        };

        let mut task_guard = self.inner.active_task.lock().await;
        if let Some(prev) = task_guard.take() {
            cancel_active_task(prev).await;
        }

        let gen_id = self.inner.generation.fetch_add(1, Ordering::SeqCst) + 1;
        {
            let mut st = self.inner.status.lock().unwrap();
            *st = AudioStatus {
                active: true,
                playing: false,
                buffering: true,
                ended: false,
                pos: start_sec,
                dur: duration_hint as f64,
                error: None,
                generation: gen_id,
            };
        }

        let cancel = Arc::new(AtomicBool::new(false));
        let cancel_notify = Arc::new(Notify::new());
        let inner = self.inner.clone();
        let task_cancel = cancel.clone();
        let task_notify = cancel_notify.clone();

        let handle = tokio::spawn(async move {
            run_playback(inner, gen_id, stream, start_sec, task_cancel, task_notify).await;
        });

        *task_guard = Some(ActiveTask {
            cancel,
            cancel_notify,
            handle,
        });

        Ok(gen_id)
    }

    /// Останавливает текущее воспроизведение.
    pub async fn stop(&self) {
        let mut task_guard = self.inner.active_task.lock().await;
        self.inner.generation.fetch_add(1, Ordering::SeqCst);
        if let Some(prev) = task_guard.take() {
            cancel_active_task(prev).await;
        }
        let mut st = self.inner.status.lock().unwrap();
        st.active = false;
        st.playing = false;
        st.buffering = false;
    }

    /// Задаёт громкость (0.0..=1.0), применяется плавно без щелчков.
    pub fn set_gain(&self, gain: f32) {
        let clamped = if gain.is_finite() {
            gain.clamp(0.0, 1.0)
        } else {
            DEFAULT_GAIN
        };
        self.inner
            .gain_bits
            .store(clamped.to_bits(), Ordering::Relaxed);
    }

    /// Возвращает снимок текущего состояния воспроизведения.
    pub fn status(&self) -> AudioStatus {
        self.inner.status.lock().unwrap().clone()
    }
}

async fn cancel_active_task(mut task: ActiveTask) {
    task.cancel.store(true, Ordering::SeqCst);
    task.cancel_notify.notify_waiters();
    if tokio::time::timeout(Duration::from_millis(250), &mut task.handle)
        .await
        .is_err()
    {
        task.handle.abort();
    }
}

/// Синхронный `Read` поверх ограниченного `std::sync::mpsc::Receiver<Vec<u8>>`.
/// Позволяет `symphonia` читать расшифрованный поток по мере скачивания без загрузки всего файла в память.
pub(crate) struct PipeReader {
    rx: StdMutex<std_mpsc::Receiver<Vec<u8>>>,
    buf: Vec<u8>,
    pos: usize,
    eof: bool,
}

impl PipeReader {
    pub(crate) fn new(rx: std_mpsc::Receiver<Vec<u8>>) -> Self {
        Self {
            rx: StdMutex::new(rx),
            buf: Vec::new(),
            pos: 0,
            eof: false,
        }
    }
}

impl Read for PipeReader {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if out.is_empty() || self.eof {
            return Ok(0);
        }

        while self.pos >= self.buf.len() {
            let received = self
                .rx
                .lock()
                .map_err(|_| io::Error::other("pipe mutex poisoned"))?
                .recv();
            match received {
                Ok(chunk) => {
                    if chunk.is_empty() {
                        continue;
                    }
                    self.buf = chunk;
                    self.pos = 0;
                }
                Err(_) => {
                    self.eof = true;
                    return Ok(0);
                }
            }
        }

        let avail = self.buf.len() - self.pos;
        let n = avail.min(out.len());
        out[..n].copy_from_slice(&self.buf[self.pos..self.pos + n]);
        self.pos += n;
        if self.pos >= self.buf.len() {
            self.buf.clear();
            self.pos = 0;
        }
        Ok(n)
    }
}

/// Потоковый линейный ресемплер `src_rate -> 48000` для стерео `f32`.
pub struct Resampler {
    prev_rate: u32,
    prev_l: f32,
    prev_r: f32,
    has_prev: bool,
    pos: f64,
}

impl Default for Resampler {
    fn default() -> Self {
        Self {
            prev_rate: 0,
            prev_l: 0.0,
            prev_r: 0.0,
            has_prev: false,
            pos: 0.0,
        }
    }
}

impl Resampler {
    pub fn push_stereo(&mut self, src_rate: u32, samples: &[(f32, f32)], out: &mut Vec<(f32, f32)>) {
        out.clear();
        if samples.is_empty() || src_rate == 0 {
            return;
        }
        if src_rate == TARGET_RATE {
            self.prev_rate = src_rate;
            out.extend_from_slice(samples);
            if let Some(&(l, r)) = samples.last() {
                self.prev_l = l;
                self.prev_r = r;
                self.has_prev = true;
            }
            self.pos = 0.0;
            return;
        }
        if self.prev_rate != src_rate {
            self.prev_rate = src_rate;
            self.pos = 0.0;
            if !self.has_prev {
                self.prev_l = samples[0].0;
                self.prev_r = samples[0].1;
                self.has_prev = true;
            }
        }
        let step = src_rate as f64 / TARGET_RATE as f64;
        let len = samples.len();
        let mut p = self.pos;
        while p < len as f64 {
            let idx = p.floor() as isize;
            let frac = (p - idx as f64) as f32;
            let (l0, r0) = if idx <= 0 {
                if self.has_prev && idx < 0 {
                    (self.prev_l, self.prev_r)
                } else {
                    samples[0]
                }
            } else {
                samples[(idx as usize).min(len - 1)]
            };
            let next_idx = idx + 1;
            let (l1, r1) = if next_idx <= 0 {
                samples[0]
            } else if (next_idx as usize) < len {
                samples[next_idx as usize]
            } else {
                break;
            };
            out.push((l0 + (l1 - l0) * frac, r0 + (r1 - r0) * frac));
            p += step;
        }
        self.pos = p - len as f64;
        if let Some(&(l, r)) = samples.last() {
            self.prev_l = l;
            self.prev_r = r;
            self.has_prev = true;
        }
    }
}

/// Применяет плавную громкость и короткий fade-in (150 мс) и конвертирует стерео `f32` в `S16_LE`.
pub(crate) fn samples_to_s16le(
    samples: &[(f32, f32)],
    target_gain: f32,
    current_gain: &mut f32,
    frame_index: &mut u64,
    out: &mut Vec<u8>,
) {
    let target = target_gain.clamp(0.0, 1.0);
    out.reserve(samples.len() * BYTES_PER_FRAME);

    for &(l, r) in samples {
        let diff = target - *current_gain;
        if diff.abs() <= GAIN_RAMP_STEP {
            *current_gain = target;
        } else if diff > 0.0 {
            *current_gain += GAIN_RAMP_STEP;
        } else {
            *current_gain -= GAIN_RAMP_STEP;
        }

        let fade = if *frame_index < FADE_IN_FRAMES {
            *frame_index as f32 / FADE_IN_FRAMES as f32
        } else {
            1.0
        };
        *frame_index = frame_index.saturating_add(1);

        let g = *current_gain * fade;
        let ls = float_to_i16(l * g);
        let rs = float_to_i16(r * g);
        out.extend_from_slice(&ls.to_le_bytes());
        out.extend_from_slice(&rs.to_le_bytes());
    }
}

#[inline]
fn float_to_i16(sample: f32) -> i16 {
    if !sample.is_finite() {
        return 0;
    }
    let clamped = sample.clamp(-1.0, 1.0);
    (clamped * i16::MAX as f32).round() as i16
}

async fn send_to_pipe(
    tx: &std_mpsc::SyncSender<Vec<u8>>,
    mut data: Vec<u8>,
    cancel: &AtomicBool,
    cancel_notify: &Notify,
) -> bool {
    loop {
        if cancel.load(Ordering::Relaxed) {
            return false;
        }
        match tx.try_send(data) {
            Ok(()) => return true,
            Err(std_mpsc::TrySendError::Disconnected(_)) => return false,
            Err(std_mpsc::TrySendError::Full(returned)) => {
                data = returned;
                tokio::select! {
                    _ = cancel_notify.notified() => return false,
                    _ = tokio::time::sleep(Duration::from_millis(5)) => {}
                }
            }
        }
    }
}

fn audio_buffer_to_stereo_f32(
    decoded: AudioBufferRef<'_>,
    sample_buf: &mut Option<SampleBuffer<f32>>,
    out: &mut Vec<(f32, f32)>,
) -> u32 {
    out.clear();
    let spec = *decoded.spec();
    let channels = spec.channels.count();
    let rate = spec.rate;
    if channels == 0 || decoded.frames() == 0 {
        return rate;
    }

    let capacity = decoded.capacity() as u64;
    let needs_realloc = match sample_buf {
        Some(buf) => buf.capacity() < decoded.frames() * channels,
        None => true,
    };
    if needs_realloc {
        *sample_buf = Some(SampleBuffer::<f32>::new(capacity, spec));
    }

    let buf = sample_buf.as_mut().unwrap();
    buf.copy_interleaved_ref(decoded);
    let interleaved = buf.samples();

    match channels {
        1 => {
            out.reserve(interleaved.len());
            for &s in interleaved {
                out.push((s, s));
            }
        }
        2 => {
            out.reserve(interleaved.len() / 2);
            for frame in interleaved.as_chunks::<2>().0 {
                out.push((frame[0], frame[1]));
            }
        }
        n => {
            out.reserve(interleaved.len() / n);
            for frame in interleaved.chunks_exact(n) {
                out.push((frame[0], frame[1]));
            }
        }
    }

    rate
}

fn decode_blocking(
    pipe_rx: std_mpsc::Receiver<Vec<u8>>,
    format_name: String,
    start_sec: f64,
    gain_bits: Arc<AtomicU32>,
    cancel: Arc<AtomicBool>,
    pcm_tx: mpsc::Sender<Vec<u8>>,
    dur_tx: std_mpsc::SyncSender<f64>,
) -> Result<(), String> {
    let reader = PipeReader::new(pipe_rx);
    let mss = MediaSourceStream::new(Box::new(ReadOnlySource::new(reader)), Default::default());

    let mut hint = Hint::new();
    if format_name.eq_ignore_ascii_case("FLAC") {
        hint.with_extension("flac");
    } else {
        hint.with_extension("mp3");
    }

    let probed = symphonia::default::get_probe()
        .format(
            &hint,
            mss,
            &FormatOptions::default(),
            &MetadataOptions::default(),
        )
        .map_err(|e| format!("не удалось распознать аудиопоток ({format_name}): {e}"))?;

    let mut format = probed.format;
    let track = format
        .default_track()
        .or_else(|| {
            format
                .tracks()
                .iter()
                .find(|t| t.codec_params.codec != CODEC_TYPE_NULL)
        })
        .ok_or_else(|| "в аудиопотоке нет поддерживаемой дорожки".to_string())?;

    let track_id = track.id;
    if let (Some(n_frames), Some(rate)) = (track.codec_params.n_frames, track.codec_params.sample_rate)
        && rate > 0
    {
        let _ = dur_tx.try_send(n_frames as f64 / rate as f64);
    }

    let mut decoder = symphonia::default::get_codecs()
        .make(&track.codec_params, &DecoderOptions::default())
        .map_err(|e| format!("не удалось создать декодер: {e}"))?;

    let mut sample_buf: Option<SampleBuffer<f32>> = None;
    let mut stereo_buf: Vec<(f32, f32)> = Vec::with_capacity(4096);
    let mut resampled_buf: Vec<(f32, f32)> = Vec::with_capacity(4096);
    let mut resampler = Resampler::default();
    let mut pcm_accum: Vec<u8> = Vec::with_capacity(PCM_CHUNK_BYTES * 2);

    let mut current_gain = f32::from_bits(gain_bits.load(Ordering::Relaxed)).clamp(0.0, 1.0);
    let mut out_frame_index: u64 = 0;
    let mut decoded_sec: f64 = 0.0;
    let skip_target = if start_sec > 0.5 { start_sec } else { 0.0 };

    loop {
        if cancel.load(Ordering::Relaxed) {
            return Ok(());
        }

        let packet = match format.next_packet() {
            Ok(p) => p,
            Err(SymphoniaError::IoError(err)) if err.kind() == io::ErrorKind::UnexpectedEof => {
                break;
            }
            Err(SymphoniaError::ResetRequired) => {
                decoder.reset();
                continue;
            }
            Err(e) => {
                if cancel.load(Ordering::Relaxed) {
                    return Ok(());
                }
                return Err(format!("ошибка чтения пакета: {e}"));
            }
        };

        if packet.track_id() != track_id {
            continue;
        }

        let decoded = match decoder.decode(&packet) {
            Ok(d) => d,
            Err(SymphoniaError::DecodeError(_)) => continue,
            Err(SymphoniaError::IoError(err)) if err.kind() == io::ErrorKind::UnexpectedEof => {
                break;
            }
            Err(SymphoniaError::ResetRequired) => {
                decoder.reset();
                continue;
            }
            Err(e) => {
                if cancel.load(Ordering::Relaxed) {
                    return Ok(());
                }
                return Err(format!("ошибка декодирования: {e}"));
            }
        };

        let src_rate = audio_buffer_to_stereo_f32(decoded, &mut sample_buf, &mut stereo_buf);
        if src_rate == 0 || stereo_buf.is_empty() {
            continue;
        }

        let packet_dur = stereo_buf.len() as f64 / src_rate as f64;
        let slice: &[(f32, f32)] = if skip_target > 0.0 && decoded_sec < skip_target {
            let next_sec = decoded_sec + packet_dur;
            if next_sec <= skip_target {
                decoded_sec = next_sec;
                continue;
            }
            let skip_frames = ((skip_target - decoded_sec) * src_rate as f64).floor() as usize;
            decoded_sec = next_sec;
            if skip_frames >= stereo_buf.len() {
                continue;
            }
            &stereo_buf[skip_frames..]
        } else {
            decoded_sec += packet_dur;
            &stereo_buf
        };

        resampler.push_stereo(src_rate, slice, &mut resampled_buf);
        if resampled_buf.is_empty() {
            continue;
        }

        let target_gain = f32::from_bits(gain_bits.load(Ordering::Relaxed));
        samples_to_s16le(
            &resampled_buf,
            target_gain,
            &mut current_gain,
            &mut out_frame_index,
            &mut pcm_accum,
        );

        while pcm_accum.len() >= PCM_CHUNK_BYTES {
            let rest = pcm_accum.split_off(PCM_CHUNK_BYTES);
            let chunk = std::mem::replace(&mut pcm_accum, rest);
            if pcm_tx.blocking_send(chunk).is_err() {
                return Ok(());
            }
            if cancel.load(Ordering::Relaxed) {
                return Ok(());
            }
        }
    }

    if !cancel.load(Ordering::Relaxed) && !pcm_accum.is_empty() {
        let aligned = pcm_accum.len() - (pcm_accum.len() % BYTES_PER_FRAME);
        if aligned > 0 {
            pcm_accum.truncate(aligned);
            let _ = pcm_tx.blocking_send(pcm_accum);
        }
    }

    Ok(())
}

/// `mini1-pcm` на Станции с Android принимает моно: сводим стерео S16_LE.
#[cfg(any(target_os = "android", test))]
fn to_mono(stereo: &[u8]) -> Vec<u8> {
    let mut mono = Vec::with_capacity(stereo.len() / 2);
    for frame in stereo.chunks_exact(4) {
        let left = i16::from_le_bytes([frame[0], frame[1]]) as i32;
        let right = i16::from_le_bytes([frame[2], frame[3]]) as i32;
        mono.extend_from_slice(&(((left + right) / 2) as i16).to_le_bytes());
    }
    mono
}

struct LocalSink {
    device: Option<String>,
    child: Option<Child>,
    stdin: Option<ChildStdin>,
}

impl LocalSink {
    fn new() -> Self {
        Self {
            device: None,
            child: None,
            stdin: None,
        }
    }

    fn spawn_command(device: Option<&str>) -> Command {
        // На Android нет `aplay` и ALSA-устройств: звук всегда идёт в `mini1-pcm`.
        let device = if cfg!(target_os = "android") { None } else { device };
        if let Some(dev) = device.filter(|d| !d.is_empty()) {
            let aplay = if Path::new("/usr/bin/aplay").exists() {
                "/usr/bin/aplay"
            } else {
                "aplay"
            };
            let mut cmd = Command::new(aplay);
            cmd.env("PATH", CLEAN_PATH_ENV).args([
                "-q", "-D", dev, "-t", "raw", "-f", "S16_LE", "-r", "48000", "-c", "2",
            ]);
            cmd
        } else if Path::new(MINI1_PCM_PATH).exists() {
            let mut cmd = Command::new(MINI1_PCM_PATH);
            cmd.env("PATH", CLEAN_PATH_ENV)
                .env("LD_LIBRARY_PATH", "/system/vendor/quasar/libs")
                .arg("48000");
            cmd
        } else {
            let aplay = if Path::new("/usr/bin/aplay").exists() {
                "/usr/bin/aplay"
            } else {
                "aplay"
            };
            let mut cmd = Command::new(aplay);
            cmd.env("PATH", CLEAN_PATH_ENV).args([
                "-q", "-D", "default", "-t", "raw", "-f", "S16_LE", "-r", "48000", "-c", "2",
            ]);
            cmd
        }
    }

    async fn ensure_open(&mut self, device: Option<&str>) -> io::Result<()> {
        // На Android нет `aplay` и ALSA-устройств: звук всегда идёт в `mini1-pcm`.
        let device = if cfg!(target_os = "android") {
            None
        } else {
            device
        };
        let desired = device.filter(|d| !d.is_empty()).map(str::to_string);
        if self.stdin.is_some() && self.device == desired {
            return Ok(());
        }
        self.close().await;

        let mut cmd = Self::spawn_command(desired.as_deref());
        cmd.stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true);

        let mut child = cmd.spawn()?;
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| io::Error::other("не удалось открыть stdin аудиовывода"))?;

        self.device = desired;
        self.child = Some(child);
        self.stdin = Some(stdin);
        Ok(())
    }

    async fn write(&mut self, device: Option<&str>, data: &[u8]) -> io::Result<()> {
        if data.is_empty() {
            return Ok(());
        }
        self.ensure_open(device).await?;
        #[cfg(target_os = "android")]
        let data = &to_mono(data)[..];
        let stdin = self
            .stdin
            .as_mut()
            .ok_or_else(|| io::Error::other("аудиовывод не открыт"))?;
        match tokio::time::timeout(Duration::from_secs(3), stdin.write_all(data)).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(e)) => {
                self.kill().await;
                Err(e)
            }
            Err(_) => {
                self.kill().await;
                Err(io::Error::other("ALSA не принимает звук"))
            }
        }
    }

    async fn close(&mut self) {
        self.stdin.take();
        if let Some(mut child) = self.child.take()
            && tokio::time::timeout(Duration::from_millis(500), child.wait())
                .await
                .is_err()
            {
                let _ = child.kill().await;
            }
        self.device = None;
    }

    async fn kill(&mut self) {
        self.stdin.take();
        if let Some(mut child) = self.child.take() {
            let _ = child.kill().await;
        }
        self.device = None;
    }
}

async fn run_playback(
    inner: Arc<EngineInner>,
    gen_id: u64,
    stream: StreamInfo,
    start_sec: f64,
    cancel: Arc<AtomicBool>,
    cancel_notify: Arc<Notify>,
) {
    let result = run_playback_inner(
        &inner,
        gen_id,
        stream,
        start_sec,
        cancel.clone(),
        cancel_notify.clone(),
    )
    .await;

    let is_cancelled = cancel.load(Ordering::Relaxed)
        || inner.generation.load(Ordering::SeqCst) != gen_id;

    if is_cancelled {
        return;
    }

    match result {
        Ok(()) => {
            {
                let mut st = inner.status.lock().unwrap();
                if st.generation == gen_id {
                    st.ended = true;
                    st.active = false;
                    st.playing = false;
                    st.buffering = false;
                }
            }
            let _ = inner.ended_tx.send(gen_id);
        }
        Err(err) => {
            let mut st = inner.status.lock().unwrap();
            if st.generation == gen_id {
                st.active = false;
                st.playing = false;
                st.buffering = false;
                st.error = Some(err);
            }
        }
    }
}

async fn run_playback_inner(
    inner: &Arc<EngineInner>,
    gen_id: u64,
    stream: StreamInfo,
    start_sec: f64,
    cancel: Arc<AtomicBool>,
    cancel_notify: Arc<Notify>,
) -> Result<(), String> {
    let client = stream_client().await?;

    let resp = tokio::select! {
        _ = cancel_notify.notified() => return Ok(()),
        res = client.get(&stream.url).send() => res.map_err(|e| format!("ошибка HTTP-запроса аудио: {e}"))?,
    };

    if !resp.status().is_success() {
        return Err(format!("Deezer CDN вернул HTTP {}", resp.status().as_u16()));
    }

    let (pipe_tx, pipe_rx) = std_mpsc::sync_channel::<Vec<u8>>(32);
    let (pcm_tx, mut pcm_rx) = mpsc::channel::<Vec<u8>>(16);
    let (dur_tx, dur_rx) = std_mpsc::sync_channel::<f64>(1);

    // Задача скачивания + расшифровки в ограниченный pipe.
    let dl_cancel = cancel.clone();
    let dl_notify = cancel_notify.clone();
    let dl_track_id = stream.track_id.clone();
    let dl_encrypted = stream.encrypted;
    let download_handle: JoinHandle<Result<(), String>> = tokio::spawn(async move {
        let mut resp = resp;
        let mut decryptor = if dl_encrypted {
            Some(DeezerDecryptor::new(&dl_track_id, 0))
        } else {
            None
        };
        let mut out_buf = Vec::new();

        loop {
            if dl_cancel.load(Ordering::Relaxed) {
                return Ok(());
            }

            let next_chunk = tokio::select! {
                _ = dl_notify.notified() => return Ok(()),
                res = tokio::time::timeout(Duration::from_secs(20), resp.chunk()) => res,
            };

            let chunk = match next_chunk {
                Ok(Ok(Some(bytes))) => bytes,
                Ok(Ok(None)) => break,
                Ok(Err(e)) => return Err(format!("обрыв аудиопотока: {e}")),
                Err(_) => return Err("таймаут чтения аудиопотока".to_string()),
            };

            if let Some(dec) = decryptor.as_mut() {
                out_buf.clear();
                dec.process(&chunk, &mut out_buf);
                if !out_buf.is_empty() {
                    let payload = std::mem::take(&mut out_buf);
                    if !send_to_pipe(&pipe_tx, payload, &dl_cancel, &dl_notify).await {
                        return Ok(());
                    }
                }
            } else if !chunk.is_empty()
                && !send_to_pipe(&pipe_tx, chunk.to_vec(), &dl_cancel, &dl_notify).await
            {
                return Ok(());
            }
        }

        if let Some(dec) = decryptor.as_mut() {
            out_buf.clear();
            dec.finish(&mut out_buf);
            if !out_buf.is_empty() {
                let _ = send_to_pipe(&pipe_tx, out_buf, &dl_cancel, &dl_notify).await;
            }
        }

        Ok(())
    });

    // Блокирующая задача декодирования Symphonia + ресемплинга.
    let dec_cancel = cancel.clone();
    let dec_gain = inner.gain_bits.clone();
    let dec_format = stream.format.clone();
    let decode_handle = tokio::task::spawn_blocking(move || {
        decode_blocking(
            pipe_rx, dec_format, start_sec, dec_gain, dec_cancel, pcm_tx, dur_tx,
        )
    });

    // Асинхронный цикл вывода PCM через `music.pcm` RPC + локальный fallback.
    let mut sink = LocalSink::new();
    let mut is_first = true;
    let mut used_host_mixer = false;
    let mut played_frames: u64 = 0;
    let mut output_err: Option<String> = None;
    let mut dur_updated = false;

    loop {
        if cancel.load(Ordering::Relaxed) {
            break;
        }

        let maybe_chunk = tokio::select! {
            _ = cancel_notify.notified() => None,
            c = pcm_rx.recv() => c,
        };

        let Some(chunk) = maybe_chunk else {
            break;
        };

        if !dur_updated && let Ok(detected_dur) = dur_rx.try_recv() {
            dur_updated = true;
            let mut st = inner.status.lock().unwrap();
            if st.generation == gen_id && st.dur <= 0.0 && detected_dur > 0.0 {
                st.dur = detected_dur;
            }
        }

        let b64 = BASE64.encode(&chunk);
        let rpc_res = inner
            .host
            .call(
                "music.pcm",
                json!({"first": is_first, "pcm": b64}),
                Duration::from_secs(5),
            )
            .await;
        is_first = false;

        let write_res = match rpc_res {
            Ok(Value::Null) => sink.write(None, &chunk).await,
            Ok(obj) => {
                let active = obj["active"].as_bool().unwrap_or(false);
                let device = obj["device"].as_str().filter(|s| !s.is_empty());
                if !active {
                    sink.write(device, &chunk).await
                } else {
                    used_host_mixer = true;
                    let ret_pcm = obj["pcm"].as_str().unwrap_or("");
                    if !ret_pcm.is_empty() {
                        match BASE64.decode(ret_pcm) {
                            Ok(decoded) => sink.write(device, &decoded).await,
                            Err(e) => Err(io::Error::other(format!("ошибка base64 music.pcm: {e}"))),
                        }
                    } else {
                        // Ядро воспроизводит поток само (например, Bluetooth-микшер) или буферизует мультирум.
                        Ok(())
                    }
                }
            }
            Err(_) => sink.write(None, &chunk).await,
        };

        if let Err(e) = write_res {
            output_err = Some(format!("ошибка аудиовывода: {e}"));
            cancel.store(true, Ordering::SeqCst);
            cancel_notify.notify_waiters();
            break;
        }

        played_frames += (chunk.len() / BYTES_PER_FRAME) as u64;
        let pos = start_sec + played_frames as f64 / TARGET_RATE as f64;
        {
            let mut st = inner.status.lock().unwrap();
            if st.generation == gen_id {
                st.pos = pos;
                st.playing = true;
                st.buffering = false;
            }
        }
    }

    // Дренируем буфер `music.pcm` при завершении или отмене и чисто закрываем локальный вывод.
    if used_host_mixer {
        if cancel.load(Ordering::Relaxed) {
            let _ = inner
                .host
                .call(
                    "music.pcm",
                    json!({"first": false, "pcm": ""}),
                    Duration::from_secs(1),
                )
                .await;
        } else {
            for _ in 0..MAX_DRAIN_ITERS {
                if cancel.load(Ordering::Relaxed) {
                    break;
                }
                match inner
                    .host
                    .call(
                        "music.pcm",
                        json!({"first": false, "pcm": ""}),
                        Duration::from_secs(3),
                    )
                    .await
                {
                    Ok(obj) if obj["active"].as_bool().unwrap_or(false) => {
                        let device = obj["device"].as_str().filter(|s| !s.is_empty());
                        let ret_pcm = obj["pcm"].as_str().unwrap_or("");
                        if !ret_pcm.is_empty() {
                            if let Ok(decoded) = BASE64.decode(ret_pcm)
                                && sink.write(device, &decoded).await.is_err()
                            {
                                break;
                            }
                        } else if !obj["paced"].as_bool().unwrap_or(false) {
                            break;
                        }
                    }
                    _ => break,
                }
            }
        }
    }

    if cancel.load(Ordering::Relaxed) {
        sink.kill().await;
    } else {
        sink.close().await;
    }

    // Закрываем приёмник PCM, чтобы декодер и загрузчик гарантированно завершились.
    drop(pcm_rx);

    let decode_res = match decode_handle.await {
        Ok(r) => r,
        Err(e) => Err(format!("сбой потока декодирования: {e}")),
    };
    let download_res = match download_handle.await {
        Ok(r) => r,
        Err(e) => Err(format!("сбой задачи загрузки: {e}")),
    };

    if let Some(err) = output_err {
        return Err(err);
    }
    if cancel.load(Ordering::Relaxed) {
        return Ok(());
    }
    download_res?;
    decode_res
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resampler_44100_to_48000_output_frame_count() {
        let mut r = Resampler::default();
        // 1 second of 44.1 kHz stereo in 10 chunks of 4410 frames.
        let mut total_out = 0usize;
        let mut out = Vec::new();
        for chunk_idx in 0..10 {
            let input: Vec<(f32, f32)> = (0..4410)
                .map(|i| {
                    let t = (chunk_idx * 4410 + i) as f32 / 44100.0;
                    let s = (t * 440.0 * std::f32::consts::TAU).sin();
                    (s, -s)
                })
                .collect();
            r.push_stereo(44_100, &input, &mut out);
            total_out += out.len();
        }
        // Expect ~48000 frames (within 2 frames due to edge interpolation).
        assert!(
            (47_998..=48_002).contains(&total_out),
            "expected ~48000 frames, got {total_out}"
        );
    }

    #[test]
    fn resampler_48000_passthrough() {
        let mut r = Resampler::default();
        let input = vec![(0.25, -0.5), (0.75, 0.125), (-1.0, 1.0)];
        let mut out = Vec::new();
        r.push_stereo(48_000, &input, &mut out);
        assert_eq!(out, input);
    }

    #[test]
    fn resampler_empty_input_clears_output() {
        let mut r = Resampler::default();
        let mut out = vec![(1.0, 1.0)];
        r.push_stereo(44_100, &[], &mut out);
        assert!(out.is_empty());

        let mut out2 = vec![(1.0, 1.0)];
        r.push_stereo(0, &[(0.5, 0.5)], &mut out2);
        assert!(out2.is_empty());
    }

    #[test]
    fn samples_to_s16le_gain_and_clipping() {
        let mut current_gain = 1.0_f32;
        let mut frame_index = FADE_IN_FRAMES; // past fade-in
        let mut out = Vec::new();

        // Values beyond [-1.0, 1.0] must clip cleanly; NaN becomes 0.
        let samples = vec![(2.0, -2.0), (0.5, -0.5), (f32::NAN, 0.0)];
        samples_to_s16le(&samples, 1.0, &mut current_gain, &mut frame_index, &mut out);

        assert_eq!(out.len(), samples.len() * BYTES_PER_FRAME);
        let decoded: Vec<i16> = out
            .as_chunks::<2>().0.iter()
            .map(|b| i16::from_le_bytes([b[0], b[1]]))
            .collect();

        assert_eq!(decoded[0], i16::MAX);
        assert_eq!(decoded[1], -i16::MAX);
        assert!((decoded[2] - 16384).abs() <= 1);
        assert!((decoded[3] + 16384).abs() <= 1);
        assert_eq!(decoded[4], 0);
        assert_eq!(decoded[5], 0);

        // Verify gain scaling (0.5) and fade-in starts from 0.
        let mut fade_gain = 0.5_f32;
        let mut fade_frame = 0_u64;
        let mut fade_out = Vec::new();
        samples_to_s16le(&[(1.0, 1.0)], 0.5, &mut fade_gain, &mut fade_frame, &mut fade_out);
        let first_l = i16::from_le_bytes([fade_out[0], fade_out[1]]);
        let first_r = i16::from_le_bytes([fade_out[2], fade_out[3]]);
        assert_eq!(first_l, 0);
        assert_eq!(first_r, 0);
    }

    #[test]
    fn pipe_reader_reads_across_multiple_chunks_until_eof() {
        let (tx, rx) = std_mpsc::sync_channel::<Vec<u8>>(4);
        let producer = std::thread::spawn(move || {
            tx.send(b"hello ".to_vec()).unwrap();
            tx.send(Vec::new()).unwrap(); // empty chunk should be skipped
            tx.send(b"deezer ".to_vec()).unwrap();
            tx.send(b"audio!".to_vec()).unwrap();
            // drop tx -> EOF
        });

        let mut reader = PipeReader::new(rx);
        let mut result = Vec::new();
        let mut buf = [0u8; 4]; // small buffer to force partial reads across chunk boundaries
        loop {
            let n = reader.read(&mut buf).unwrap();
            if n == 0 {
                break;
            }
            result.extend_from_slice(&buf[..n]);
        }
        producer.join().unwrap();

        assert_eq!(result, b"hello deezer audio!");
        // Subsequent reads continue returning 0 (EOF).
        assert_eq!(reader.read(&mut buf).unwrap(), 0);
    }

    #[test]
    fn to_mono_downmixes_stereo_s16le() {
        let mut stereo = Vec::new();
        for (l, r) in [
            (1000_i16, -1000_i16),
            (1000, 3000),
            (i16::MAX, i16::MAX),
            (i16::MIN, i16::MIN),
        ] {
            stereo.extend_from_slice(&l.to_le_bytes());
            stereo.extend_from_slice(&r.to_le_bytes());
        }
        // Trailing incomplete frame bytes should be ignored.
        stereo.extend_from_slice(&[0x12, 0x34]);

        let mono = to_mono(&stereo);
        assert_eq!(mono.len(), 8);
        let samples: Vec<i16> = mono
            .chunks_exact(2)
            .map(|b| i16::from_le_bytes([b[0], b[1]]))
            .collect();
        assert_eq!(samples, vec![0, 2000, i16::MAX, i16::MIN]);
    }
}
