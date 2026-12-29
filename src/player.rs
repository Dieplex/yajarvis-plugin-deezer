//! Плеер Deezer: управление состоянием воспроизведения, очередью, историей,
//! мультиаккаунтом и обработкой протокола `music` YaJarvis.

use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use jarvis_plugin_sdk::process::HostLink;
use rand::seq::SliceRandom;
use serde_json::{Map, Value, json};
use tokio::sync::{Mutex, RwLock, mpsc};

use crate::accounts::{AccountStore, parse_aliases};
use crate::audio::{AudioEngine, AudioStatus};
use crate::commands::{FastAction, extract_flow_mood, parse_fast_command};
use crate::deezer::DeezerClient;
use crate::types::{
    Account, FlowMood, PlaybackPhase, PlaylistItem, PluginSettings, Quality, RepeatMode, Speaker,
    Track, norm_text,
};

const MAX_HISTORY: usize = 40;
const MAX_PREV_STACK: usize = 30;
const MAX_NEXT_SNAPSHOT: usize = 50;
const MAX_CONSECUTIVE_ERRORS: u32 = 3;

/// Внутреннее состояние воспроизведения плеера.
#[derive(Clone, Debug)]
pub struct PlaybackState {
    pub phase: PlaybackPhase,
    pub track: Track,
    pub pos: f64,
    pub dur: f64,
    pub queue: Vec<Track>,
    pub related: Vec<Track>,
    pub prev_stack: Vec<Track>,
    pub history: Vec<Track>,
    pub liked_ids: HashSet<String>,
    pub radio: bool,
    pub repeat_mode: RepeatMode,
    pub playlist: bool,
    pub played: Vec<Track>,
    pub flow_mode: bool,
    pub flow_mood: FlowMood,
    pub audio_gen: u64,
    pub consecutive_errors: u32,
    pub error: String,
}

impl Default for PlaybackState {
    fn default() -> Self {
        Self {
            phase: PlaybackPhase::Idle,
            track: Track::empty(),
            pos: 0.0,
            dur: 0.0,
            queue: Vec::new(),
            related: Vec::new(),
            prev_stack: Vec::new(),
            history: Vec::new(),
            liked_ids: HashSet::new(),
            radio: true,
            repeat_mode: RepeatMode::Off,
            playlist: false,
            played: Vec::new(),
            flow_mode: false,
            flow_mood: FlowMood::Default,
            audio_gen: 0,
            consecutive_errors: 0,
            error: String::new(),
        }
    }
}

impl PlaybackState {
    pub fn is_active(&self) -> bool {
        matches!(
            self.phase,
            PlaybackPhase::Loading
                | PlaybackPhase::Buffering
                | PlaybackPhase::Playing
                | PlaybackPhase::Paused
        ) && !self.track.is_empty()
    }

    pub fn is_playing(&self) -> bool {
        matches!(
            self.phase,
            PlaybackPhase::Loading | PlaybackPhase::Buffering | PlaybackPhase::Playing
        )
    }

    pub fn sync_from_audio(&mut self, ast: &AudioStatus) {
        if !self.is_playing() || ast.generation != self.audio_gen {
            return;
        }
        if ast.playing {
            self.phase = PlaybackPhase::Playing;
            self.pos = ast.pos;
            if ast.dur > 0.0 {
                self.dur = ast.dur;
            }
            self.consecutive_errors = 0;
        } else if ast.buffering {
            self.phase = PlaybackPhase::Buffering;
        }
        if let Some(err) = &ast.error
            && !err.is_empty() {
                self.error = err.clone();
            }
    }

    /// Добавляет трек в историю (без дубликатов по `id`, самые свежие в начале, лимит 40).
    pub fn record_history(&mut self, mut track: Track) {
        if track.is_empty() {
            return;
        }
        let now_s = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        track.updated = Some(now_s);
        self.history.retain(|t| t.id != track.id);
        self.history.insert(0, track);
        if self.history.len() > MAX_HISTORY {
            self.history.truncate(MAX_HISTORY);
        }
    }

    pub fn push_prev(&mut self, track: Track) {
        if track.is_empty() {
            return;
        }
        if self.prev_stack.last().map(|t| t.id.as_str()) != Some(track.id.as_str()) {
            self.prev_stack.push(track);
            if self.prev_stack.len() > MAX_PREV_STACK {
                self.prev_stack.remove(0);
            }
        }
    }

    /// Применяет изменение режима повтора (`mode` / `on` / переключение).
    pub fn apply_repeat(&mut self, mode: Option<&str>, on: Option<bool>) -> bool {
        if let Some(m) = mode {
            self.repeat_mode = match m.trim().to_ascii_lowercase().as_str() {
                "one" => RepeatMode::One,
                "all" => RepeatMode::All,
                _ => RepeatMode::Off,
            };
        } else if let Some(flag) = on {
            self.repeat_mode = if flag {
                RepeatMode::One
            } else {
                RepeatMode::Off
            };
        } else {
            self.repeat_mode = if self.repeat_mode == RepeatMode::One {
                RepeatMode::Off
            } else {
                RepeatMode::One
            };
        }
        if !self.playlist && self.repeat_mode != RepeatMode::All {
            self.played.clear();
        }
        self.repeat_mode == RepeatMode::One
    }

    /// Перемещает элемент в объединённом списке (`queue` + `related`).
    pub fn queue_move(
        &mut self,
        index: usize,
        to: usize,
        expected: Option<&str>,
        target: Option<&str>,
    ) -> Result<(), String> {
        let include_related = self.radio || self.flow_mode;
        let q_len = self.queue.len();
        let total = q_len + if include_related { self.related.len() } else { 0 };

        if index >= total || to >= total {
            return Err("Неверная позиция".to_string());
        }

        let src_in_queue = index < q_len;
        let src_id = if src_in_queue {
            self.queue[index].id.as_str()
        } else {
            self.related[index - q_len].id.as_str()
        };
        if let Some(exp) = expected
            && exp != src_id {
                return Err("Очередь уже изменилась".to_string());
            }

        let dst_in_queue = to < q_len;
        let dst_id = if dst_in_queue {
            self.queue[to].id.as_str()
        } else {
            self.related[to - q_len].id.as_str()
        };
        if let Some(tgt) = target
            && tgt != dst_id {
                return Err("Очередь уже изменилась".to_string());
            }

        if index == to {
            return Ok(());
        }

        let tr = if src_in_queue {
            self.queue.remove(index)
        } else {
            self.related.remove(index - q_len)
        };

        if src_in_queue && dst_in_queue {
            self.queue.insert(to, tr);
        } else if !src_in_queue && !dst_in_queue {
            let rel_to = (to - q_len).min(self.related.len());
            self.related.insert(rel_to, tr);
        } else {
            // Перемещение между `queue` и `related`: переносим недостающие элементы из `related` в `queue`.
            while self.queue.len() < to && !self.related.is_empty() {
                let moved = self.related.remove(0);
                self.queue.push(moved);
            }
            let pos = to.min(self.queue.len());
            self.queue.insert(pos, tr);
        }

        Ok(())
    }

    /// Удаляет и возвращает элемент по общему индексу (`queue` + `related`).
    pub fn queue_remove(&mut self, index: usize, expected: Option<&str>) -> Result<Track, String> {
        let include_related = self.radio || self.flow_mode;
        let q_len = self.queue.len();
        let total = q_len + if include_related { self.related.len() } else { 0 };
        if index >= total {
            return Err("Неверная позиция".to_string());
        }

        let tr_id = if index < q_len {
            self.queue[index].id.as_str()
        } else {
            self.related[index - q_len].id.as_str()
        };
        if let Some(exp) = expected
            && exp != tr_id {
                return Err("Очередь уже изменилась".to_string());
            }

        if index < q_len {
            Ok(self.queue.remove(index))
        } else {
            Ok(self.related.remove(index - q_len))
        }
    }
}

struct PlayerInner {
    accounts: Arc<Mutex<AccountStore>>,
    deezer: DeezerClient,
    audio: AudioEngine,
    settings: Arc<RwLock<PluginSettings>>,
    state: Arc<Mutex<PlaybackState>>,
    history_path: PathBuf,
}

/// Основной плеер плагина Deezer.
#[derive(Clone)]
pub struct Player {
    inner: Arc<PlayerInner>,
}

impl Player {
    pub fn new(
        data_dir: PathBuf,
        settings: PluginSettings,
        host: HostLink,
    ) -> (Self, mpsc::UnboundedReceiver<u64>) {
        let mut store = AccountStore::load(data_dir.join("accounts.json"));
        if !settings.arl.trim().is_empty() && store.find_by_arl(&settings.arl).is_none() {
            let select = store.is_empty();
            let _ = store.upsert_account(&settings.arl, None, None, None, select);
        }

        let history_path = data_dir.join("history.json");
        let mut st = PlaybackState {
            flow_mood: settings.flow_mood,
            ..PlaybackState::default()
        };
        st.history = load_history(&history_path);

        let (audio, ended_rx) = AudioEngine::new(host);
        let player = Self {
            inner: Arc::new(PlayerInner {
                accounts: Arc::new(Mutex::new(store)),
                deezer: DeezerClient::new(),
                audio,
                settings: Arc::new(RwLock::new(settings)),
                state: Arc::new(Mutex::new(st)),
                history_path,
            }),
        };

        (player, ended_rx)
    }

    pub async fn apply_settings(&self, settings: PluginSettings) {
        let new_arl = settings.arl.trim().to_string();
        let new_mood = settings.flow_mood;
        {
            let mut guard = self.inner.settings.write().await;
            *guard = settings;
        }
        {
            let mut st = self.inner.state.lock().await;
            if !st.flow_mode {
                st.flow_mood = new_mood;
            }
        }
        if !new_arl.is_empty() {
            let mut store = self.inner.accounts.lock().await;
            if store.find_by_arl(&new_arl).is_none() {
                let select = store.is_empty();
                let _ = store.upsert_account(&new_arl, None, None, None, select);
            }
        }
    }

    pub fn set_volume(&self, v: f32) {
        self.inner.audio.set_gain(v);
    }

    pub async fn shutdown(&self) {
        self.halt(false).await;
        crate::net::close();
    }

    pub fn accounts_store(&self) -> Arc<Mutex<AccountStore>> {
        Arc::clone(&self.inner.accounts)
    }

    pub fn deezer(&self) -> &DeezerClient {
        &self.inner.deezer
    }

    /// Обработка завершения воспроизведения трека от `AudioEngine`.
    pub async fn on_track_ended(&self, generation: u64) {
        let ast = self.inner.audio.status();
        let replay_track = {
            let mut st = self.inner.state.lock().await;
            if generation != st.audio_gen
                || matches!(st.phase, PlaybackPhase::Idle | PlaybackPhase::Paused)
            {
                return;
            }

            if ast.generation == generation {
                if let Some(err) = ast.error.as_deref() {
                    if !err.is_empty() {
                        eprintln!("deezer-плагин: ошибка аудиопотока: {err}");
                        st.error = err.to_string();
                        st.consecutive_errors = st.consecutive_errors.saturating_add(1);
                        if st.consecutive_errors >= MAX_CONSECUTIVE_ERRORS {
                            let err_keep = st.error.clone();
                            drop(st);
                            self.halt(false).await;
                            let mut st2 = self.inner.state.lock().await;
                            st2.error = err_keep;
                            return;
                        }
                        None
                    } else {
                        st.consecutive_errors = 0;
                        if st.repeat_mode == RepeatMode::One && !st.track.is_empty() {
                            Some(st.track.clone())
                        } else {
                            None
                        }
                    }
                } else {
                    st.consecutive_errors = 0;
                    if st.repeat_mode == RepeatMode::One && !st.track.is_empty() {
                        Some(st.track.clone())
                    } else {
                        None
                    }
                }
            } else {
                st.consecutive_errors = 0;
                if st.repeat_mode == RepeatMode::One && !st.track.is_empty() {
                    Some(st.track.clone())
                } else {
                    None
                }
            }
        };

        if let Some(tr) = replay_track {
            if let Err(err) = self.start_track(tr, 0.0).await {
                eprintln!("deezer-плагин: ошибка повтора трека: {err}");
            }
            return;
        }

        // Пытаемся перейти к следующему треку (до 3 попыток при ошибке потока).
        for _ in 0..MAX_CONSECUTIVE_ERRORS {
            match self.advance_next(false).await {
                Ok(_) => return,
                Err(err) => {
                    eprintln!("deezer-плагин: ошибка следующего трека: {err}");
                    let stop_now = {
                        let mut st = self.inner.state.lock().await;
                        st.error = err.clone();
                        st.consecutive_errors = st.consecutive_errors.saturating_add(1);
                        st.consecutive_errors >= MAX_CONSECUTIVE_ERRORS
                    };
                    if stop_now {
                        self.halt(false).await;
                        let mut st = self.inner.state.lock().await;
                        st.error = err;
                        return;
                    }
                }
            }
        }
    }

    /// Состояние плеера в формате YaJarvis `Remote`.
    pub async fn remote_state(&self) -> Value {
        let ast = self.inner.audio.status();
        let mut st = self.inner.state.lock().await;
        st.sync_from_audio(&ast);
        build_remote_state_json(&st)
    }

    /// Полный снимок состояния плеера для UI-панели YaJarvis.
    pub async fn build_snapshot(&self) -> Value {
        let ast = self.inner.audio.status();
        let (acc_label, acc_id) = {
            let store = self.inner.accounts.lock().await;
            match store.playback_account() {
                Some(a) => (AccountStore::display_label(a), a.id.clone()),
                None => (String::new(), String::new()),
            }
        };
        let mut st = self.inner.state.lock().await;
        st.sync_from_audio(&ast);
        build_snapshot_json(&st, &acc_label, &acc_id)
    }

    async fn ok_reply(&self, value: Value) -> Result<Value, String> {
        let state = self.remote_state().await;
        Ok(json!({
            "state": state,
            "value": value,
        }))
    }

    /// Главный обработчик RPC-операций `music` YaJarvis.
    pub async fn handle_music(&self, op: &str, args: &Value) -> Result<Value, String> {
        let op = op.trim();
        let args_map = args.as_object();

        match op {
            "state" | "status" => {
                let rs = self.remote_state().await;
                self.ok_reply(rs).await
            }
            "snapshot" => {
                let snap = self.build_snapshot().await;
                self.ok_reply(snap).await
            }
            "accounts_list" => {
                let is_playing = self.inner.state.lock().await.is_playing();
                let store = self.inner.accounts.lock().await;
                let def_id = store.default_account_id().to_string();
                let pb_id = store.playback_account_id().to_string();
                let list = store.public_list(is_playing);
                let configured = !store.is_empty();
                drop(store);
                self.ok_reply(json!({
                    "accounts": list,
                    "active_id": def_id,
                    "default_account_id": def_id,
                    "active_account_id": def_id,
                    "playback_id": pb_id,
                    "configured": configured,
                }))
                .await
            }
            "account_add" => {
                let arl = arg_str(args_map, "arl")
                    .or_else(|| arg_str(args_map, "token"))
                    .unwrap_or_default();
                let label = arg_str(args_map, "label");
                let aliases = args_map.and_then(|m| m.get("aliases")).map(parse_aliases);
                let voiceprint_id = arg_str(args_map, "voiceprint_id");
                let select = arg_bool(args_map, "select")
                    .or_else(|| arg_bool(args_map, "set_active"))
                    .unwrap_or(false);

                let acc = {
                    let mut store = self.inner.accounts.lock().await;
                    store.upsert_account(
                        &arl,
                        label.as_deref(),
                        aliases,
                        voiceprint_id.as_deref(),
                        select,
                    )?
                };

                // Пробуем сразу проверить сессию (без отказа, если сейчас нет сети).
                if let Ok(sess) = self.inner.deezer.get_user_data(&acc.arl, true).await {
                    let mut store = self.inner.accounts.lock().await;
                    store.update_verified_info(
                        &acc.id,
                        sess.user_id,
                        &sess.display_name,
                        &sess.email,
                        &sess.country,
                        sess.can_stream_hq,
                        sess.can_stream_lossless,
                    );
                }

                let is_playing = self.inner.state.lock().await.is_playing();
                let store = self.inner.accounts.lock().await;
                let updated = store.find_by_id(&acc.id).cloned().unwrap_or(acc);
                let pub_acc = store.public_view(&updated, is_playing);
                let list = store.public_list(is_playing);
                let def_id = store.default_account_id().to_string();
                let pb_id = store.playback_account_id().to_string();
                let configured = !store.is_empty();
                drop(store);

                self.ok_reply(json!({
                    "account": pub_acc,
                    "accounts": list,
                    "active_id": def_id,
                    "default_account_id": def_id,
                    "active_account_id": def_id,
                    "playback_id": pb_id,
                    "configured": configured,
                }))
                .await
            }
            "account_select" => {
                let target_q = arg_str(args_map, "id")
                    .filter(|s| !s.is_empty())
                    .or_else(|| arg_str(args_map, "account"))
                    .unwrap_or_default();
                let (acc, changed) = {
                    let mut store = self.inner.accounts.lock().await;
                    let prev_pb = store.playback_account_id().to_string();
                    let acc = store.select_default(&target_q)?;
                    let changed = prev_pb != acc.id;
                    (acc, changed)
                };
                if changed {
                    self.inner.state.lock().await.liked_ids.clear();
                }

                let is_playing = self.inner.state.lock().await.is_playing();
                let store = self.inner.accounts.lock().await;
                let pub_acc = store.public_view(&acc, is_playing);
                let list = store.public_list(is_playing);
                let pb_id = store.playback_account_id().to_string();
                drop(store);

                self.ok_reply(json!({
                    "account": pub_acc,
                    "active_id": acc.id,
                    "default_account_id": acc.id,
                    "active_account_id": acc.id,
                    "playback_id": pb_id,
                    "accounts": list,
                }))
                .await
            }
            "account_update" => {
                let id = arg_str(args_map, "id").unwrap_or_default();
                let label = arg_str(args_map, "label");
                let aliases = args_map.and_then(|m| m.get("aliases")).map(parse_aliases);
                let voiceprint_id = arg_str(args_map, "voiceprint_id");
                let arl = arg_str(args_map, "arl").or_else(|| arg_str(args_map, "token"));

                let acc = {
                    let mut store = self.inner.accounts.lock().await;
                    store.update_account(
                        &id,
                        label.as_deref(),
                        aliases,
                        voiceprint_id.as_deref(),
                        arl.as_deref(),
                    )?
                };
                if let Some(ref new_arl) = arl {
                    self.inner.deezer.invalidate_session(new_arl).await;
                }

                let is_playing = self.inner.state.lock().await.is_playing();
                let store = self.inner.accounts.lock().await;
                let pub_acc = store.public_view(&acc, is_playing);
                let list = store.public_list(is_playing);
                let def_id = store.default_account_id().to_string();
                let pb_id = store.playback_account_id().to_string();
                drop(store);

                self.ok_reply(json!({
                    "account": pub_acc,
                    "active_id": def_id,
                    "default_account_id": def_id,
                    "active_account_id": def_id,
                    "playback_id": pb_id,
                    "accounts": list,
                }))
                .await
            }
            "account_remove" => {
                let id = arg_str(args_map, "id").unwrap_or_default();
                let (removed, was_playing) = {
                    let mut store = self.inner.accounts.lock().await;
                    store.remove_account(&id)?
                };
                self.inner.deezer.invalidate_session(&removed.arl).await;
                if was_playing {
                    self.halt(false).await;
                    self.inner.state.lock().await.liked_ids.clear();
                }

                let is_playing = self.inner.state.lock().await.is_playing();
                let store = self.inner.accounts.lock().await;
                let list = store.public_list(is_playing);
                let def_id = store.default_account_id().to_string();
                let pb_id = store.playback_account_id().to_string();
                let configured = !store.is_empty();
                drop(store);

                self.ok_reply(json!({
                    "removed": true,
                    "active_id": def_id,
                    "default_account_id": def_id,
                    "active_account_id": def_id,
                    "playback_id": pb_id,
                    "configured": configured,
                    "accounts": list,
                }))
                .await
            }
            "account_clear" => {
                self.halt(false).await;
                {
                    let mut store = self.inner.accounts.lock().await;
                    store.clear();
                }
                self.inner.state.lock().await.liked_ids.clear();

                self.ok_reply(json!({
                    "cleared": true,
                    "configured": false,
                    "active_id": "",
                    "default_account_id": "",
                    "active_account_id": "",
                    "playback_id": "",
                    "accounts": [],
                }))
                .await
            }
            "account_check" => {
                let target_id = arg_str(args_map, "id").filter(|s| !s.is_empty());
                let (acc, msg) = self.check_account_inner(target_id.as_deref()).await?;

                let is_playing = self.inner.state.lock().await.is_playing();
                let store = self.inner.accounts.lock().await;
                let pub_acc = store.public_view(&acc, is_playing);
                let list = store.public_list(is_playing);
                drop(store);

                self.ok_reply(json!({
                    "account": pub_acc,
                    "message": msg,
                    "accounts": list,
                }))
                .await
            }
            "account_wave" | "account_flow" => {
                let explicit = arg_str(args_map, "id")
                    .filter(|s| !s.is_empty())
                    .or_else(|| arg_str(args_map, "account"));
                let speaker = parse_speaker_arg(args_map);
                let (acc, _) = self
                    .resolve_and_activate(explicit.as_deref(), "", speaker.as_ref())
                    .await?;
                let mood = arg_str(args_map, "mood")
                    .filter(|s| !s.is_empty())
                    .map(|s| FlowMood::from_str_opt(&s));
                let tr = self.start_flow(&acc, mood).await?;
                let label = AccountStore::display_label(&acc);
                let artist = if tr.author.is_empty() {
                    String::new()
                } else {
                    format!("{} — ", tr.author)
                };
                let msg = format!("Включил Deezer Flow ({label}): {artist}{}", tr.title);
                self.ok_reply(json!({
                    "ID": tr.id,
                    "Title": tr.title,
                    "Author": tr.author,
                    "Album": tr.album,
                    "Art": tr.art,
                    "Url": tr.url,
                    "Duration": tr.duration,
                    "track": tr,
                    "wave": true,
                    "account": label,
                    "account_name": label,
                    "account_id": acc.id,
                    "message": msg,
                }))
                .await
            }
            "account" => {
                let is_playing = self.inner.state.lock().await.is_playing();
                let store = self.inner.accounts.lock().await;
                let Some(acc) = store.default_account().cloned() else {
                    drop(store);
                    return self
                        .ok_reply(json!({
                            "signed_in": false,
                            "accounts": [],
                            "active_id": "",
                        }))
                        .await;
                };
                let def_id = store.default_account_id().to_string();
                let list = store.public_list(is_playing);
                drop(store);

                self.ok_reply(json!({
                    "signed_in": true,
                    "id": acc.id,
                    "login": acc.email,
                    "display_name": acc.display_name,
                    "has_hq": acc.has_hq,
                    "has_lossless": acc.has_lossless,
                    "active_id": def_id,
                    "accounts": list,
                }))
                .await
            }
            "play" => {
                let explicit = arg_str(args_map, "account");
                let speaker = parse_speaker_arg(args_map);
                let autoplay = arg_bool(args_map, "autoplay").unwrap_or(false);
                let raw_q = arg_str(args_map, "query").unwrap_or_default();

                let (acc, q) = self
                    .resolve_and_activate(explicit.as_deref(), &raw_q, speaker.as_ref())
                    .await?;

                if autoplay || is_flow_query(&q) {
                    let (mood, _) = extract_flow_mood(&q);
                    let tr = self.start_flow(&acc, mood).await?;
                    let mut res = json!({
                        "ID": tr.id,
                        "Title": tr.title,
                        "Author": tr.author,
                        "Album": tr.album,
                        "Art": tr.art,
                        "Url": tr.url,
                        "Duration": tr.duration,
                        "track": tr,
                        "wave": true,
                    });
                    self.attach_account_meta(&mut res, &acc).await;
                    return self.ok_reply(res).await;
                }

                if is_liked_query(&q) {
                    let shuffle = norm_text(&q).contains("перемеш");
                    let mut res = self.play_liked(&acc, shuffle, false, None).await?;
                    self.attach_account_meta(&mut res, &acc).await;
                    return self.ok_reply(res).await;
                }

                if let Some(album_q) = extract_album_query(&q) {
                    let mut res = self.play_album_by_query(&album_q, false).await?;
                    self.attach_account_meta(&mut res, &acc).await;
                    return self.ok_reply(res).await;
                }

                if let Some(pl_q) = extract_playlist_query(&q) {
                    let shuffle = norm_text(&q).contains("перемеш");
                    let mut res = self.play_playlist_by_query(&acc, &pl_q, shuffle, false).await?;
                    self.attach_account_meta(&mut res, &acc).await;
                    return self.ok_reply(res).await;
                }

                let tracks = self.inner.deezer.search(&q, None, 20).await?;
                if tracks.is_empty() {
                    return Err(format!("Ничего не нашёл в Deezer по запросу «{q}»"));
                }
                let tr = self.begin_batch(tracks, false, false, Vec::new()).await?;
                let mut res = serde_json::to_value(&tr).unwrap_or(Value::Null);
                self.attach_account_meta(&mut res, &acc).await;
                self.ok_reply(res).await
            }
            "play_id" => {
                let explicit = arg_str(args_map, "account");
                let speaker = parse_speaker_arg(args_map);
                let (acc, _) = self
                    .resolve_and_activate(explicit.as_deref(), "", speaker.as_ref())
                    .await?;
                let id = arg_str(args_map, "id").unwrap_or_default();
                if id.is_empty() {
                    return Err("Не указан id трека".to_string());
                }
                let tr = self.inner.deezer.track_by_id(&acc.arl, &id).await?;
                {
                    let mut st = self.inner.state.lock().await;
                    st.flow_mode = false;
                    st.playlist = false;
                    if st.repeat_mode == RepeatMode::All {
                        st.repeat_mode = RepeatMode::Off;
                    }
                    st.queue.clear();
                    st.related.clear();
                    st.played.clear();
                    st.consecutive_errors = 0;
                }
                let started = self.start_track(tr, 0.0).await?;
                let mut res = serde_json::to_value(&started).unwrap_or(Value::Null);
                self.attach_account_meta(&mut res, &acc).await;
                self.ok_reply(res).await
            }
            "play_liked" => {
                let explicit = arg_str(args_map, "account");
                let speaker = parse_speaker_arg(args_map);
                let (acc, _) = self
                    .resolve_and_activate(explicit.as_deref(), "", speaker.as_ref())
                    .await?;
                let shuffle = arg_bool(args_map, "shuffle").unwrap_or(false);
                let queue_only = arg_bool(args_map, "queue").unwrap_or(false);
                let index = arg_usize(args_map, "index");
                let mut res = self.play_liked(&acc, shuffle, queue_only, index).await?;
                self.attach_account_meta(&mut res, &acc).await;
                self.ok_reply(res).await
            }
            "play_playlist" => {
                let explicit = arg_str(args_map, "account");
                let speaker = parse_speaker_arg(args_map);
                let raw_q = arg_str(args_map, "query").unwrap_or_default();
                let (acc, q) = self
                    .resolve_and_activate(explicit.as_deref(), &raw_q, speaker.as_ref())
                    .await?;
                let shuffle = arg_bool(args_map, "shuffle").unwrap_or(false);
                let queue_only = arg_bool(args_map, "queue").unwrap_or(false);
                let index = arg_usize(args_map, "index");
                let cid = arg_str(args_map, "id").unwrap_or_default();

                let mut res = match cid.as_str() {
                    "liked" => self.play_liked(&acc, shuffle, queue_only, index).await?,
                    "flow" => {
                        let tr = self.start_flow(&acc, None).await?;
                        json!({
                            "ID": tr.id,
                            "Title": tr.title,
                            "Author": tr.author,
                            "Album": tr.album,
                            "Art": tr.art,
                            "Url": tr.url,
                            "Duration": tr.duration,
                            "track": tr,
                            "wave": true,
                        })
                    }
                    "chart" => {
                        let tracks = self.inner.deezer.chart_tracks().await?;
                        self.play_track_batch(
                            tracks,
                            "Чарт Deezer",
                            "В чарте нет доступных треков",
                            shuffle,
                            queue_only,
                            index,
                        )
                        .await?
                    }
                    _ if cid.starts_with("album:") => {
                        let aid = cid.trim_start_matches("album:");
                        let (tracks, title) = self.inner.deezer.album_tracks(aid).await?;
                        self.play_track_batch(
                            tracks,
                            &title,
                            "В альбоме нет доступных треков",
                            shuffle,
                            queue_only,
                            index,
                        )
                        .await?
                    }
                    _ if cid.starts_with("artist:") => {
                        let aid = cid.trim_start_matches("artist:");
                        let (tracks, title) = self.inner.deezer.artist_top(aid).await?;
                        self.play_track_batch(
                            tracks,
                            &title,
                            "У исполнителя нет доступных треков",
                            shuffle,
                            queue_only,
                            index,
                        )
                        .await?
                    }
                    _ if !cid.is_empty() => {
                        let (tracks, title) =
                            self.inner.deezer.playlist_tracks(&acc.arl, &cid).await?;
                        self.play_track_batch(
                            tracks,
                            &title,
                            "В плейлисте нет доступных треков",
                            shuffle,
                            queue_only,
                            index,
                        )
                        .await?
                    }
                    _ => {
                        self.play_playlist_by_query(&acc, &q, shuffle, queue_only)
                            .await?
                    }
                };
                self.attach_account_meta(&mut res, &acc).await;
                self.ok_reply(res).await
            }
            "play_album" => {
                let explicit = arg_str(args_map, "account");
                let speaker = parse_speaker_arg(args_map);
                let (acc, _) = self
                    .resolve_and_activate(explicit.as_deref(), "", speaker.as_ref())
                    .await?;
                let id = arg_str(args_map, "id").unwrap_or_default();
                if id.is_empty() {
                    return Err("Не указан id альбома".to_string());
                }
                let shuffle = arg_bool(args_map, "shuffle").unwrap_or(false);
                let queue_only = arg_bool(args_map, "queue").unwrap_or(false);
                let index = arg_usize(args_map, "index");
                let (tracks, title) = self.inner.deezer.album_tracks(&id).await?;
                let mut res = self
                    .play_track_batch(
                        tracks,
                        &title,
                        &format!("В альбоме #{id} нет доступных треков"),
                        shuffle,
                        queue_only,
                        index,
                    )
                    .await?;
                self.attach_account_meta(&mut res, &acc).await;
                self.ok_reply(res).await
            }
            "enqueue" => {
                let explicit = arg_str(args_map, "account");
                let speaker = parse_speaker_arg(args_map);
                let raw_q = arg_str(args_map, "query").unwrap_or_default();
                let (acc, q) = self
                    .resolve_and_activate(explicit.as_deref(), &raw_q, speaker.as_ref())
                    .await?;
                let mut id = arg_str(args_map, "id").unwrap_or_default();
                if id.is_empty() && !q.is_empty() && q.chars().all(|c| c.is_ascii_digit()) {
                    id = q.clone();
                }

                if id.is_empty()
                    && let Some(album_q) = extract_album_query(&q) {
                        let mut res = self.play_album_by_query(&album_q, true).await?;
                        self.attach_account_meta(&mut res, &acc).await;
                        return self.ok_reply(res).await;
                    }

                let tr = if !id.is_empty() {
                    self.inner.deezer.track_by_id(&acc.arl, &id).await?
                } else {
                    let tracks = self.inner.deezer.search(&q, Some("track"), 1).await?;
                    tracks
                        .into_iter()
                        .next()
                        .ok_or_else(|| format!("Не нашёл «{q}» в Deezer"))?
                };

                let is_active = self.inner.state.lock().await.is_active();
                if is_active {
                    self.inner.state.lock().await.queue.push(tr.clone());
                } else {
                    self.start_track(tr.clone(), 0.0).await?;
                }
                let mut res = serde_json::to_value(&tr).unwrap_or(Value::Null);
                self.attach_account_meta(&mut res, &acc).await;
                self.ok_reply(res).await
            }
            "pause" => {
                let should_pause = self.inner.state.lock().await.is_playing();
                if should_pause {
                    self.halt(true).await;
                }
                let rs = self.remote_state().await;
                self.ok_reply(rs).await
            }
            "resume" => {
                let paused_track = {
                    let st = self.inner.state.lock().await;
                    if st.phase == PlaybackPhase::Paused && !st.track.is_empty() {
                        Some((st.track.clone(), st.pos))
                    } else {
                        None
                    }
                };
                if let Some((tr, pos)) = paused_track {
                    let started = self.start_track(tr, pos).await?;
                    self.ok_reply(serde_json::to_value(&started).unwrap_or(Value::Null))
                        .await
                } else {
                    let rs = self.remote_state().await;
                    self.ok_reply(rs).await
                }
            }
            "resume_saved" => {
                let explicit = arg_str(args_map, "account");
                let speaker = parse_speaker_arg(args_map);
                let (acc, _) = self
                    .resolve_and_activate(explicit.as_deref(), "", speaker.as_ref())
                    .await?;
                let candidate = {
                    let st = self.inner.state.lock().await;
                    if !st.track.is_empty() {
                        Some((st.track.clone(), st.pos))
                    } else {
                        st.history.first().cloned().map(|t| (t, 0.0))
                    }
                };
                let tr = if let Some((t, pos)) = candidate {
                    self.start_track(t, pos).await?
                } else {
                    self.start_flow(&acc, None).await?
                };
                let mut res = serde_json::to_value(&tr).unwrap_or(Value::Null);
                self.attach_account_meta(&mut res, &acc).await;
                self.ok_reply(res).await
            }
            "stop" => {
                self.halt(false).await;
                let rs = self.remote_state().await;
                self.ok_reply(rs).await
            }
            "next" | "related" => {
                let next = self.advance_next(true).await?;
                let msg = match next {
                    Some(tr) => format!("Включил «{}».", tr.title),
                    None => "Остановлено.".to_string(),
                };
                self.ok_reply(Value::String(msg)).await
            }
            "prev" => {
                let prev = {
                    let mut st = self.inner.state.lock().await;
                    if let Some(p) = st.prev_stack.pop() {
                        Some(p)
                    } else if st.is_active() && !st.track.is_empty() {
                        Some(st.track.clone())
                    } else {
                        None
                    }
                };
                let Some(tr) = prev else {
                    return Err("Нет предыдущего трека".to_string());
                };
                let started = self.start_track(tr, 0.0).await?;
                self.ok_reply(serde_json::to_value(&started).unwrap_or(Value::Null))
                    .await
            }
            "seek" => {
                let delta = arg_f64(args_map, "delta").unwrap_or(0.0);
                let abs = arg_bool(args_map, "abs").unwrap_or(false);
                let ast = self.inner.audio.status();
                let (tr, target) = {
                    let mut st = self.inner.state.lock().await;
                    st.sync_from_audio(&ast);
                    if !st.is_active() || st.track.is_empty() {
                        return Err("Сейчас ничего не играет".to_string());
                    }
                    let dur = if st.dur > 0.0 {
                        st.dur
                    } else {
                        st.track.duration as f64
                    };
                    let mut target = if abs { delta } else { st.pos + delta };
                    if target < 0.0 {
                        target = 0.0;
                    }
                    if dur > 1.0 && target > dur - 1.0 {
                        target = dur - 1.0;
                    }
                    (st.track.clone(), target)
                };
                let started = self.start_track(tr, target).await?;
                self.ok_reply(serde_json::to_value(&started).unwrap_or(Value::Null))
                    .await
            }
            "like" => {
                let acc = self.current_account_required().await?;
                let (id, liked) = {
                    let st = self.inner.state.lock().await;
                    let id = arg_str(args_map, "id")
                        .filter(|s| !s.is_empty())
                        .unwrap_or_else(|| st.track.id.clone());
                    if id.is_empty() {
                        return Err("Нет активного трека".to_string());
                    }
                    let liked = arg_bool(args_map, "liked")
                        .unwrap_or_else(|| !st.liked_ids.contains(&id));
                    (id, liked)
                };
                self.inner.deezer.like_track(&acc.arl, &id, liked).await?;
                {
                    let mut st = self.inner.state.lock().await;
                    if liked {
                        st.liked_ids.insert(id.clone());
                    } else {
                        st.liked_ids.remove(&id);
                    }
                }
                self.ok_reply(json!({ "id": id, "liked": liked })).await
            }
            "dislike" => {
                let acc = self.current_account_required().await?;
                let (id, was_liked, should_skip) = {
                    let st = self.inner.state.lock().await;
                    let id = arg_str(args_map, "id")
                        .filter(|s| !s.is_empty())
                        .unwrap_or_else(|| st.track.id.clone());
                    if id.is_empty() {
                        return Err("Нет активного трека".to_string());
                    }
                    let was_liked = st.liked_ids.contains(&id);
                    let should_skip = st.is_playing() && st.track.id == id;
                    (id, was_liked, should_skip)
                };
                if was_liked {
                    let _ = self.inner.deezer.like_track(&acc.arl, &id, false).await;
                    self.inner.state.lock().await.liked_ids.remove(&id);
                }
                let next_tr = if should_skip {
                    self.advance_next(true).await.ok().flatten()
                } else {
                    None
                };
                self.ok_reply(json!({
                    "id": id,
                    "disliked": true,
                    "next": next_tr,
                }))
                .await
            }
            "radio" => {
                let on = arg_bool(args_map, "on");
                let new_val = {
                    let mut st = self.inner.state.lock().await;
                    st.radio = on.unwrap_or(!st.radio);
                    st.radio
                };
                self.ok_reply(Value::Bool(new_val)).await
            }
            "repeat" => {
                let mode = arg_str(args_map, "mode");
                let on = arg_bool(args_map, "on");
                let is_one = {
                    let mut st = self.inner.state.lock().await;
                    st.apply_repeat(mode.as_deref(), on)
                };
                self.ok_reply(Value::Bool(is_one)).await
            }
            "search" => {
                let q = arg_str(args_map, "query").unwrap_or_default();
                let stype = arg_str(args_map, "type");
                let items = self.inner.deezer.search(&q, stype.as_deref(), 20).await?;
                self.ok_reply(json!({ "items": items })).await
            }
            "library" => {
                let explicit = arg_str(args_map, "account");
                let speaker = parse_speaker_arg(args_map);
                let (acc, _) = self
                    .resolve_and_activate(explicit.as_deref(), "", speaker.as_ref())
                    .await?;

                let mut pls = self
                    .inner
                    .deezer
                    .user_playlists(&acc.arl)
                    .await
                    .unwrap_or_default();

                let mut liked_count = 0usize;
                if let Ok((liked_tracks, total)) = self.inner.deezer.liked_tracks(&acc.arl, 500).await {
                    liked_count = total;
                    let mut st = self.inner.state.lock().await;
                    st.liked_ids = liked_tracks.iter().map(|t| t.id.clone()).collect();
                }

                let albums = self
                    .inner
                    .deezer
                    .liked_albums(&acc.arl)
                    .await
                    .unwrap_or_default();
                let artists = self
                    .inner
                    .deezer
                    .liked_artists(&acc.arl)
                    .await
                    .unwrap_or_default();

                if liked_count > 0 {
                    pls.insert(
                        0,
                        PlaylistItem {
                            id: "liked".to_string(),
                            title: "Мне нравится".to_string(),
                            count: liked_count.to_string(),
                            liked: true,
                            track_count: Some(liked_count as u64),
                            ..Default::default()
                        },
                    );
                }
                pls.push(PlaylistItem {
                    id: "chart".to_string(),
                    title: "Чарт".to_string(),
                    count: "50".to_string(),
                    generated: true,
                    ..Default::default()
                });

                let sections = json!([
                    { "id": "flow", "label": "Flow", "icon": "wave", "kind": "wave", "query": "flow" }
                ]);

                self.ok_reply(json!({
                    "playlists": pls,
                    "items": pls,
                    "albums": albums,
                    "artists": artists,
                    "sections": sections,
                    "liked_count": liked_count,
                }))
                .await
            }
            "playlist_items" | "playlist_tracks" => {
                let explicit = arg_str(args_map, "account");
                let speaker = parse_speaker_arg(args_map);
                let (acc, _) = self
                    .resolve_and_activate(explicit.as_deref(), "", speaker.as_ref())
                    .await?;
                let cid = arg_str(args_map, "id").unwrap_or_default();
                if cid.is_empty() {
                    return Err("Неверный id плейлиста".to_string());
                }

                let (tracks, title, total) = match cid.as_str() {
                    "liked" => {
                        let (tracks, total) = self.inner.deezer.liked_tracks(&acc.arl, 500).await?;
                        {
                            let mut st = self.inner.state.lock().await;
                            st.liked_ids = tracks.iter().map(|t| t.id.clone()).collect();
                        }
                        (tracks, "Мне нравится".to_string(), total)
                    }
                    "chart" => {
                        let tracks = self.inner.deezer.chart_tracks().await?;
                        let len = tracks.len();
                        (tracks, "Чарт Deezer".to_string(), len)
                    }
                    "flow" => {
                        let mood = self.inner.settings.read().await.flow_mood;
                        let tracks = self.inner.deezer.flow(&acc.arl, mood).await?;
                        let len = tracks.len();
                        (tracks, "Deezer Flow".to_string(), len)
                    }
                    _ if cid.starts_with("album:") => {
                        let aid = cid.trim_start_matches("album:");
                        let (tracks, title) = self.inner.deezer.album_tracks(aid).await?;
                        let len = tracks.len();
                        (tracks, title, len)
                    }
                    _ if cid.starts_with("artist:") => {
                        let aid = cid.trim_start_matches("artist:");
                        let (tracks, title) = self.inner.deezer.artist_top(aid).await?;
                        let len = tracks.len();
                        (tracks, title, len)
                    }
                    _ => {
                        let (tracks, title) =
                            self.inner.deezer.playlist_tracks(&acc.arl, &cid).await?;
                        let len = tracks.len();
                        (tracks, title, len)
                    }
                };

                self.ok_reply(json!({
                    "items": tracks,
                    "tracks": tracks,
                    "title": title,
                    "total": total,
                }))
                .await
            }
            "queue_move" => {
                let index = arg_usize(args_map, "index")
                    .ok_or_else(|| "Неверная позиция".to_string())?;
                let to = arg_usize(args_map, "to")
                    .ok_or_else(|| "Неверная позиция".to_string())?;
                let expected = arg_str(args_map, "expected");
                let target = arg_str(args_map, "target");
                {
                    let mut st = self.inner.state.lock().await;
                    st.queue_move(index, to, expected.as_deref(), target.as_deref())?;
                }
                let snap = self.build_snapshot().await;
                self.ok_reply(snap).await
            }
            "queue_remove" | "unqueue" => {
                let index = arg_usize(args_map, "index")
                    .ok_or_else(|| "Неверная позиция".to_string())?;
                let expected = arg_str(args_map, "expected");
                {
                    let mut st = self.inner.state.lock().await;
                    st.queue_remove(index, expected.as_deref())?;
                }
                let snap = self.build_snapshot().await;
                self.ok_reply(snap).await
            }
            "queue_play" => {
                let index = arg_usize(args_map, "index")
                    .ok_or_else(|| "Неверная позиция".to_string())?;
                let expected = arg_str(args_map, "expected");
                let tr = {
                    let mut st = self.inner.state.lock().await;
                    let tr = st.queue_remove(index, expected.as_deref())?;
                    if (st.playlist || st.repeat_mode == RepeatMode::All) && !st.track.is_empty() {
                        let prev = st.track.clone();
                        st.played.push(prev);
                    }
                    tr
                };
                let started = self.start_track(tr, 0.0).await?;
                self.ok_reply(serde_json::to_value(&started).unwrap_or(Value::Null))
                    .await
            }
            "queue_clear" => {
                {
                    let mut st = self.inner.state.lock().await;
                    st.queue.clear();
                    st.related.clear();
                }
                let snap = self.build_snapshot().await;
                self.ok_reply(snap).await
            }
            _ => Err(format!("Операция не поддерживается: {op}")),
        }
    }

    // -------------------------------------------------------------------------
    // Публичные помощники для commands / tools / panel.action
    // -------------------------------------------------------------------------

    /// Обрабатывает быструю голосовую команду, возвращая текст ответа или `None`,
    /// если фраза не относится к Deezer.
    pub async fn handle_fast_command(&self, text: &str, speaker: Option<&Speaker>) -> Option<String> {
        let action = {
            let store = self.inner.accounts.lock().await;
            parse_fast_command(text, &store)?
        };

        let is_empty = self.inner.accounts.lock().await.is_empty();
        if is_empty {
            return Some("Укажите ARL-токен Deezer в разделе «Подключения».".to_string());
        }

        match action {
            FastAction::SwitchAccount { account } => match self.switch_account(&account).await {
                Ok(msg) => Some(msg),
                Err(err) => Some(err),
            },
            FastAction::Flow { account, mood } => {
                let (acc, suf) = match self.resolve_for_command(account.as_deref(), speaker).await {
                    Ok(v) => v,
                    Err(err) => return Some(err),
                };
                {
                    let mut st = self.inner.state.lock().await;
                    st.phase = PlaybackPhase::Buffering;
                    st.error.clear();
                }
                let player = self.clone();
                tokio::spawn(async move {
                    if let Err(err) = player.start_flow(&acc, mood).await {
                        eprintln!("deezer-плагин (быстрая команда Flow): {err}");
                        player.halt(false).await;
                        player.inner.state.lock().await.error = err;
                    }
                });
                Some(format!("Включаю Deezer Flow{suf}."))
            }
            FastAction::Liked { account, shuffle } => {
                let (acc, suf) = match self.resolve_for_command(account.as_deref(), speaker).await {
                    Ok(v) => v,
                    Err(err) => return Some(err),
                };
                {
                    let mut st = self.inner.state.lock().await;
                    st.phase = PlaybackPhase::Buffering;
                    st.error.clear();
                }
                let player = self.clone();
                tokio::spawn(async move {
                    if let Err(err) = player.play_liked(&acc, shuffle, false, None).await {
                        eprintln!("deezer-плагин (быстрая команда Liked): {err}");
                        player.halt(false).await;
                        player.inner.state.lock().await.error = err;
                    }
                });
                Some(format!("Включаю любимые треки в Deezer{suf}."))
            }
            FastAction::Playlist {
                query,
                account,
                shuffle,
            } => {
                let (acc, suf) = match self.resolve_for_command(account.as_deref(), speaker).await {
                    Ok(v) => v,
                    Err(err) => return Some(err),
                };
                {
                    let mut st = self.inner.state.lock().await;
                    st.phase = PlaybackPhase::Buffering;
                    st.error.clear();
                }
                let q_clone = query.clone();
                let player = self.clone();
                tokio::spawn(async move {
                    if let Err(err) = player
                        .play_playlist_by_query(&acc, &q_clone, shuffle, false)
                        .await
                    {
                        eprintln!("deezer-плагин (быстрая команда Playlist): {err}");
                        player.halt(false).await;
                        player.inner.state.lock().await.error = err;
                    }
                });
                Some(format!("Включаю плейлист «{query}» в Deezer{suf}."))
            }
        }
    }

    pub async fn start_flow_for_account(
        &self,
        account_query: Option<&str>,
        mood: Option<FlowMood>,
        speaker: Option<&Speaker>,
    ) -> Result<String, String> {
        let (acc, _) = self
            .resolve_and_activate(account_query, "", speaker)
            .await?;
        let suf = self.account_suffix(&acc).await;
        let tr = self.start_flow(&acc, mood).await?;
        let artist = if tr.author.is_empty() {
            String::new()
        } else {
            format!("{} — ", tr.author)
        };
        Ok(format!("Включил Deezer Flow{suf}: {artist}{}", tr.title))
    }

    pub async fn switch_account(&self, query: &str) -> Result<String, String> {
        let (acc, changed) = {
            let mut store = self.inner.accounts.lock().await;
            let prev = store.playback_account_id().to_string();
            let acc = store.select_default(query)?;
            (acc.clone(), prev != acc.id)
        };
        if changed {
            self.inner.state.lock().await.liked_ids.clear();
        }
        Ok(format!(
            "Переключил Deezer на аккаунт {}.",
            AccountStore::display_label(&acc)
        ))
    }

    pub async fn list_accounts_summary(&self) -> String {
        let store = self.inner.accounts.lock().await;
        if store.is_empty() {
            return "Аккаунты Deezer не настроены. Укажите ARL-токен в разделе «Подключения»."
                .to_string();
        }
        let def_id = store.default_account_id();
        let parts: Vec<String> = store
            .accounts()
            .iter()
            .map(|a| {
                let label = AccountStore::display_label(a);
                if a.id == def_id {
                    format!("{label} (активный)")
                } else {
                    label
                }
            })
            .collect();
        format!("Подключённые аккаунты Deezer: {}.", parts.join(", "))
    }

    pub async fn check_account(&self, account_id: Option<&str>) -> Result<String, String> {
        let (_, msg) = self.check_account_inner(account_id).await?;
        Ok(msg)
    }

    // -------------------------------------------------------------------------
    // Внутренние методы воспроизведения
    // -------------------------------------------------------------------------

    async fn check_account_inner(&self, account_id: Option<&str>) -> Result<(Account, String), String> {
        let target = {
            let store = self.inner.accounts.lock().await;
            if let Some(id) = account_id.filter(|s| !s.trim().is_empty()) {
                store
                    .find_by_id(id)
                    .or_else(|| store.find_by_query(id).ok())
                    .cloned()
                    .ok_or_else(|| "Аккаунт не найден".to_string())?
            } else {
                store
                    .default_account()
                    .cloned()
                    .ok_or_else(|| "Укажите ARL-токен Deezer в разделе «Подключения».".to_string())?
            }
        };

        let sess = self.inner.deezer.get_user_data(&target.arl, true).await?;
        let updated = {
            let mut store = self.inner.accounts.lock().await;
            store.update_verified_info(
                &target.id,
                sess.user_id,
                &sess.display_name,
                &sess.email,
                &sess.country,
                sess.can_stream_hq,
                sess.can_stream_lossless,
            );
            store.find_by_id(&target.id).cloned().unwrap_or(target)
        };

        let who = if !sess.display_name.is_empty() && !sess.email.is_empty() {
            format!("{} ({})", sess.display_name, sess.email)
        } else if !sess.display_name.is_empty() {
            sess.display_name.clone()
        } else if !sess.email.is_empty() {
            sess.email.clone()
        } else {
            format!("UID {}", sess.user_id)
        };

        let quality_note = if sess.can_stream_lossless {
            "доступно HiFi (FLAC)"
        } else if sess.can_stream_hq {
            "доступно высокое качество (MP3 320)"
        } else {
            "базовый доступ (полные треки могут быть ограничены без подписки)"
        };

        let route_note = match crate::net::current_route() {
            crate::net::Route::Vpn { .. } => " (через VPN)",
            _ => "",
        };

        let msg = format!("Deezer подключён{route_note}: {who}, {quality_note}.");
        Ok((updated, msg))
    }

    async fn current_account_required(&self) -> Result<Account, String> {
        let store = self.inner.accounts.lock().await;
        store
            .playback_account()
            .cloned()
            .ok_or_else(|| "Укажите ARL-токен Deezer в разделе «Подключения».".to_string())
    }

    async fn resolve_and_activate(
        &self,
        explicit: Option<&str>,
        query: &str,
        speaker: Option<&Speaker>,
    ) -> Result<(Account, String), String> {
        let (acc, cleaned, changed) = {
            let mut store = self.inner.accounts.lock().await;
            let (acc, cleaned) = store.resolve_playback_account(explicit, query, speaker)?;
            let changed = store.set_playback_account(&acc.id);
            (acc, cleaned, changed)
        };
        if changed {
            self.inner.state.lock().await.liked_ids.clear();
        }
        Ok((acc, cleaned))
    }

    async fn resolve_for_command(
        &self,
        explicit: Option<&str>,
        speaker: Option<&Speaker>,
    ) -> Result<(Account, String), String> {
        let (acc, _) = self.resolve_and_activate(explicit, "", speaker).await?;
        let suf = self.account_suffix(&acc).await;
        Ok((acc, suf))
    }

    async fn account_suffix(&self, acc: &Account) -> String {
        let store = self.inner.accounts.lock().await;
        if store.len() > 1 {
            format!(" ({})", AccountStore::display_label(acc))
        } else {
            String::new()
        }
    }

    async fn attach_account_meta(&self, res: &mut Value, acc: &Account) {
        let multi = self.inner.accounts.lock().await.len() > 1;
        if let Some(obj) = res.as_object_mut() {
            obj.insert("account_id".to_string(), Value::String(acc.id.clone()));
            if multi {
                let label = AccountStore::display_label(acc);
                obj.insert("account".to_string(), Value::String(label.clone()));
                obj.insert("account_name".to_string(), Value::String(label));
            }
        }
    }

    async fn halt(&self, pause: bool) {
        self.inner.audio.stop().await;
        let mut st = self.inner.state.lock().await;
        st.audio_gen = st.audio_gen.wrapping_add(1);
        if pause && st.is_active() && !st.track.is_empty() {
            st.phase = PlaybackPhase::Paused;
        } else {
            st.phase = PlaybackPhase::Idle;
            st.track = Track::empty();
            st.pos = 0.0;
            st.dur = 0.0;
            st.flow_mode = false;
            st.error.clear();
        }
    }

    async fn start_track(&self, track: Track, start_sec: f64) -> Result<Track, String> {
        let start_sec = start_sec.max(0.0);
        let acc = self.current_account_required().await?;
        let quality: Quality = self.inner.settings.read().await.quality;

        let (should_fetch_similar, history_snapshot) = {
            let mut st = self.inner.state.lock().await;
            if st.is_active() && !st.track.is_empty() && st.track.id != track.id {
                let prev = st.track.clone();
                st.push_prev(prev);
            }
            st.track = track.clone();
            st.pos = start_sec;
            st.dur = track.duration as f64;
            st.phase = PlaybackPhase::Loading;
            st.error.clear();
            st.record_history(track.clone());

            let fetch_sim = st.radio
                && !st.playlist
                && st.repeat_mode != RepeatMode::All
                && !st.flow_mode
                && start_sec < 0.5
                && st.related.is_empty();
            (fetch_sim, st.history.clone())
        };

        save_history(&self.inner.history_path, &history_snapshot);

        let stream = match self
            .inner
            .deezer
            .resolve_stream(&acc.arl, &track, quality)
            .await
        {
            Ok(s) => s,
            Err(err) => {
                let mut st = self.inner.state.lock().await;
                st.error = err.clone();
                st.phase = PlaybackPhase::Idle;
                return Err(err);
            }
        };

        let generation = match self
            .inner
            .audio
            .play(stream, start_sec, track.duration)
            .await
        {
            Ok(g) => g,
            Err(err) => {
                let mut st = self.inner.state.lock().await;
                st.error = err.clone();
                st.phase = PlaybackPhase::Idle;
                return Err(err);
            }
        };

        {
            let mut st = self.inner.state.lock().await;
            st.audio_gen = generation;
            st.phase = PlaybackPhase::Buffering;
            st.error.clear();
        }

        if should_fetch_similar {
            let player = self.clone();
            let arl = acc.arl.clone();
            let tid = track.id.clone();
            let aid = track.artist_id.clone();
            tokio::spawn(async move {
                if let Ok(sim) = player.inner.deezer.similar_tracks(&arl, &tid, &aid).await {
                    let mut st = player.inner.state.lock().await;
                    if st.track.id == tid && st.related.is_empty() && st.radio && !st.flow_mode {
                        let mut seen: HashSet<String> = HashSet::new();
                        seen.insert(tid);
                        for q in &st.queue {
                            seen.insert(q.id.clone());
                        }
                        for t in sim {
                            if seen.insert(t.id.clone()) {
                                st.related.push(t);
                                if st.related.len() >= MAX_NEXT_SNAPSHOT {
                                    break;
                                }
                            }
                        }
                    }
                }
            });
        }

        Ok(track)
    }

    async fn begin_batch(
        &self,
        mut tracks: Vec<Track>,
        flow_mode: bool,
        replace_queue: bool,
        played_prefix: Vec<Track>,
    ) -> Result<Track, String> {
        if tracks.is_empty() {
            return Err("Список треков пуст".to_string());
        }
        let first = tracks.remove(0);
        {
            let mut st = self.inner.state.lock().await;
            st.played = played_prefix;
            st.playlist = replace_queue;
            if !replace_queue && st.repeat_mode == RepeatMode::All {
                st.repeat_mode = RepeatMode::Off;
            }
            st.queue.clear();
            st.related.clear();
            if replace_queue {
                st.queue = tracks;
            } else {
                st.related = tracks;
            }
            st.flow_mode = flow_mode;
            st.consecutive_errors = 0;
        }
        self.start_track(first, 0.0).await
    }

    async fn start_flow(&self, acc: &Account, mood: Option<FlowMood>) -> Result<Track, String> {
        let effective_mood = match mood {
            Some(m) => m,
            None => self.inner.settings.read().await.flow_mood,
        };
        let tracks = self.inner.deezer.flow(&acc.arl, effective_mood).await?;
        if tracks.is_empty() {
            return Err("Deezer Flow не вернул треки".to_string());
        }
        {
            let mut st = self.inner.state.lock().await;
            st.flow_mood = effective_mood;
        }
        self.begin_batch(tracks, true, false, Vec::new()).await
    }

    async fn advance_next(&self, is_skip: bool) -> Result<Option<Track>, String> {
        enum NextAction {
            Play(Box<Track>),
            RefillFlow(FlowMood, String),
            RefillSimilar(String, String),
            Stop,
        }

        let (action, spawn_flow_refill) = {
            let mut st = self.inner.state.lock().await;
            if !is_skip && st.repeat_mode == RepeatMode::One && !st.track.is_empty() {
                (NextAction::Play(Box::new(st.track.clone())), None)
            } else {
                if st.playlist || st.repeat_mode == RepeatMode::All {
                    if !st.track.is_empty() {
                        let cur = st.track.clone();
                        st.played.push(cur);
                    }
                    if st.queue.is_empty()
                        && st.repeat_mode == RepeatMode::All
                        && st.related.is_empty()
                    {
                        st.queue = std::mem::take(&mut st.played);
                    }
                }

                if !st.queue.is_empty() {
                    let nxt = st.queue.remove(0);
                    (NextAction::Play(Box::new(nxt)), None)
                } else if st.playlist {
                    (NextAction::Stop, None)
                } else if (st.radio || st.flow_mode) && !st.related.is_empty() {
                    let nxt = st.related.remove(0);
                    let refill = if st.flow_mode && st.related.len() < 5 {
                        Some(st.flow_mood)
                    } else {
                        None
                    };
                    (NextAction::Play(Box::new(nxt)), refill)
                } else if st.flow_mode {
                    (
                        NextAction::RefillFlow(st.flow_mood, st.track.id.clone()),
                        None,
                    )
                } else if st.radio && !st.track.is_empty() {
                    (
                        NextAction::RefillSimilar(st.track.id.clone(), st.track.artist_id.clone()),
                        None,
                    )
                } else {
                    (NextAction::Stop, None)
                }
            }
        };

        if let Some(mood) = spawn_flow_refill {
            let player = self.clone();
            tokio::spawn(async move {
                player.refill_flow_background(mood).await;
            });
        }

        match action {
            NextAction::Play(tr) => Ok(Some(self.start_track(*tr, 0.0).await?)),
            NextAction::RefillFlow(mood, prev_id) => {
                let acc = self.current_account_required().await?;
                let list = self.inner.deezer.flow(&acc.arl, mood).await?;
                let mut filtered: Vec<Track> =
                    list.into_iter().filter(|t| t.id != prev_id).collect();
                if filtered.is_empty() {
                    self.halt(false).await;
                    return Ok(None);
                }
                let head = filtered.remove(0);
                {
                    let mut st = self.inner.state.lock().await;
                    st.related.extend(filtered);
                }
                Ok(Some(self.start_track(head, 0.0).await?))
            }
            NextAction::RefillSimilar(prev_id, artist_id) => {
                let acc = self.current_account_required().await?;
                let list = self
                    .inner
                    .deezer
                    .similar_tracks(&acc.arl, &prev_id, &artist_id)
                    .await?;
                let mut filtered: Vec<Track> =
                    list.into_iter().filter(|t| t.id != prev_id).collect();
                if filtered.is_empty() {
                    self.halt(false).await;
                    return Ok(None);
                }
                let head = filtered.remove(0);
                {
                    let mut st = self.inner.state.lock().await;
                    st.related.extend(filtered);
                }
                Ok(Some(self.start_track(head, 0.0).await?))
            }
            NextAction::Stop => {
                self.halt(false).await;
                Ok(None)
            }
        }
    }

    async fn refill_flow_background(&self, mood: FlowMood) {
        let Ok(acc) = self.current_account_required().await else {
            return;
        };
        if let Ok(list) = self.inner.deezer.flow(&acc.arl, mood).await {
            let mut st = self.inner.state.lock().await;
            if !st.flow_mode {
                return;
            }
            let mut seen: HashSet<String> = HashSet::new();
            if !st.track.is_empty() {
                seen.insert(st.track.id.clone());
            }
            for t in &st.queue {
                seen.insert(t.id.clone());
            }
            for t in &st.related {
                seen.insert(t.id.clone());
            }
            for t in list {
                if seen.insert(t.id.clone()) {
                    st.related.push(t);
                    if st.related.len() >= MAX_NEXT_SNAPSHOT {
                        break;
                    }
                }
            }
        }
    }

    async fn play_liked(
        &self,
        acc: &Account,
        shuffle: bool,
        queue_only: bool,
        index: Option<usize>,
    ) -> Result<Value, String> {
        let (tracks, _) = self.inner.deezer.liked_tracks(&acc.arl, 500).await?;
        {
            let mut st = self.inner.state.lock().await;
            st.liked_ids = tracks.iter().map(|t| t.id.clone()).collect();
        }
        self.play_track_batch(
            tracks,
            "Мне нравится",
            "В разделе «Мне нравится» нет треков",
            shuffle,
            queue_only,
            index,
        )
        .await
    }

    async fn play_album_by_query(&self, query: &str, queue_only: bool) -> Result<Value, String> {
        let albums = self.inner.deezer.search_albums(query, 3).await?;
        let first = albums
            .into_iter()
            .next()
            .ok_or_else(|| format!("Альбом «{query}» не найден в Deezer"))?;
        let (tracks, title) = self.inner.deezer.album_tracks(&first.id).await?;
        let label = if title.is_empty() { first.title } else { title };
        self.play_track_batch(
            tracks,
            &label,
            &format!("В альбоме «{label}» нет доступных треков"),
            false,
            queue_only,
            None,
        )
        .await
    }

    async fn play_playlist_by_query(
        &self,
        acc: &Account,
        query: &str,
        shuffle: bool,
        queue_only: bool,
    ) -> Result<Value, String> {
        let q_norm = norm_text(query);
        if q_norm.is_empty() {
            return Err("Укажите название плейлиста".to_string());
        }

        // Сначала ищем среди плейлистов пользователя.
        if let Ok(user_pls) = self.inner.deezer.user_playlists(&acc.arl).await
            && let Some(found) = user_pls
                .iter()
                .find(|p| norm_text(&p.title) == q_norm)
                .or_else(|| user_pls.iter().find(|p| norm_text(&p.title).contains(&q_norm)))
            {
                let (tracks, title) = self
                    .inner
                    .deezer
                    .playlist_tracks(&acc.arl, &found.id)
                    .await?;
                let label = if title.is_empty() {
                    found.title.clone()
                } else {
                    title
                };
                return self
                    .play_track_batch(
                        tracks,
                        &label,
                        &format!("В плейлисте «{label}» нет доступных треков"),
                        shuffle,
                        queue_only,
                        None,
                    )
                    .await;
            }

        // Иначе ищем в публичном каталоге Deezer.
        let public_pls = self.inner.deezer.search_playlists(query, 5).await?;
        let first = public_pls
            .into_iter()
            .next()
            .ok_or_else(|| format!("Плейлист «{query}» не найден в Deezer"))?;
        let (tracks, title) = self
            .inner
            .deezer
            .playlist_tracks(&acc.arl, &first.id)
            .await?;
        let label = if title.is_empty() { first.title } else { title };
        self.play_track_batch(
            tracks,
            &label,
            &format!("В плейлисте «{label}» нет доступных треков"),
            shuffle,
            queue_only,
            None,
        )
        .await
    }

    async fn play_track_batch(
        &self,
        mut tracks: Vec<Track>,
        title: &str,
        empty_err: &str,
        shuffle: bool,
        queue_only: bool,
        index: Option<usize>,
    ) -> Result<Value, String> {
        if tracks.is_empty() {
            return Err(empty_err.to_string());
        }

        let mut prefix = Vec::new();
        if let Some(idx) = index
            && idx > 0 && idx < tracks.len() {
                let tail = tracks.split_off(idx);
                prefix = tracks;
                tracks = tail;
            }

        if shuffle && tracks.len() > 1 {
            let mut rng = rand::thread_rng();
            tracks.shuffle(&mut rng);
        }

        let count = tracks.len();
        if queue_only && self.inner.state.lock().await.is_active() {
            let first = tracks[0].clone();
            self.inner.state.lock().await.queue.extend(tracks);
            return Ok(json!({
                "ID": first.id,
                "Title": first.title,
                "Author": first.author,
                "Album": first.album,
                "Art": first.art,
                "Url": first.url,
                "Duration": first.duration,
                "playlist": title,
                "count": count,
                "queued": true,
            }));
        }

        let first = self.begin_batch(tracks, false, true, prefix).await?;
        Ok(json!({
            "ID": first.id,
            "Title": first.title,
            "Author": first.author,
            "Album": first.album,
            "Art": first.art,
            "Url": first.url,
            "Duration": first.duration,
            "track": first,
            "playlist": title,
            "count": count,
        }))
    }
}

// -----------------------------------------------------------------------------
// Вспомогательные функции сериализации, истории и разбора запросов
// -----------------------------------------------------------------------------

fn build_remote_state_json(st: &PlaybackState) -> Value {
    let active = st.is_active();
    let playing = st.is_playing();
    let paused = st.phase == PlaybackPhase::Paused;
    let dur = if st.dur > 0.0 {
        st.dur
    } else {
        st.track.duration as f64
    };
    json!({
        "playing": playing,
        "active": active,
        "paused": paused,
        "mixed": true,
        "repeat": st.repeat_mode == RepeatMode::One,
        "cur": st.track,
        "cover": st.track.art,
        "pos": st.pos,
        "dur": dur,
        "status": st.error,
    })
}

fn build_snapshot_json(st: &PlaybackState, acc_label: &str, acc_id: &str) -> Value {
    let active = st.is_active();
    let playing = st.is_playing();
    let paused = st.phase == PlaybackPhase::Paused;
    let dur = if st.dur > 0.0 {
        st.dur
    } else {
        st.track.duration as f64
    };

    let mut next: Vec<Track> = Vec::with_capacity(MAX_NEXT_SNAPSHOT);
    for t in &st.queue {
        if next.len() >= MAX_NEXT_SNAPSHOT {
            break;
        }
        next.push(t.clone());
    }
    if st.radio || st.flow_mode {
        for t in &st.related {
            if next.len() >= MAX_NEXT_SNAPSHOT {
                break;
            }
            next.push(t.clone());
        }
    }

    let can_next = !next.is_empty()
        || (st.repeat_mode == RepeatMode::All && !st.played.is_empty())
        || (active && (st.flow_mode || st.radio));

    let liked_ids: Vec<&String> = st.liked_ids.iter().collect();

    json!({
        "playing": playing,
        "active": active,
        "paused": paused,
        "mixed": true,
        "track": st.track,
        "cur": st.track,
        "pos": st.pos,
        "dur": dur,
        "next": next,
        "history": st.history,
        "radio": st.radio,
        "repeat": st.repeat_mode == RepeatMode::One,
        "repeat_mode": st.repeat_mode.as_str(),
        "can_reorder": true,
        "can_like": true,
        "can_next": can_next,
        "liked_ids": liked_ids,
        "wave": st.flow_mode,
        "album": st.track.album,
        "cover": st.track.art,
        "link": st.track.url,
        "account": acc_label,
        "account_id": acc_id,
        "status": st.error,
    })
}

fn load_history(path: &Path) -> Vec<Track> {
    let Ok(raw) = fs::read_to_string(path) else {
        return Vec::new();
    };
    let Ok(mut items) = serde_json::from_str::<Vec<Track>>(&raw) else {
        return Vec::new();
    };
    items.retain(|t| !t.is_empty());
    if items.len() > MAX_HISTORY {
        items.truncate(MAX_HISTORY);
    }
    items
}

fn save_history(path: &Path, history: &[Track]) {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty() {
            let _ = fs::create_dir_all(parent);
        }
    if let Ok(data) = serde_json::to_string_pretty(history) {
        let _ = fs::write(path, data);
    }
}

fn arg_str(args: Option<&Map<String, Value>>, key: &str) -> Option<String> {
    args?.get(key).and_then(|v| match v {
        Value::String(s) => Some(s.trim().to_string()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    })
}

fn arg_bool(args: Option<&Map<String, Value>>, key: &str) -> Option<bool> {
    args?.get(key)?.as_bool()
}

fn arg_f64(args: Option<&Map<String, Value>>, key: &str) -> Option<f64> {
    args?.get(key).and_then(|v| match v {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => s.trim().parse::<f64>().ok(),
        _ => None,
    })
}

fn arg_usize(args: Option<&Map<String, Value>>, key: &str) -> Option<usize> {
    args?.get(key).and_then(|v| match v {
        Value::Number(n) => n.as_u64().map(|u| u as usize),
        Value::String(s) => s.trim().parse::<usize>().ok(),
        _ => None,
    })
}

fn parse_speaker_arg(args: Option<&Map<String, Value>>) -> Option<Speaker> {
    let val = args?.get("speaker")?;
    serde_json::from_value::<Speaker>(val.clone()).ok()
}

fn is_flow_query(q: &str) -> bool {
    let n = norm_text(q);
    if n.is_empty() {
        return true;
    }
    if n.contains("флоу") || n.contains("flow") || n.contains("моя волна") || n.contains("мою волну")
    {
        return true;
    }
    const FLOW_PHRASES: &[&str] = &[
        "поток",
        "дизер",
        "deezer",
        "музыка",
        "музыку",
        "что нибудь",
        "посоветуй",
        "рекомендации",
    ];
    for p in FLOW_PHRASES {
        if n == *p
            || n == format!("включи {p}")
            || n == format!("поставь {p}")
            || n == format!("запусти {p}")
        {
            return true;
        }
    }
    false
}

fn is_liked_query(q: &str) -> bool {
    let n = norm_text(q);
    let stripped = n
        .replace("вперемешку", "")
        .replace("перемешай", "")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    matches!(
        stripped.as_str(),
        "мне нравится"
            | "мое любимое"
            | "любимое"
            | "мои любимые"
            | "любимые"
            | "любимые треки"
            | "любимые песни"
            | "любимую музыку"
            | "мои любимые треки"
            | "мои любимые песни"
            | "мою любимую музыку"
            | "мои лайки"
            | "лайки"
            | "лайкнутые"
            | "лайкнутые треки"
            | "лайкнутые песни"
            | "понравившиеся"
            | "понравившиеся треки"
            | "понравившиеся песни"
            | "избранное"
            | "мое избранное"
            | "избранные треки"
    )
}

fn extract_album_query(q: &str) -> Option<String> {
    let n = norm_text(q);
    for prefix in ["альбом ", "album "] {
        if let Some(rest) = n.strip_prefix(prefix) {
            let trimmed = rest.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
    }
    None
}

fn extract_playlist_query(q: &str) -> Option<String> {
    let n = norm_text(q);
    for prefix in ["мой плейлист ", "плейлист ", "playlist "] {
        if let Some(rest) = n.strip_prefix(prefix) {
            let cleaned = rest
                .replace("вперемешку", "")
                .replace("перемешай", "")
                .split_whitespace()
                .collect::<Vec<_>>()
                .join(" ");
            if !cleaned.is_empty() {
                return Some(cleaned);
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_track(id: &str, title: &str) -> Track {
        Track {
            id: id.to_string(),
            title: title.to_string(),
            author: "Artist".to_string(),
            duration: 180,
            ..Track::default()
        }
    }

    #[test]
    fn test_queue_move_within_queue_and_across_related() {
        let mut st = PlaybackState {
            queue: vec![mk_track("1", "A"), mk_track("2", "B"), mk_track("3", "C")],
            related: vec![mk_track("4", "D"), mk_track("5", "E")],
            radio: true,
            ..PlaybackState::default()
        };

        // Внутри `queue`: 2 -> 0
        st.queue_move(2, 0, Some("3"), Some("1")).unwrap();
        let q_ids: Vec<&str> = st.queue.iter().map(|t| t.id.as_str()).collect();
        assert_eq!(q_ids, vec!["3", "1", "2"]);

        // Из `related` (index 4 -> "5") в `queue` (to 1 -> "1")
        st.queue_move(4, 1, Some("5"), Some("1")).unwrap();
        let q_ids: Vec<&str> = st.queue.iter().map(|t| t.id.as_str()).collect();
        let r_ids: Vec<&str> = st.related.iter().map(|t| t.id.as_str()).collect();
        assert_eq!(q_ids, vec!["3", "5", "1", "2"]);
        assert_eq!(r_ids, vec!["4"]);

        // Несовпадение expected -> ошибка
        assert!(st.queue_move(0, 1, Some("999"), None).is_err());
    }

    #[test]
    fn test_queue_remove_queue_and_related() {
        let mut st = PlaybackState {
            queue: vec![mk_track("1", "A"), mk_track("2", "B")],
            related: vec![mk_track("3", "C"), mk_track("4", "D")],
            radio: true,
            ..PlaybackState::default()
        };

        let removed_q = st.queue_remove(0, Some("1")).unwrap();
        assert_eq!(removed_q.id, "1");
        assert_eq!(st.queue.len(), 1);

        // Теперь index 1 — это первый элемент `related` ("3")
        let removed_r = st.queue_remove(1, Some("3")).unwrap();
        assert_eq!(removed_r.id, "3");
        assert_eq!(st.related.len(), 1);
        assert_eq!(st.related[0].id, "4");

        // Ошибка при неверном expected или выходе за границы
        assert!(st.queue_remove(0, Some("wrong")).is_err());
        assert!(st.queue_remove(99, None).is_err());
    }

    #[test]
    fn test_repeat_mode_transitions() {
        let mut st = PlaybackState {
            playlist: false,
            played: vec![mk_track("1", "A")],
            ..PlaybackState::default()
        };

        assert_eq!(st.repeat_mode, RepeatMode::Off);
        // Переключение без аргументов: Off -> One
        assert!(st.apply_repeat(None, None));
        assert_eq!(st.repeat_mode, RepeatMode::One);
        assert!(st.played.is_empty());

        // Переключение без аргументов: One -> Off
        assert!(!st.apply_repeat(None, None));
        assert_eq!(st.repeat_mode, RepeatMode::Off);

        // Явный режим "all" сохраняет `played`
        st.played.push(mk_track("2", "B"));
        assert!(!st.apply_repeat(Some("all"), None));
        assert_eq!(st.repeat_mode, RepeatMode::All);
        assert_eq!(st.played.len(), 1);

        // Переход на "off" очищает `played`, если не плейлист
        assert!(!st.apply_repeat(Some("off"), None));
        assert_eq!(st.repeat_mode, RepeatMode::Off);
        assert!(st.played.is_empty());

        // Явный `on = true` -> One
        assert!(st.apply_repeat(None, Some(true)));
        assert_eq!(st.repeat_mode, RepeatMode::One);
    }

    #[test]
    fn test_history_deduplication_and_cap_40() {
        let mut st = PlaybackState::default();
        for i in 1..=50 {
            st.record_history(mk_track(&i.to_string(), &format!("Track {i}")));
        }
        assert_eq!(st.history.len(), 40);
        assert_eq!(st.history[0].id, "50");
        assert_eq!(st.history[39].id, "11");

        // Повторное воспроизведение трека "25" перемещает его наверх без дубликата.
        st.record_history(mk_track("25", "Track 25"));
        assert_eq!(st.history.len(), 40);
        assert_eq!(st.history[0].id, "25");
        assert_eq!(st.history.iter().filter(|t| t.id == "25").count(), 1);
    }
}
