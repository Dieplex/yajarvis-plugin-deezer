//! Общие типы данных плагина Deezer и формат протокола музыки YaJarvis.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// Нормализация текста как в `jarvis.norm`: нижний регистр, `ё -> е`, без пунктуации, один пробел.
pub fn norm_text(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut prev_space = true;
    for ch in s.chars() {
        for lc in ch.to_lowercase() {
            let mapped = if lc == 'ё' { 'е' } else { lc };
            if mapped.is_alphanumeric() {
                out.push(mapped);
                prev_space = false;
            } else if !prev_space {
                out.push(' ');
                prev_space = true;
            }
        }
    }
    if out.ends_with(' ') {
        out.pop();
    }
    out
}

/// Трек в формате YaJarvis + внутренние поля Deezer для стриминга.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Track {
    #[serde(rename = "ID")]
    pub id: String,
    #[serde(rename = "Title")]
    pub title: String,
    #[serde(rename = "Author")]
    pub author: String,
    #[serde(rename = "Album")]
    pub album: String,
    #[serde(rename = "Art")]
    pub art: String,
    #[serde(rename = "Url")]
    pub url: String,
    #[serde(rename = "Duration")]
    pub duration: u64,
    #[serde(rename = "Updated", skip_serializing_if = "Option::is_none")]
    pub updated: Option<u64>,

    /// Внутренние метаданные Deezer (не отдаются в JSON панели).
    #[serde(skip)]
    pub album_id: String,
    #[serde(skip)]
    pub artist_id: String,
    #[serde(skip)]
    pub track_token: String,
    #[serde(skip)]
    pub preview_url: String,
}

impl Track {
    pub fn empty() -> Self {
        Self::default()
    }

    pub fn is_empty(&self) -> bool {
        self.id.is_empty()
    }
}

/// Элемент списка плейлистов в `library`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlaylistItem {
    #[serde(rename = "ID")]
    pub id: String,
    #[serde(rename = "Title")]
    pub title: String,
    #[serde(rename = "Author", skip_serializing_if = "String::is_empty", default)]
    pub author: String,
    #[serde(rename = "Thumb", skip_serializing_if = "String::is_empty", default)]
    pub thumb: String,
    #[serde(rename = "Count", skip_serializing_if = "String::is_empty", default)]
    pub count: String,
    #[serde(rename = "Generated", skip_serializing_if = "is_false", default)]
    pub generated: bool,
    #[serde(rename = "Liked", skip_serializing_if = "is_false", default)]
    pub liked: bool,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub track_count: Option<u64>,
}

/// Элемент списка альбомов в `library`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AlbumItem {
    #[serde(rename = "ID")]
    pub id: String,
    #[serde(rename = "Title")]
    pub title: String,
    #[serde(rename = "Author", skip_serializing_if = "String::is_empty", default)]
    pub author: String,
    #[serde(rename = "Thumb", skip_serializing_if = "String::is_empty", default)]
    pub thumb: String,
    #[serde(rename = "Count", skip_serializing_if = "String::is_empty", default)]
    pub count: String,
}

/// Элемент списка исполнителей в `library`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtistItem {
    #[serde(rename = "ID")]
    pub id: String,
    #[serde(rename = "Title")]
    pub title: String,
    #[serde(rename = "Thumb", skip_serializing_if = "String::is_empty", default)]
    pub thumb: String,
}

fn is_false(b: &bool) -> bool {
    !*b
}

/// Качество аудиопотока Deezer.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum Quality {
    #[serde(rename = "MP3_128")]
    Mp3_128,
    #[default]
    #[serde(rename = "MP3_320")]
    Mp3_320,
    #[serde(rename = "FLAC")]
    Flac,
}

impl Quality {
    pub fn from_str_opt(s: &str) -> Self {
        match s.trim().to_ascii_uppercase().as_str() {
            "FLAC" | "LOSSLESS" | "HIFI" => Self::Flac,
            "MP3_128" | "NORMAL" | "128" => Self::Mp3_128,
            _ => Self::Mp3_320,
        }
    }

    /// Порядок форматов для `media.deezer.com/v1/get_url` с плавным откатом вниз.
    pub fn fallback_formats(self) -> Vec<&'static str> {
        match self {
            Self::Flac => vec!["FLAC", "MP3_320", "MP3_128"],
            Self::Mp3_320 => vec!["MP3_320", "MP3_128"],
            Self::Mp3_128 => vec!["MP3_128"],
        }
    }
}

/// Настроение Deezer Flow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum FlowMood {
    #[default]
    Default,
    Workout,
    Party,
    Chill,
    Melancholy,
    Motivation,
    Focus,
}

impl FlowMood {
    pub fn from_str_opt(s: &str) -> Self {
        match norm_text(s).as_str() {
            "workout" | "тренировка" | "спорт" | "бег" => Self::Workout,
            "party" | "вечеринка" | "тусовка" => Self::Party,
            "chill" | "спокойное" | "спокойная" | "расслабиться" | "чилл" => Self::Chill,
            "melancholy" | "грустное" | "грустная" | "меланхолия" => Self::Melancholy,
            "motivation" | "мотивация" | "бодрое" | "бодрая" => Self::Motivation,
            "focus" | "фокус" | "работа" | "учеба" => Self::Focus,
            _ => Self::Default,
        }
    }

    /// Значение `config_id` для Deezer `radio.getUserRadio` (если задано настроение).
    pub fn deezer_config_id(self) -> Option<&'static str> {
        match self {
            Self::Default => None,
            Self::Workout => Some("workout"),
            Self::Party => Some("party"),
            Self::Chill => Some("chill"),
            Self::Melancholy => Some("melancholy"),
            Self::Motivation => Some("motivation"),
            Self::Focus => Some("focus"),
        }
    }
}

/// Режим повтора в плеере YaJarvis.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RepeatMode {
    #[default]
    Off,
    All,
    One,
}

impl RepeatMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::All => "all",
            Self::One => "one",
        }
    }
}

/// Фаза воспроизведения.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PlaybackPhase {
    #[default]
    Idle,
    Loading,
    Buffering,
    Playing,
    Paused,
}

/// Информация о распознанном говорящем от ядра YaJarvis (`SpeakerMatch`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Speaker {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub profile_id: String,
    #[serde(default)]
    pub score: f64,
    #[serde(default)]
    pub confident: bool,
}

/// Сохранённый аккаунт Deezer (хранится в `accounts.json` в data-каталоге плагина).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Account {
    pub id: String,
    pub arl: String,
    #[serde(default)]
    pub label: String,
    #[serde(default)]
    pub aliases: Vec<String>,
    #[serde(default)]
    pub voiceprint_id: String,
    #[serde(default)]
    pub user_id: u64,
    #[serde(default)]
    pub email: String,
    #[serde(default)]
    pub display_name: String,
    #[serde(default)]
    pub has_hq: bool,
    #[serde(default)]
    pub has_lossless: bool,
    #[serde(default)]
    pub country: String,
    #[serde(default)]
    pub verified: bool,
}

/// Публичное представление аккаунта (никогда не содержит `arl`!).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountPublic {
    pub id: String,
    pub label: String,
    pub aliases: Vec<String>,
    pub voiceprint_id: String,
    pub user_id: u64,
    pub email: String,
    pub display_name: String,
    pub has_hq: bool,
    pub has_lossless: bool,
    pub country: String,
    pub verified: bool,
    pub active: bool,
    pub playing: bool,
}

/// Настройки плагина из `plugin.json`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PluginSettings {
    pub arl: String,
    pub quality: Quality,
    pub flow_mood: FlowMood,
}

impl PluginSettings {
    pub fn from_map(map: &Map<String, Value>) -> Self {
        let arl = map
            .get("arl")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();
        let quality = map
            .get("quality")
            .and_then(Value::as_str)
            .map(Quality::from_str_opt)
            .unwrap_or_default();
        let flow_mood = map
            .get("flow_mood")
            .and_then(Value::as_str)
            .map(FlowMood::from_str_opt)
            .unwrap_or_default();
        Self {
            arl,
            quality,
            flow_mood,
        }
    }
}

/// Данные сессии Deezer, полученные через `deezer.getUserData`.
#[derive(Clone, Debug, Default)]
pub struct DeezerSession {
    pub user_id: u64,
    pub display_name: String,
    pub email: String,
    pub country: String,
    pub api_token: String,
    pub license_token: String,
    pub can_stream_hq: bool,
    pub can_stream_lossless: bool,
}

/// Информация о потоке трека для аудиоплеера.
#[derive(Clone, Debug)]
pub struct StreamInfo {
    pub track_id: String,
    pub url: String,
    pub format: String,
    pub encrypted: bool,
}
