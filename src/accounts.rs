//! Мультиаккаунтное хранилище Deezer, сопоставление русских имён/падежей и голосовой идентификации.

use std::collections::HashSet;
use std::fmt::Write as _;
use std::fs;
use std::path::PathBuf;

use md5::{Digest, Md5};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::types::{Account, AccountPublic, Speaker, norm_text};

const RU_CASE_SUFFIXES: &[&str] = &[
    "ой", "ей", "ом", "ем", "ам", "ям", "ов", "ев", "а", "я", "е", "и", "у", "ю", "о", "ы", "ь",
    "й",
];

const RU_POSSESSIVE_SUFFIXES: &[&str] = &["иной", "ины", "ину", "ина", "ин"];

const SERVICE_TAIL_SUFFIXES: &[&str] = &[
    " через дизер",
    " в дизере",
    " на дизере",
    " в дизер",
    " в deezer",
    " вперемешку",
    " перемешай",
    " дизер",
    " deezer",
];

const PERSONAL_KEYWORDS: &[&str] = &[
    "флоу",
    "flow",
    "поток",
    "волн",
    "лайк",
    "любим",
    "нравит",
    "избран",
    "понравивш",
    "плейлист",
];

/// Извлекает чистый ARL-токен из произвольной строки:
/// поддерживает голый токен, `arl=...` и полный заголовок `Cookie: ...; arl=...; ...`.
pub fn extract_arl(raw: &str) -> String {
    let s = raw.trim();
    if s.is_empty() {
        return String::new();
    }

    // Ищем фрагмент `arl=` (без учёта регистра) в начале строки, после `;`, пробела или `Cookie:`.
    let lower = s.to_ascii_lowercase();
    let bytes = lower.as_bytes();
    let mut pos = 0;
    while let Some(rel) = lower[pos..].find("arl=") {
        let start = pos + rel;
        let boundary_ok = start == 0
            || matches!(
                bytes[start - 1],
                b' ' | b'\t' | b';' | b':' | b'\r' | b'\n'
            );
        if boundary_ok {
            let val_start = start + 4;
            let rest = &s[val_start..];
            let end = rest
                .find(|c: char| c == ';' || c == '\r' || c == '\n' || c.is_whitespace())
                .unwrap_or(rest.len());
            let token = rest[..end].trim().trim_matches(|c| c == '"' || c == '\'');
            if !token.is_empty() {
                return token.to_string();
            }
        }
        pos = start + 4;
    }

    // Если передали просто значение (возможно в кавычках или с хвостовой `;`).
    let first_part = s.split(';').next().unwrap_or(s);
    first_part
        .trim()
        .trim_matches(|c| c == '"' || c == '\'')
        .to_string()
}

/// Разбирает строку псевдонимов, разделённых `,`, `;` или переносом строки,
/// с дедупликацией по `norm_text`.
pub fn parse_aliases_str(raw: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    for part in raw.split([',', ';', '\n', '\r']) {
        push_alias(&mut out, &mut seen, part);
    }
    out
}

/// Разбирает псевдонимы из JSON-значения (массив строк или строка с разделителями).
pub fn parse_aliases(raw: &Value) -> Vec<String> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    match raw {
        Value::Array(items) => {
            for item in items {
                if let Some(s) = item.as_str() {
                    push_alias(&mut out, &mut seen, s);
                }
            }
        }
        Value::String(s) => return parse_aliases_str(s),
        _ => {}
    }
    out
}

fn normalize_aliases_vec(items: Vec<String>) -> Vec<String> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    for item in items {
        for part in item.split([',', ';', '\n', '\r']) {
            push_alias(&mut out, &mut seen, part);
        }
    }
    out
}

fn push_alias(out: &mut Vec<String>, seen: &mut HashSet<String>, raw: &str) {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return;
    }
    let key = norm_text(trimmed);
    if !key.is_empty() && seen.insert(key) {
        out.push(trimmed.to_string());
    }
}

fn strip_suffix_list(word: &str, suffixes: &[&str]) -> String {
    let wlen = word.chars().count();
    if wlen < 3 {
        return word.to_string();
    }
    let min_stem = if wlen <= 4 { 2 } else { 3 };
    for suf in suffixes {
        let slen = suf.chars().count();
        if wlen >= slen + min_stem && word.ends_with(suf) {
            return word.chars().take(wlen - slen).collect();
        }
    }
    word.to_string()
}

fn ru_stem(word: &str) -> String {
    strip_suffix_list(word, RU_CASE_SUFFIXES)
}

fn ru_word_matches(q_word: &str, c_word: &str) -> bool {
    if q_word.is_empty() || c_word.is_empty() {
        return false;
    }
    if q_word == c_word {
        return true;
    }
    let cs = ru_stem(c_word);
    let qs = ru_stem(q_word);
    qs.chars().count() >= 2 && qs == cs
}

fn ru_word_possessive_matches(q_word: &str, c_word: &str) -> bool {
    if q_word.is_empty() || c_word.is_empty() {
        return false;
    }
    let qp = strip_suffix_list(q_word, RU_POSSESSIVE_SUFFIXES);
    if qp != q_word && qp.chars().count() >= 2 {
        return qp == ru_stem(c_word);
    }
    false
}

/// Проверяет совпадение нормализованных русских имён с учётом падежей и (опционально) притяжательных форм.
pub fn ru_name_matches(query_norm: &str, cand_norm: &str, allow_possessive: bool) -> bool {
    let q = query_norm.trim();
    let c = cand_norm.trim();
    if q.is_empty() || c.is_empty() {
        return false;
    }
    if q == c {
        return true;
    }
    let qw: Vec<&str> = q.split_whitespace().collect();
    let cw: Vec<&str> = c.split_whitespace().collect();
    if qw.len() != cw.len() {
        return false;
    }
    for (q_w, c_w) in qw.iter().zip(cw.iter()) {
        if ru_word_matches(q_w, c_w) {
            continue;
        }
        if allow_possessive && qw.len() == 1 && ru_word_possessive_matches(q_w, c_w) {
            continue;
        }
        return false;
    }
    true
}

fn md5_hex(input: &str) -> String {
    let mut hasher = Md5::new();
    hasher.update(input.as_bytes());
    let digest = hasher.finalize();
    let mut out = String::with_capacity(32);
    for b in digest {
        let _ = write!(&mut out, "{:02x}", b);
    }
    out
}

fn make_account_id_base(arl: &str) -> String {
    let hash = md5_hex(arl);
    format!("acc_{}", &hash[..8])
}

#[derive(Serialize, Deserialize, Default)]
struct AccountsFile {
    #[serde(default)]
    accounts: Vec<Account>,
    #[serde(default)]
    default_account_id: String,
}

/// Хранилище аккаунтов Deezer с сохранением на диск и выбором аккаунта по запросу / голосу.
#[derive(Clone, Debug)]
pub struct AccountStore {
    path: PathBuf,
    accounts: Vec<Account>,
    default_account_id: String,
    playback_account_id: String,
}

impl AccountStore {
    /// Загружает список аккаунтов из JSON-файла; если файла нет или он повреждён, начинает с пустого состояния.
    pub fn load(path: impl Into<PathBuf>) -> Self {
        let path = path.into();
        let mut store = Self {
            path: path.clone(),
            accounts: Vec::new(),
            default_account_id: String::new(),
            playback_account_id: String::new(),
        };

        let raw = match fs::read_to_string(&path) {
            Ok(s) => s,
            Err(_) => return store,
        };
        let parsed: AccountsFile = match serde_json::from_str(&raw) {
            Ok(v) => v,
            Err(_) => return store,
        };

        let mut seen_ids = HashSet::new();
        for mut acc in parsed.accounts {
            let arl = extract_arl(&acc.arl);
            if arl.is_empty() {
                continue;
            }
            acc.arl = arl;
            acc.id = acc.id.trim().to_string();
            if acc.id.is_empty() {
                acc.id = make_account_id_base(&acc.arl);
            }
            if !seen_ids.insert(acc.id.clone()) {
                continue;
            }
            acc.label = acc.label.trim().to_string();
            acc.aliases = normalize_aliases_vec(acc.aliases);
            acc.voiceprint_id = acc.voiceprint_id.trim().to_string();
            acc.email = acc.email.trim().to_string();
            acc.display_name = acc.display_name.trim().to_string();
            acc.country = acc.country.trim().to_string();
            store.accounts.push(acc);
        }

        let def_id = parsed.default_account_id.trim().to_string();
        if !def_id.is_empty() && store.find_by_id(&def_id).is_some() {
            store.default_account_id = def_id;
        } else if let Some(first) = store.accounts.first() {
            store.default_account_id = first.id.clone();
        }
        store.playback_account_id = store.default_account_id.clone();
        store
    }

    /// Сохраняет аккаунты на диск (атомарно через временный файл с откатом на прямую запись под Windows).
    pub fn save(&self) -> Result<(), String> {
        if let Some(parent) = self.path.parent()
            && !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)
                    .map_err(|e| format!("Не удалось создать каталог для аккаунтов: {e}"))?;
            }

        let payload = AccountsFile {
            accounts: self.accounts.clone(),
            default_account_id: self.default_account_id.clone(),
        };
        let data = serde_json::to_string_pretty(&payload)
            .map_err(|e| format!("Не удалось сериализовать аккаунты: {e}"))?;

        let tmp_name = format!(
            "{}.tmp.{}",
            self.path
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or("accounts.json"),
            std::process::id()
        );
        let tmp_path = self.path.with_file_name(tmp_name);

        if fs::write(&tmp_path, &data).is_ok() {
            if fs::rename(&tmp_path, &self.path).is_ok() {
                return Ok(());
            }
            let _ = fs::remove_file(&tmp_path);
        }

        fs::write(&self.path, &data)
            .map_err(|e| format!("Не удалось сохранить файл аккаунтов: {e}"))
    }

    pub fn is_empty(&self) -> bool {
        self.accounts.is_empty()
    }

    pub fn len(&self) -> usize {
        self.accounts.len()
    }

    pub fn accounts(&self) -> &[Account] {
        &self.accounts
    }

    pub fn default_account_id(&self) -> &str {
        &self.default_account_id
    }

    pub fn playback_account_id(&self) -> &str {
        &self.playback_account_id
    }

    pub fn default_account(&self) -> Option<&Account> {
        self.find_by_id(&self.default_account_id)
            .or_else(|| self.accounts.first())
    }

    pub fn playback_account(&self) -> Option<&Account> {
        self.find_by_id(&self.playback_account_id)
            .or_else(|| self.default_account())
    }

    pub fn find_by_id(&self, id: &str) -> Option<&Account> {
        let target = id.trim();
        if target.is_empty() {
            return None;
        }
        self.accounts.iter().find(|a| a.id == target)
    }

    pub fn find_by_id_mut(&mut self, id: &str) -> Option<&mut Account> {
        let target = id.trim();
        if target.is_empty() {
            return None;
        }
        self.accounts.iter_mut().find(|a| a.id == target)
    }

    pub fn find_by_arl(&self, arl: &str) -> Option<&Account> {
        let clean = extract_arl(arl);
        if clean.is_empty() {
            return None;
        }
        self.accounts.iter().find(|a| a.arl == clean)
    }

    pub fn display_label(acc: &Account) -> String {
        if !acc.label.trim().is_empty() {
            return acc.label.trim().to_string();
        }
        if !acc.display_name.trim().is_empty() {
            return acc.display_name.trim().to_string();
        }
        if !acc.email.trim().is_empty() {
            return acc.email.trim().to_string();
        }
        if acc.user_id > 0 {
            return format!("UID {}", acc.user_id);
        }
        "Аккаунт".to_string()
    }

    /// Публичное представление аккаунта — никогда не содержит `arl`.
    pub fn public_view(&self, acc: &Account, is_active_playback: bool) -> AccountPublic {
        AccountPublic {
            id: acc.id.clone(),
            label: acc.label.trim().to_string(),
            aliases: acc.aliases.clone(),
            voiceprint_id: acc.voiceprint_id.trim().to_string(),
            user_id: acc.user_id,
            email: acc.email.trim().to_string(),
            display_name: acc.display_name.trim().to_string(),
            has_hq: acc.has_hq,
            has_lossless: acc.has_lossless,
            country: acc.country.trim().to_string(),
            verified: acc.verified,
            active: acc.id == self.default_account_id,
            playing: is_active_playback && acc.id == self.playback_account_id,
        }
    }

    pub fn public_list(&self, is_active_playback: bool) -> Vec<AccountPublic> {
        self.accounts
            .iter()
            .map(|a| self.public_view(a, is_active_playback))
            .collect()
    }

    /// Добавляет новый аккаунт или обновляет существующий по ARL-токену.
    pub fn upsert_account(
        &mut self,
        arl_raw: &str,
        label: Option<&str>,
        aliases: Option<Vec<String>>,
        voiceprint_id: Option<&str>,
        select: bool,
    ) -> Result<Account, String> {
        let arl = extract_arl(arl_raw);
        if arl.is_empty() {
            return Err("Укажите ARL-токен Deezer".to_string());
        }

        let acc_id = if let Some(existing) = self.accounts.iter_mut().find(|a| a.arl == arl) {
            if let Some(l) = label {
                let lt = l.trim();
                if !lt.is_empty() {
                    existing.label = lt.to_string();
                }
            }
            if let Some(al) = aliases {
                existing.aliases = normalize_aliases_vec(al);
            }
            if let Some(vp) = voiceprint_id {
                existing.voiceprint_id = vp.trim().to_string();
            }
            existing.id.clone()
        } else {
            let base = make_account_id_base(&arl);
            let mut id = base.clone();
            let mut suffix = 2u32;
            while self.find_by_id(&id).is_some() {
                id = format!("{base}_{suffix}");
                suffix += 1;
            }
            let acc = Account {
                id: id.clone(),
                arl,
                label: label.map(|s| s.trim().to_string()).unwrap_or_default(),
                aliases: aliases.map(normalize_aliases_vec).unwrap_or_default(),
                voiceprint_id: voiceprint_id
                    .map(|s| s.trim().to_string())
                    .unwrap_or_default(),
                user_id: 0,
                email: String::new(),
                display_name: String::new(),
                has_hq: false,
                has_lossless: false,
                country: String::new(),
                verified: false,
            };
            self.accounts.push(acc);
            id
        };

        self.enforce_unique_voiceprint(&acc_id);

        if self.default_account_id.is_empty() || select {
            self.default_account_id = acc_id.clone();
            if self.playback_account_id.is_empty() {
                self.playback_account_id = acc_id.clone();
            }
        }

        self.save()?;
        Ok(self.find_by_id(&acc_id).expect("account just inserted").clone())
    }

    /// Обновляет параметры существующего аккаунта по `id`.
    pub fn update_account(
        &mut self,
        id: &str,
        label: Option<&str>,
        aliases: Option<Vec<String>>,
        voiceprint_id: Option<&str>,
        arl: Option<&str>,
    ) -> Result<Account, String> {
        let target = id.trim();
        let idx = self
            .accounts
            .iter()
            .position(|a| a.id == target)
            .ok_or_else(|| format!("Аккаунт «{target}» не найден."))?;

        if let Some(arl_raw) = arl {
            let new_arl = extract_arl(arl_raw);
            if new_arl.is_empty() {
                return Err("Укажите корректный ARL-токен Deezer".to_string());
            }
            if self
                .accounts
                .iter()
                .enumerate()
                .any(|(i, a)| i != idx && a.arl == new_arl)
            {
                return Err("Этот ARL-токен уже используется в другом аккаунте.".to_string());
            }
            if self.accounts[idx].arl != new_arl {
                let acc = &mut self.accounts[idx];
                acc.arl = new_arl;
                acc.verified = false;
                acc.user_id = 0;
                acc.display_name.clear();
                acc.email.clear();
                acc.country.clear();
                acc.has_hq = false;
                acc.has_lossless = false;
            }
        }

        {
            let acc = &mut self.accounts[idx];
            if let Some(l) = label {
                acc.label = l.trim().to_string();
            }
            if let Some(al) = aliases {
                acc.aliases = normalize_aliases_vec(al);
            }
            if let Some(vp) = voiceprint_id {
                acc.voiceprint_id = vp.trim().to_string();
            }
        }

        let acc_id = self.accounts[idx].id.clone();
        self.enforce_unique_voiceprint(&acc_id);
        self.save()?;
        Ok(self.accounts[idx].clone())
    }

    /// Выбирает аккаунт по умолчанию и текущий аккаунт воспроизведения.
    pub fn select_default(&mut self, query: &str) -> Result<Account, String> {
        let acc = self.find_by_query(query)?.clone();
        self.default_account_id = acc.id.clone();
        self.playback_account_id = acc.id.clone();
        self.save()?;
        Ok(acc)
    }

    /// Устанавливает активный аккаунт воспроизведения. Возвращает `true`, если он изменился.
    pub fn set_playback_account(&mut self, id: &str) -> bool {
        let target = id.trim();
        if target.is_empty() || self.find_by_id(target).is_none() {
            return false;
        }
        if self.playback_account_id != target {
            self.playback_account_id = target.to_string();
            return true;
        }
        false
    }

    /// Удаляет аккаунт по `id`. Возвращает `(удалённый_аккаунт, was_playing)`.
    pub fn remove_account(&mut self, id: &str) -> Result<(Account, bool), String> {
        let target = id.trim();
        let idx = self
            .accounts
            .iter()
            .position(|a| a.id == target)
            .ok_or_else(|| format!("Аккаунт «{target}» не найден."))?;

        let removed = self.accounts.remove(idx);
        let was_playing = self.playback_account_id == removed.id;

        if self.default_account_id == removed.id {
            self.default_account_id = self
                .accounts
                .first()
                .map(|a| a.id.clone())
                .unwrap_or_default();
        }
        if was_playing {
            self.playback_account_id = self.default_account_id.clone();
        }

        self.save()?;
        Ok((removed, was_playing))
    }

    /// Полностью очищает хранилище аккаунтов.
    pub fn clear(&mut self) {
        self.accounts.clear();
        self.default_account_id.clear();
        self.playback_account_id.clear();
        let _ = self.save();
    }

    /// Обновляет метаданные аккаунта после проверки сессии в Deezer и сохраняет на диск.
    #[allow(clippy::too_many_arguments)]
    pub fn update_verified_info(
        &mut self,
        id: &str,
        user_id: u64,
        display_name: &str,
        email: &str,
        country: &str,
        has_hq: bool,
        has_lossless: bool,
    ) {
        if let Some(acc) = self.find_by_id_mut(id) {
            acc.user_id = user_id;
            acc.display_name = display_name.trim().to_string();
            acc.email = email.trim().to_string();
            acc.country = country.trim().to_string();
            acc.has_hq = has_hq;
            acc.has_lossless = has_lossless;
            acc.verified = true;
            let _ = self.save();
        }
    }

    /// Ищет аккаунт по ID, email, user_id, метке, отображаемому имени или псевдониму
    /// с поддержкой русских падежей и притяжательных форм.
    pub fn find_by_query(&self, query: &str) -> Result<&Account, String> {
        let q = query.trim();
        if q.is_empty() {
            return Err("Не указан аккаунт.".to_string());
        }
        if self.accounts.is_empty() {
            return Err("Укажите ARL-токен Deezer в разделе «Подключения».".to_string());
        }

        let q_lower = q.to_lowercase();
        for acc in &self.accounts {
            if acc.id.to_lowercase() == q_lower
                || (!acc.email.trim().is_empty() && acc.email.trim().to_lowercase() == q_lower)
                || (acc.user_id > 0 && acc.user_id.to_string() == q)
            {
                return Ok(acc);
            }
        }

        let nq = norm_text(q);
        if nq.is_empty() {
            return Err(format!(
                "Аккаунт «{q}» не найден. Доступны: {}.",
                self.available_account_names()
            ));
        }

        // 1. Точное нормализованное совпадение
        let exact: Vec<&Account> = self
            .accounts
            .iter()
            .filter(|acc| account_candidates(acc).iter().any(|cand| cand == &nq))
            .collect();
        if exact.len() == 1 {
            return Ok(exact[0]);
        }
        if exact.len() > 1 {
            return Err(ambiguous_error(&exact));
        }

        // 2. Совпадение по русским падежам
        let stemmed: Vec<&Account> = self
            .accounts
            .iter()
            .filter(|acc| {
                account_candidates(acc)
                    .iter()
                    .any(|cand| ru_name_matches(&nq, cand, false))
            })
            .collect();
        if stemmed.len() == 1 {
            return Ok(stemmed[0]);
        }
        if stemmed.len() > 1 {
            return Err(ambiguous_error(&stemmed));
        }

        // 3. Притяжательные формы («Анин», «Димина», ...)
        let poss: Vec<&Account> = self
            .accounts
            .iter()
            .filter(|acc| {
                account_candidates(acc)
                    .iter()
                    .any(|cand| ru_name_matches(&nq, cand, true))
            })
            .collect();
        if poss.len() == 1 {
            return Ok(poss[0]);
        }
        if poss.len() > 1 {
            return Err(ambiguous_error(&poss));
        }

        Err(format!(
            "Аккаунт «{q}» не найден. Доступны: {}.",
            self.available_account_names()
        ))
    }

    /// Подбирает аккаунт по распознанному говорящему (только при `speaker.confident == true`).
    pub fn find_by_speaker(&self, speaker: &Speaker) -> Option<&Account> {
        if !speaker.confident {
            return None;
        }
        let sp_id = speaker.id.trim();
        if !sp_id.is_empty()
            && let Some(acc) = self
                .accounts
                .iter()
                .find(|a| a.voiceprint_id.trim() == sp_id)
            {
                return Some(acc);
            }

        let sp_name = norm_text(&speaker.name);
        if !sp_name.is_empty() {
            let hits: Vec<&Account> = self
                .accounts
                .iter()
                .filter(|acc| {
                    acc.voiceprint_id.trim().is_empty()
                        && account_candidates(acc)
                            .iter()
                            .any(|cand| ru_name_matches(&sp_name, cand, false))
                })
                .collect();
            if hits.len() == 1 {
                return Some(hits[0]);
            }
        }
        None
    }

    /// Извлекает упоминание аккаунта из голосового/текстового запроса и возвращает очищенный запрос.
    pub fn extract_account_from_query(&self, raw_q: &str) -> (String, Option<Account>) {
        let q = raw_q.trim();
        if q.is_empty() || self.accounts.is_empty() {
            return (q.to_string(), None);
        }

        let n = norm_text(q);
        if n.is_empty() {
            return (q.to_string(), None);
        }

        // Паттерны вида `<head> <sep> <tail>`
        let infix_seps = [
            " для аккаунта ",
            " для ",
            " аккаунта ",
            " аккаунт ",
            " от ",
        ];
        for sep in infix_seps {
            if let Some((head, tail)) = n.split_once(sep) {
                let acc_raw = strip_service_suffixes(tail.trim());
                if let Some(matched) = self.match_configured_account_silent(&acc_raw) {
                    return (head.trim().to_string(), Some(matched.clone()));
                }
            }
        }

        // Паттерны в начале строки: `для аккаунта <acc>`, `для <acc>`, `аккаунта <acc> [<head>]`, `аккаунт <acc> [<head>]`
        for prefix in ["для аккаунта ", "для "] {
            if let Some(tail) = n.strip_prefix(prefix) {
                let acc_raw = strip_service_suffixes(tail.trim());
                if let Some(matched) = self.match_configured_account_silent(&acc_raw) {
                    return (String::new(), Some(matched.clone()));
                }
            }
        }

        for prefix in ["аккаунта ", "аккаунт "] {
            if let Some(rest) = n.strip_prefix(prefix) {
                let rest = rest.trim();
                if let Some((acc_word, head)) = rest.split_once(' ') {
                    let acc_raw = strip_service_suffixes(acc_word.trim());
                    if let Some(matched) = self.match_configured_account_silent(&acc_raw) {
                        return (head.trim().to_string(), Some(matched.clone()));
                    }
                } else {
                    let acc_raw = strip_service_suffixes(rest);
                    if let Some(matched) = self.match_configured_account_silent(&acc_raw) {
                        return (String::new(), Some(matched.clone()));
                    }
                }
            }
        }

        // Персональные запросы вида «флоу Ани» / «Анин флоу» / «любимые Димы»
        let words: Vec<&str> = n.split_whitespace().collect();
        if words.len() >= 2 {
            let last = words[words.len() - 1];
            let rest_last = words[..words.len() - 1].join(" ");
            if has_personal_keyword(&rest_last)
                && let Some(matched) = self.match_configured_account_silent(last) {
                    return (rest_last, Some(matched.clone()));
                }

            let first = words[0];
            let rest_first = words[1..].join(" ");
            if has_personal_keyword(&rest_first)
                && let Some(matched) = self.match_configured_account_silent(first) {
                    return (rest_first, Some(matched.clone()));
                }
        }

        (q.to_string(), None)
    }

    /// Определяет аккаунт для воспроизведения по приоритету:
    /// явный аргумент `account` -> извлечение из `query` -> голосовой профиль `speaker` -> аккаунт по умолчанию.
    pub fn resolve_playback_account(
        &self,
        explicit_account: Option<&str>,
        query: &str,
        speaker: Option<&Speaker>,
    ) -> Result<(Account, String), String> {
        if let Some(exp) = explicit_account {
            let exp_t = exp.trim();
            if !exp_t.is_empty() {
                let acc = self.find_by_query(exp_t)?.clone();
                return Ok((acc, query.trim().to_string()));
            }
        }

        if !query.trim().is_empty() {
            let (cleaned, matched) = self.extract_account_from_query(query);
            if let Some(acc) = matched {
                return Ok((acc, cleaned));
            }
        }

        if let Some(sp) = speaker
            && let Some(acc) = self.find_by_speaker(sp) {
                return Ok((acc.clone(), query.trim().to_string()));
            }

        let def = self
            .default_account()
            .ok_or_else(|| "Укажите ARL-токен Deezer в разделе «Подключения».".to_string())?;
        Ok((def.clone(), query.trim().to_string()))
    }

    fn enforce_unique_voiceprint(&mut self, owner_id: &str) {
        let vp = match self.find_by_id(owner_id) {
            Some(a) if !a.voiceprint_id.trim().is_empty() => a.voiceprint_id.trim().to_string(),
            _ => return,
        };
        for other in &mut self.accounts {
            if other.id != owner_id && other.voiceprint_id.trim() == vp {
                other.voiceprint_id.clear();
            }
        }
    }

    fn available_account_names(&self) -> String {
        self.accounts
            .iter()
            .map(|a| format!("«{}»", Self::display_label(a)))
            .collect::<Vec<_>>()
            .join(", ")
    }

    fn match_configured_account_silent(&self, phrase: &str) -> Option<&Account> {
        if self.accounts.is_empty() || norm_text(phrase).is_empty() {
            return None;
        }
        self.find_by_query(phrase).ok()
    }
}

fn account_candidates(acc: &Account) -> Vec<String> {
    let mut out = Vec::new();
    let mut add = |s: &str| {
        let n = norm_text(s);
        if !n.is_empty() {
            out.push(n);
        }
    };
    add(&acc.label);
    add(&acc.display_name);
    add(&acc.email);
    for alias in &acc.aliases {
        add(alias);
    }
    out
}

fn ambiguous_error(matches: &[&Account]) -> String {
    let names = matches
        .iter()
        .map(|a| format!("«{}»", AccountStore::display_label(a)))
        .collect::<Vec<_>>()
        .join(", ");
    format!("Найдено несколько аккаунтов: {names}. Уточните имя.")
}

fn strip_service_suffixes(raw: &str) -> String {
    let mut s = raw.trim().to_string();
    loop {
        let mut changed = false;
        for suf in SERVICE_TAIL_SUFFIXES {
            if let Some(prefix) = s.strip_suffix(suf)
                && !prefix.trim().is_empty() {
                    s = prefix.trim().to_string();
                    changed = true;
                    break;
                }
        }
        if !changed {
            break;
        }
    }
    s
}

fn has_personal_keyword(text: &str) -> bool {
    PERSONAL_KEYWORDS.iter().any(|kw| text.contains(kw))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn temp_store_path(name: &str) -> PathBuf {
        let mut p = std::env::temp_dir();
        p.push(format!(
            "deezer_plugin_test_{}_{}_{}.json",
            name,
            std::process::id(),
            rand::random::<u64>()
        ));
        p
    }

    #[test]
    fn test_extract_arl_variants() {
        assert_eq!(extract_arl("  abcdef123456  "), "abcdef123456");
        assert_eq!(extract_arl("arl=abcdef123456"), "abcdef123456");
        assert_eq!(extract_arl("ARL=abcdef123456;"), "abcdef123456");
        assert_eq!(
            extract_arl("Cookie: dzr_uniq_id=dzr_123; arl=deadbeef0123; sid=fr123"),
            "deadbeef0123"
        );
        assert_eq!(
            extract_arl("arl=deadbeef0123; sid=fr123; com_optout=1"),
            "deadbeef0123"
        );
        assert_eq!(extract_arl("arl=\"quoted_token_99\""), "quoted_token_99");
        assert_eq!(extract_arl("   "), "");
    }

    #[test]
    fn test_parse_aliases() {
        let from_str = parse_aliases_str("Дима, Димон; дима\n Митя , ");
        assert_eq!(from_str, vec!["Дима", "Димон", "Митя"]);

        let from_json_arr = parse_aliases(&json!(["Аня", "Анюта", "аня", "  "]));
        assert_eq!(from_json_arr, vec!["Аня", "Анюта"]);

        let from_json_str = parse_aliases(&json!("Ёж, еж; Ёжик"));
        assert_eq!(from_json_str, vec!["Ёж", "Ёжик"]);
    }

    #[test]
    fn test_ru_name_matching() {
        // Падежи
        assert!(ru_name_matches(&norm_text("Димы"), &norm_text("Дима"), false));
        assert!(ru_name_matches(&norm_text("Диме"), &norm_text("Дима"), false));
        assert!(ru_name_matches(&norm_text("Ани"), &norm_text("Аня"), false));
        assert!(ru_name_matches(&norm_text("Ане"), &norm_text("Аня"), false));
        assert!(ru_name_matches(
            &norm_text("Максима"),
            &norm_text("Максим"),
            false
        ));

        // Притяжательные формы
        assert!(!ru_name_matches(&norm_text("Анин"), &norm_text("Аня"), false));
        assert!(ru_name_matches(&norm_text("Анин"), &norm_text("Аня"), true));
        assert!(ru_name_matches(&norm_text("Димин"), &norm_text("Дима"), true));
        assert!(ru_name_matches(&norm_text("Димина"), &norm_text("Дима"), true));

        // Несовпадения
        assert!(!ru_name_matches(&norm_text("Дима"), &norm_text("Аня"), true));
        assert!(!ru_name_matches("", "дима", true));
    }

    #[test]
    fn test_upsert_update_remove_clear_and_voiceprint_uniqueness() {
        let path = temp_store_path("crud");
        let mut store = AccountStore::load(&path);
        assert!(store.is_empty());

        let dima = store
            .upsert_account(
                "arl=token_dima_111",
                Some("Дима"),
                Some(vec!["Димон".into()]),
                Some("vp_1"),
                true,
            )
            .unwrap();
        assert_eq!(store.len(), 1);
        assert_eq!(store.default_account_id(), dima.id);
        assert_eq!(store.playback_account_id(), dima.id);

        // Добавляем Аню с тем же voiceprint_id -> у Димы voiceprint_id должен очиститься.
        let anya = store
            .upsert_account(
                "token_anya_222",
                Some("Аня"),
                Some(vec!["Анюта".into()]),
                Some("vp_1"),
                false,
            )
            .unwrap();
        assert_eq!(store.len(), 2);
        assert_eq!(store.default_account_id(), dima.id);
        assert_eq!(store.find_by_id(&dima.id).unwrap().voiceprint_id, "");
        assert_eq!(store.find_by_id(&anya.id).unwrap().voiceprint_id, "vp_1");

        // Обновление аккаунта: возвращаем vp_1 Диме -> у Ани очищается.
        store
            .update_account(&dima.id, None, None, Some("vp_1"), None)
            .unwrap();
        assert_eq!(store.find_by_id(&dima.id).unwrap().voiceprint_id, "vp_1");
        assert_eq!(store.find_by_id(&anya.id).unwrap().voiceprint_id, "");

        // Переключение аккаунта воспроизведения.
        assert!(store.set_playback_account(&anya.id));
        assert!(!store.set_playback_account(&anya.id));

        // Удаление играющего аккаунта.
        let (removed, was_playing) = store.remove_account(&anya.id).unwrap();
        assert_eq!(removed.id, anya.id);
        assert!(was_playing);
        assert_eq!(store.len(), 1);
        assert_eq!(store.playback_account_id(), dima.id);

        // Очистка.
        store.clear();
        assert!(store.is_empty());
        assert_eq!(store.default_account_id(), "");
        assert_eq!(store.playback_account_id(), "");

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn test_query_extraction_and_resolution() {
        let path = temp_store_path("extract");
        let mut store = AccountStore::load(&path);
        let dima = store
            .upsert_account("token_dima", Some("Дима"), None, Some("vp_dima"), true)
            .unwrap();
        let anya = store
            .upsert_account("token_anya", Some("Аня"), None, None, false)
            .unwrap();

        // «для Димы»
        let (q1, acc1) = store.extract_account_from_query("включи рок для Димы в дизере");
        assert_eq!(q1, "включи рок");
        assert_eq!(acc1.unwrap().id, dima.id);

        let (q1b, acc1b) = store.extract_account_from_query("для Димы");
        assert_eq!(q1b, "");
        assert_eq!(acc1b.unwrap().id, dima.id);

        // «флоу Ани»
        let (q2, acc2) = store.extract_account_from_query("флоу Ани");
        assert_eq!(q2, "флоу");
        assert_eq!(acc2.unwrap().id, anya.id);

        // «Анин флоу»
        let (q3, acc3) = store.extract_account_from_query("Анин флоу");
        assert_eq!(q3, "флоу");
        assert_eq!(acc3.unwrap().id, anya.id);

        // «аккаунт Ани плейлист»
        let (q4, acc4) = store.extract_account_from_query("аккаунт Ани любимые треки");
        assert_eq!(q4, "любимые треки");
        assert_eq!(acc4.unwrap().id, anya.id);

        // Приоритет resolve_playback_account: explicit > query > speaker > default
        let sp_dima = Speaker {
            id: "vp_dima".into(),
            name: "Дима".into(),
            confident: true,
            ..Default::default()
        };
        let (res_exp, _) = store
            .resolve_playback_account(Some("Ани"), "флоу Димы", Some(&sp_dima))
            .unwrap();
        assert_eq!(res_exp.id, anya.id);

        let (res_q, cleaned_q) = store
            .resolve_playback_account(None, "флоу Ани", Some(&sp_dima))
            .unwrap();
        assert_eq!(res_q.id, anya.id);
        assert_eq!(cleaned_q, "флоу");

        let (res_sp, _) = store
            .resolve_playback_account(None, "включи джаз", Some(&sp_dima))
            .unwrap();
        assert_eq!(res_sp.id, dima.id);

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn test_find_by_speaker() {
        let path = temp_store_path("speaker");
        let mut store = AccountStore::load(&path);
        let dima = store
            .upsert_account("token_dima", Some("Дима"), None, Some("vp_dima"), true)
            .unwrap();
        let anya = store
            .upsert_account("token_anya", Some("Аня"), None, None, false)
            .unwrap();

        // Неуверенный спикер игнорируется.
        let low_conf = Speaker {
            id: "vp_dima".into(),
            name: "Дима".into(),
            confident: false,
            ..Default::default()
        };
        assert!(store.find_by_speaker(&low_conf).is_none());

        // Приоритет voiceprint_id над именем.
        let sp_by_id = Speaker {
            id: "vp_dima".into(),
            name: "Аня".into(),
            confident: true,
            ..Default::default()
        };
        assert_eq!(store.find_by_speaker(&sp_by_id).unwrap().id, dima.id);

        // Фолбэк по имени среди аккаунтов с пустым voiceprint_id.
        let sp_by_name = Speaker {
            id: "vp_unknown".into(),
            name: "Аня".into(),
            confident: true,
            ..Default::default()
        };
        assert_eq!(store.find_by_speaker(&sp_by_name).unwrap().id, anya.id);

        // Аккаунт с заданным voiceprint_id не матчится по имени при другом id.
        let sp_wrong_id_dima = Speaker {
            id: "vp_other".into(),
            name: "Дима".into(),
            confident: true,
            ..Default::default()
        };
        assert!(store.find_by_speaker(&sp_wrong_id_dima).is_none());

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn test_public_view_never_leaks_arl() {
        let path = temp_store_path("public");
        let mut store = AccountStore::load(&path);
        let secret_arl = "super_secret_arl_value_987654321";
        let acc = store
            .upsert_account(secret_arl, Some("Дом"), None, None, true)
            .unwrap();

        let pub_view = store.public_view(&acc, true);
        let serialized = serde_json::to_string(&pub_view).unwrap();
        assert!(!serialized.contains(secret_arl));
        assert!(!serialized.contains("\"arl\""));
        assert!(pub_view.active);
        assert!(pub_view.playing);

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn test_persistence_round_trip() {
        let path = temp_store_path("persist");
        let id1;
        let id2;
        {
            let mut store = AccountStore::load(&path);
            let a1 = store
                .upsert_account("arl_one_111", Some("Дима"), Some(vec!["Димон".into()]), Some("vp1"), true)
                .unwrap();
            let a2 = store
                .upsert_account("arl_two_222", Some("Аня"), None, None, false)
                .unwrap();
            id1 = a1.id.clone();
            id2 = a2.id.clone();

            store.update_verified_info(
                &id2,
                424242,
                "Anna K",
                "anna@example.com",
                "FR",
                true,
                true,
            );
            store.select_default("Аня").unwrap();
        }

        let reloaded = AccountStore::load(&path);
        assert_eq!(reloaded.len(), 2);
        assert_eq!(reloaded.default_account_id(), id2);
        assert_eq!(reloaded.playback_account_id(), id2);

        let a1 = reloaded.find_by_id(&id1).unwrap();
        assert_eq!(a1.arl, "arl_one_111");
        assert_eq!(a1.label, "Дима");
        assert_eq!(a1.aliases, vec!["Димон"]);
        assert_eq!(a1.voiceprint_id, "vp1");

        let a2 = reloaded.find_by_id(&id2).unwrap();
        assert_eq!(a2.user_id, 424242);
        assert_eq!(a2.display_name, "Anna K");
        assert_eq!(a2.email, "anna@example.com");
        assert_eq!(a2.country, "FR");
        assert!(a2.has_hq);
        assert!(a2.has_lossless);
        assert!(a2.verified);

        let _ = fs::remove_file(&path);
    }
}
