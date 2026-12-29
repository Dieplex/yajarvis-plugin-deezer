//! Быстрые голосовые команды плагина Deezer.
//!
//! Строгое правило: перехватываем ТОЛЬКО явные команды Deezer / Flow / переключения
//! аккаунта Deezer. Любые общие или посторонние фразы обязаны возвращать `None`.

use crate::accounts::AccountStore;
use crate::types::{FlowMood, norm_text};

/// Распознанное быстрое действие для плагина Deezer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FastAction {
    SwitchAccount {
        account: String,
    },
    Flow {
        account: Option<String>,
        mood: Option<FlowMood>,
    },
    Liked {
        account: Option<String>,
        shuffle: bool,
    },
    Playlist {
        query: String,
        account: Option<String>,
        shuffle: bool,
    },
}

const WAKE_PREFIXES: &[&str] = &[
    "эй ",
    "слушай ",
    "джарвис ",
    "jarvis ",
    "алиса ",
    "пожалуйста ",
];

const COMPETING_SERVICES: &[&str] = &[
    "ютуб",
    "youtube",
    "яндекс",
    "ямузык",
    "спотифай",
    "spotify",
    "вк музык",
    "vk music",
];

const PLAY_PREFIXES: &[&str] = &[
    "включи ",
    "поставь ",
    "запусти ",
    "сыграй ",
    "играй ",
    "продолжи ",
];

const DEEZER_FORMS: &[&str] = &[
    "дизера",
    "дизере",
    "дизеру",
    "дизером",
    "дизер",
    "deezer",
];

const SERVICE_SUFFIXES: &[&str] = &[
    " через дизер",
    " в дизере",
    " на дизере",
    " в дизер",
    " в deezer",
    " на deezer",
    " через deezer",
    " дизера",
    " дизере",
    " дизер",
    " deezer",
    " вперемешку",
    " перемешай",
];

/// Разбирает голосовую/текстовую команду и возвращает `Some(FastAction)` только при
/// однозначном совпадении с командой Deezer.
pub fn parse_fast_command(text: &str, accounts: &AccountStore) -> Option<FastAction> {
    let mut n = norm_text(text);
    loop {
        let mut changed = false;
        for lead in WAKE_PREFIXES {
            if let Some(rest) = n.strip_prefix(lead) {
                n = rest.trim().to_string();
                changed = true;
            }
        }
        if !changed {
            break;
        }
    }

    if n.is_empty() {
        return None;
    }

    // Не перехватываем команды, явно адресованные другим музыкальным сервисам.
    if COMPETING_SERVICES.iter().any(|s| n.contains(s)) {
        return None;
    }

    // 1. Явное переключение аккаунта Deezer.
    if let Some(account) = parse_switch_account(&n) {
        return Some(FastAction::SwitchAccount { account });
    }

    // 2. Команды воспроизведения обязаны начинаться с глагола запуска.
    let body = strip_play_prefix(&n)?;
    if body.is_empty() {
        return None;
    }

    let mentions_dz = mentions_deezer(&n);
    let shuffle = n.contains("вперемешк") || n.contains("перемеш");

    // 3. Deezer Flow («включи флоу», «включи flow», «включи поток», «включи спокойный флоу»,
    //    «включи мою волну в дизер», «включи дизер»).
    if is_flow_body(body, mentions_dz) {
        let (mood, account) = parse_flow_args(body, accounts);
        return Some(FastAction::Flow { account, mood });
    }

    // Для любимых треков и плейлистов требуется явное упоминание Deezer,
    // чтобы не перехватывать запросы других музыкальных плагинов.
    if !mentions_dz {
        return None;
    }

    // 4. Любимые треки в Deezer.
    if is_liked_body(body) {
        let account = extract_account_for_liked_or_playlist(body, accounts, true).1;
        return Some(FastAction::Liked { account, shuffle });
    }

    // 5. Плейлист в Deezer.
    if has_word(body, "плейлист") {
        let (body_no_acc, account) = extract_account_for_liked_or_playlist(body, accounts, false);
        let query = clean_playlist_query(&body_no_acc);
        if !query.is_empty() {
            return Some(FastAction::Playlist {
                query,
                account,
                shuffle,
            });
        }
    }

    // 6. «включи дизер» / «включи дизер для Димы» -> Flow.
    let bare = strip_all_deezer_phrases(body);
    if bare.is_empty() {
        return Some(FastAction::Flow {
            account: None,
            mood: None,
        });
    }
    if let Some((head, acc)) = extract_explicit_account_clause(body, accounts, false)
        && strip_all_deezer_phrases(&head).is_empty() {
            return Some(FastAction::Flow {
                account: Some(acc),
                mood: None,
            });
        }

    None
}

fn parse_switch_account(n: &str) -> Option<String> {
    for svc in DEEZER_FORMS {
        // «переключи аккаунт дизер на <name>» / «смени аккаунт дизера на <name>»
        for verb in ["переключи", "смени"] {
            let p1 = format!("{verb} аккаунт {svc} на ");
            if let Some(rest) = n.strip_prefix(&p1) {
                let target = clean_account_target(rest);
                if !target.is_empty() {
                    return Some(target);
                }
            }
            let p2 = format!("{verb} {svc} на аккаунт ");
            if let Some(rest) = n.strip_prefix(&p2) {
                let target = clean_account_target(rest);
                if !target.is_empty() {
                    return Some(target);
                }
            }
            let p3 = format!("{verb} {svc} на ");
            if let Some(rest) = n.strip_prefix(&p3) {
                let target = clean_account_target(rest);
                if !target.is_empty() {
                    return Some(target);
                }
            }
        }

        // «выбери аккаунт дизер <name>»
        let p_sel = format!("выбери аккаунт {svc} ");
        if let Some(rest) = n.strip_prefix(&p_sel) {
            let target = clean_account_target(rest);
            if !target.is_empty() {
                return Some(target);
            }
        }

        // «выбери аккаунт <name> в дизере» / «на дизере»
        if let Some(rest) = n.strip_prefix("выбери аккаунт ") {
            for prep in [" в ", " на "] {
                let suffix = format!("{prep}{svc}");
                if let Some(name) = rest.strip_suffix(&suffix) {
                    let target = clean_account_target(name);
                    if !target.is_empty() {
                        return Some(target);
                    }
                }
            }
        }

        // «аккаунт дизер <name>»
        let p_acc = format!("аккаунт {svc} ");
        if let Some(rest) = n.strip_prefix(&p_acc) {
            let target = clean_account_target(rest);
            if !target.is_empty() {
                return Some(target);
            }
        }
    }
    None
}

fn clean_account_target(raw: &str) -> String {
    let mut s = raw.trim();
    if let Some(rest) = s.strip_prefix("аккаунт ") {
        s = rest.trim();
    }
    s.to_string()
}

fn strip_play_prefix(n: &str) -> Option<&str> {
    for p in PLAY_PREFIXES {
        if let Some(rest) = n.strip_prefix(p) {
            return Some(rest.trim());
        }
    }
    None
}

fn mentions_deezer(n: &str) -> bool {
    n.contains("дизер") || n.contains("deezer")
}

fn has_word(text: &str, word: &str) -> bool {
    text.split_whitespace().any(|w| w == word)
}

fn is_flow_body(body: &str, mentions_dz: bool) -> bool {
    if has_word(body, "флоу") || has_word(body, "flow") || has_word(body, "поток") {
        return true;
    }
    if mentions_dz
        && (body.contains("моя волна")
            || body.contains("мою волну")
            || has_word(body, "волна")
            || has_word(body, "волну"))
    {
        return true;
    }
    false
}

fn is_liked_body(body: &str) -> bool {
    body.contains("лайк")
        || body.contains("понравивш")
        || body.contains("любим")
        || body.contains("избран")
        || body.contains("мне нравится")
}

/// Определяет настроение Deezer Flow и удаляет соответствующие слова из строки.
pub(crate) fn extract_flow_mood(text: &str) -> (Option<FlowMood>, String) {
    let n = norm_text(text);

    // 1. Предложные обороты «для <настроения>» (проверяем раньше, чтобы не спутать с аккаунтом).
    const MOOD_PHRASES: &[(&str, FlowMood)] = &[
        ("для тренировки", FlowMood::Workout),
        ("для тренировок", FlowMood::Workout),
        ("для спорта", FlowMood::Workout),
        ("для бега", FlowMood::Workout),
        ("для фитнеса", FlowMood::Workout),
        ("для вечеринки", FlowMood::Party),
        ("для тусовки", FlowMood::Party),
        ("для отдыха", FlowMood::Chill),
        ("для расслабления", FlowMood::Chill),
        ("для релакса", FlowMood::Chill),
        ("для чилла", FlowMood::Chill),
        ("для грусти", FlowMood::Melancholy),
        ("для меланхолии", FlowMood::Melancholy),
        ("для мотивации", FlowMood::Motivation),
        ("для работы", FlowMood::Focus),
        ("для учебы", FlowMood::Focus),
        ("для фокуса", FlowMood::Focus),
        ("для концентрации", FlowMood::Focus),
    ];

    for &(phrase, mood) in MOOD_PHRASES {
        if let Some(removed) = remove_phrase(&n, phrase) {
            return (Some(mood), removed);
        }
    }

    // 2. Одиночные прилагательные/существительные настроения.
    let mut found: Option<FlowMood> = None;
    let mut kept = Vec::new();
    for word in n.split_whitespace() {
        if found.is_none()
            && let Some(m) = mood_from_word(word) {
                found = Some(m);
                continue;
            }
        kept.push(word);
    }

    (found, kept.join(" "))
}

fn mood_from_word(word: &str) -> Option<FlowMood> {
    match word {
        "workout" | "тренировка" | "тренировки" | "тренировочный" | "спорт" | "спортивный"
        | "бег" | "фитнес" => Some(FlowMood::Workout),
        "party" | "вечеринка" | "вечеринки" | "тусовка" | "тусовочный" | "праздничный" => {
            Some(FlowMood::Party)
        }
        "chill" | "чилл" | "чилловый" | "спокойный" | "спокойное" | "спокойная"
        | "спокойного" | "расслабиться" | "расслабляющий" | "релакс" => Some(FlowMood::Chill),
        "melancholy" | "грустный" | "грустное" | "грустная" | "грустного" | "меланхолия"
        | "меланхоличный" | "печальный" => Some(FlowMood::Melancholy),
        "motivation" | "мотивация" | "мотивирующий" | "бодрый" | "бодрое" | "бодрая"
        | "энергичный" => Some(FlowMood::Motivation),
        "focus" | "фокус" | "фокусный" | "работа" | "рабочий" | "учеба" | "концентрация" => {
            Some(FlowMood::Focus)
        }
        _ => None,
    }
}

fn remove_phrase(text: &str, phrase: &str) -> Option<String> {
    let words: Vec<&str> = text.split_whitespace().collect();
    let pwords: Vec<&str> = phrase.split_whitespace().collect();
    if pwords.is_empty() || words.len() < pwords.len() {
        return None;
    }
    for i in 0..=(words.len() - pwords.len()) {
        if words[i..i + pwords.len()] == pwords[..] {
            let mut out = Vec::with_capacity(words.len() - pwords.len());
            out.extend_from_slice(&words[..i]);
            out.extend_from_slice(&words[i + pwords.len()..]);
            return Some(out.join(" "));
        }
    }
    None
}

fn parse_flow_args(body: &str, accounts: &AccountStore) -> (Option<FlowMood>, Option<String>) {
    // Сначала извлекаем настроение (включая «для тренировки», «спокойный» и т.д.).
    let (mood, after_mood) = extract_flow_mood(body);

    // 1. Явная конструкция «для аккаунта <name>», «для <name>», «аккаунта <name>».
    if let Some((_head, acc)) = extract_explicit_account_clause(&after_mood, accounts, true) {
        return (mood, Some(acc));
    }

    // 2. Попытка сопоставить аккаунт через AccountStore («флоу Ани», «Анин флоу»).
    let no_svc = strip_all_deezer_phrases(&after_mood);
    let (_cleaned, matched) = accounts.extract_account_from_query(&no_svc);
    if let Some(acc) = matched {
        return (mood, Some(acc.id));
    }

    // 3. Если после удаления слов Flow и предлогов осталось имя (например «включи флоу Димы»
    //    даже при пустом списке аккаунтов или неизвестном имени) — передаём его как account.
    let residual = strip_flow_filler_words(&no_svc);
    if !residual.is_empty() {
        return (mood, Some(residual));
    }

    (mood, None)
}

fn strip_flow_filler_words(text: &str) -> String {
    const FILLERS: &[&str] = &[
        "мой",
        "моя",
        "мою",
        "мое",
        "мои",
        "флоу",
        "flow",
        "поток",
        "волна",
        "волну",
        "в",
        "на",
        "через",
        "пожалуйста",
    ];
    text.split_whitespace()
        .filter(|w| !FILLERS.contains(w))
        .collect::<Vec<_>>()
        .join(" ")
}

fn extract_explicit_account_clause(
    text: &str,
    accounts: &AccountStore,
    allow_any_for_clause: bool,
) -> Option<(String, String)> {
    let n = norm_text(text);
    let named_seps = [" для аккаунта ", " аккаунта ", " аккаунт "];
    for sep in named_seps {
        if let Some((head, tail)) = n.split_once(sep) {
            let acc_raw = strip_tail_suffixes(tail);
            if !acc_raw.is_empty() {
                let resolved = accounts
                    .find_by_query(&acc_raw)
                    .map(|a| a.id.clone())
                    .unwrap_or(acc_raw);
                return Some((head.trim().to_string(), resolved));
            }
        }
    }

    if let Some((head, tail)) = n.split_once(" для ") {
        let acc_raw = strip_tail_suffixes(tail);
        if !acc_raw.is_empty() {
            if let Ok(acc) = accounts.find_by_query(&acc_raw) {
                return Some((head.trim().to_string(), acc.id.clone()));
            }
            if allow_any_for_clause {
                return Some((head.trim().to_string(), acc_raw));
            }
        }
    }

    None
}

fn extract_account_for_liked_or_playlist(
    body: &str,
    accounts: &AccountStore,
    allow_any_for_clause: bool,
) -> (String, Option<String>) {
    if let Some((head, acc)) = extract_explicit_account_clause(body, accounts, allow_any_for_clause)
    {
        return (head, Some(acc));
    }

    let no_svc = strip_all_deezer_phrases(body);
    let no_shuffle = no_svc
        .replace("вперемешку", " ")
        .replace("перемешай", " ")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    let (cleaned, matched) = accounts.extract_account_from_query(&no_shuffle);
    if let Some(acc) = matched {
        return (cleaned, Some(acc.id));
    }

    (body.to_string(), None)
}

fn strip_tail_suffixes(raw: &str) -> String {
    let mut s = raw.trim().to_string();
    loop {
        let mut changed = false;
        for suf in SERVICE_SUFFIXES {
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

fn strip_all_deezer_phrases(text: &str) -> String {
    let mut s = format!(" {} ", norm_text(text));
    for phrase in [
        " через дизер ",
        " в дизере ",
        " на дизере ",
        " в дизер ",
        " в deezer ",
        " на deezer ",
        " через deezer ",
        " дизера ",
        " дизере ",
        " дизеру ",
        " дизером ",
        " дизер ",
        " deezer ",
    ] {
        s = s.replace(phrase, " ");
    }
    s.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn clean_playlist_query(text: &str) -> String {
    let no_svc = strip_all_deezer_phrases(text);
    let mut s = format!(" {no_svc} ");
    for phrase in [
        " мой плейлист ",
        " плейлист ",
        " вперемешку ",
        " перемешай ",
        " пожалуйста ",
    ] {
        s = s.replace(phrase, " ");
    }
    s.split_whitespace().collect::<Vec<_>>().join(" ")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    fn make_store() -> (AccountStore, String, String, PathBuf) {
        let mut p = std::env::temp_dir();
        p.push(format!(
            "deezer_cmd_test_{}_{}.json",
            std::process::id(),
            rand::random::<u64>()
        ));
        let mut store = AccountStore::load(&p);
        let dima = store
            .upsert_account("arl_dima_001", Some("Дима"), Some(vec!["Димон".into()]), None, true)
            .unwrap();
        let anya = store
            .upsert_account("arl_anya_002", Some("Аня"), Some(vec!["Анюта".into()]), None, false)
            .unwrap();
        (store, dima.id, anya.id, p)
    }

    #[test]
    fn test_switch_account_commands() {
        let (store, _, _, path) = make_store();

        assert_eq!(
            parse_fast_command("переключи аккаунт дизер на Диму", &store),
            Some(FastAction::SwitchAccount {
                account: "диму".into()
            })
        );
        assert_eq!(
            parse_fast_command("Джарвис, переключи дизер на Аню", &store),
            Some(FastAction::SwitchAccount {
                account: "аню".into()
            })
        );
        assert_eq!(
            parse_fast_command("аккаунт дизер Дима", &store),
            Some(FastAction::SwitchAccount {
                account: "дима".into()
            })
        );
        assert_eq!(
            parse_fast_command("выбери аккаунт дизера Аня", &store),
            Some(FastAction::SwitchAccount {
                account: "аня".into()
            })
        );
        assert_eq!(
            parse_fast_command("переключи аккаунт deezer на Дима", &store),
            Some(FastAction::SwitchAccount {
                account: "дима".into()
            })
        );
        assert_eq!(
            parse_fast_command("выбери аккаунт Аня в дизере", &store),
            Some(FastAction::SwitchAccount {
                account: "аня".into()
            })
        );

        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn test_flow_commands_with_moods_and_accounts() {
        let (store, dima_id, anya_id, path) = make_store();

        assert_eq!(
            parse_fast_command("включи флоу", &store),
            Some(FastAction::Flow {
                account: None,
                mood: None
            })
        );
        assert_eq!(
            parse_fast_command("включи flow", &store),
            Some(FastAction::Flow {
                account: None,
                mood: None
            })
        );
        assert_eq!(
            parse_fast_command("включи поток", &store),
            Some(FastAction::Flow {
                account: None,
                mood: None
            })
        );
        assert_eq!(
            parse_fast_command("включи мой флоу", &store),
            Some(FastAction::Flow {
                account: None,
                mood: None
            })
        );
        assert_eq!(
            parse_fast_command("включи мою волну в дизер", &store),
            Some(FastAction::Flow {
                account: None,
                mood: None
            })
        );
        assert_eq!(
            parse_fast_command("включи спокойный флоу", &store),
            Some(FastAction::Flow {
                account: None,
                mood: Some(FlowMood::Chill)
            })
        );
        assert_eq!(
            parse_fast_command("включи флоу для тренировки", &store),
            Some(FastAction::Flow {
                account: None,
                mood: Some(FlowMood::Workout)
            })
        );
        assert_eq!(
            parse_fast_command("включи флоу для Димы", &store),
            Some(FastAction::Flow {
                account: Some(dima_id.clone()),
                mood: None
            })
        );
        assert_eq!(
            parse_fast_command("включи флоу Ани", &store),
            Some(FastAction::Flow {
                account: Some(anya_id.clone()),
                mood: None
            })
        );
        assert_eq!(
            parse_fast_command("включи спокойный флоу для Ани", &store),
            Some(FastAction::Flow {
                account: Some(anya_id),
                mood: Some(FlowMood::Chill)
            })
        );

        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn test_liked_commands() {
        let (store, dima_id, anya_id, path) = make_store();

        assert_eq!(
            parse_fast_command("включи любимые треки в дизер", &store),
            Some(FastAction::Liked {
                account: None,
                shuffle: false
            })
        );
        assert_eq!(
            parse_fast_command("включи мне нравится в дизере", &store),
            Some(FastAction::Liked {
                account: None,
                shuffle: false
            })
        );
        assert_eq!(
            parse_fast_command("включи мои лайки в дизер вперемешку", &store),
            Some(FastAction::Liked {
                account: None,
                shuffle: true
            })
        );
        assert_eq!(
            parse_fast_command("включи любимые в дизер для Ани", &store),
            Some(FastAction::Liked {
                account: Some(anya_id),
                shuffle: false
            })
        );
        assert_eq!(
            parse_fast_command("поставь любимые треки Димы в дизере вперемешку", &store),
            Some(FastAction::Liked {
                account: Some(dima_id),
                shuffle: true
            })
        );

        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn test_playlist_commands() {
        let (store, _, anya_id, path) = make_store();

        assert_eq!(
            parse_fast_command("включи плейлист утренний рок в дизер", &store),
            Some(FastAction::Playlist {
                query: "утренний рок".into(),
                account: None,
                shuffle: false
            })
        );
        assert_eq!(
            parse_fast_command("включи плейлист джаз в дизере вперемешку", &store),
            Some(FastAction::Playlist {
                query: "джаз".into(),
                account: None,
                shuffle: true
            })
        );
        assert_eq!(
            parse_fast_command("включи плейлист дорога для Ани в дизере", &store),
            Some(FastAction::Playlist {
                query: "дорога".into(),
                account: Some(anya_id),
                shuffle: false
            })
        );
        // «для бега» — часть названия плейлиста, а не аккаунт.
        assert_eq!(
            parse_fast_command("включи плейлист музыка для бега в дизер", &store),
            Some(FastAction::Playlist {
                query: "музыка для бега".into(),
                account: None,
                shuffle: false
            })
        );

        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn test_unrelated_and_competing_phrases_return_none() {
        let (store, _, _, path) = make_store();

        let non_matches = [
            "переведи слово поток",
            "какая погода",
            "включи свет",
            "включи свет на кухне",
            "сколько времени",
            "расскажи про поток данных",
            "включи мою волну",
            "включи любимые треки",
            "включи плейлист рок",
            "включи флоу в яндекс музыке",
            "включи поток на ютубе",
            "переключи аккаунт яндекс музыки на Диму",
            "",
            "   ",
        ];

        for phrase in non_matches {
            assert_eq!(
                parse_fast_command(phrase, &store),
                None,
                "Ожидали None для фразы: «{phrase}»"
            );
        }

        let _ = std::fs::remove_file(path);
    }
}
