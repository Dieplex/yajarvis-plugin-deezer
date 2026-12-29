//! Основная реализация `jarvis_plugin_sdk::Plugin` для плагина Deezer (`api: 2`).

use std::path::PathBuf;
use std::sync::Arc;

use jarvis_plugin_sdk::process::{HostLink, Init};
use jarvis_plugin_sdk::{Map, Plugin, Response, Value, json};
use tokio::sync::Mutex;
use tokio::sync::mpsc::UnboundedReceiver;

use crate::accounts::{AccountStore, extract_arl, parse_aliases_str};
use crate::deezer::DeezerClient;
use crate::player::Player;
use crate::types::{FlowMood, PluginSettings, Speaker};
use crate::webui::WebUi;

const MAX_PANEL_MESSAGE_CHARS: usize = 490;

const ARL_HELP_TEXT: &str = "Как получить ARL-токен Deezer:\n\
1. Откройте deezer.com в браузере на ПК и войдите в аккаунт.\n\
2. Нажмите F12 (Инструменты разработчика) → Application (Хранилище) → Cookies → https://www.deezer.com.\n\
3. Найдите cookie с именем arl и скопируйте её длинное значение (Value).\n\
4. Вставьте его в поле «ARL-токен Deezer» или нажмите «Добавить аккаунт» для нескольких профилей.";

/// Состояние интерактивных пошаговых мастеров `panel.action`.
#[derive(Default, Debug)]
pub struct WizardState {
    add_arl: Option<String>,
    manage_account_id: Option<String>,
}

impl WizardState {
    fn reset_add(&mut self) {
        self.add_arl = None;
    }
}

/// Плагин Deezer для YaJarvis (`api: 2`).
pub struct DeezerPlugin {
    player: Player,
    wizard: Arc<Mutex<WizardState>>,
    webui: WebUi,
}

impl DeezerPlugin {
    /// Создаёт экземпляр плагина без блокирующих сетевых вызовов (`init` ограничен 5 с).
    pub fn new(init: Init, host: HostLink) -> (Self, UnboundedReceiver<u64>) {
        let data_dir = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
        let settings = PluginSettings::from_map(&init.settings);
        let (player, ended_rx) = Player::new(data_dir, settings.clone(), host);

        // Если в настройках уже указан ARL — импортируем его в локальный accounts.json без сети.
        let clean_arl = extract_arl(&settings.arl);
        if !clean_arl.is_empty() {
            let store = player.accounts_store();
            if let Ok(mut guard) = store.try_lock() {
                if guard.find_by_arl(&clean_arl).is_none() {
                    let select = guard.is_empty();
                    if let Err(e) = guard.upsert_account(&clean_arl, None, None, None, select) {
                        eprintln!("deezer-плагин: не удалось импортировать ARL из настроек: {e}");
                    }
                }
            } else {
                tokio::spawn(async move {
                    let mut guard = store.lock().await;
                    if guard.find_by_arl(&clean_arl).is_none() {
                        let select = guard.is_empty();
                        if let Err(e) = guard.upsert_account(&clean_arl, None, None, None, select) {
                            eprintln!(
                                "deezer-плагин: не удалось импортировать ARL из настроек: {e}"
                            );
                        }
                    }
                });
            }
        }

        (
            Self {
                player,
                wizard: Arc::new(Mutex::new(WizardState::default())),
                webui: WebUi::new(),
            },
            ended_rx,
        )
    }

    /// Возвращает клон `Player` (используется в `main.rs` для обработчика окончания трека).
    pub fn player(&self) -> Player {
        self.player.clone()
    }
}

/// Строит описание LLM-инструментов плагина в **плоском** формате YaJarvis (`api: 2`).
pub fn build_tools() -> Vec<Value> {
    vec![
        json!({
            "type": "function",
            "name": "deezer_accounts",
            "description": "Показывает список подключённых профилей Deezer или переключает активный аккаунт Deezer по имени или псевдониму.",
            "parameters": {
                "type": "object",
                "properties": {
                    "action": {
                        "type": "string",
                        "enum": ["list", "switch"],
                        "description": "list — перечислить аккаунты, switch — переключить активный аккаунт"
                    },
                    "account": {
                        "type": "string",
                        "description": "Имя, псевдоним, email или ID аккаунта (обязательно для action=switch)"
                    }
                },
                "required": ["action"]
            }
        }),
        json!({
            "type": "function",
            "name": "deezer_flow",
            "description": "Запускает бесконечный персональный поток Deezer Flow с опциональным настроением и выбором профиля.",
            "parameters": {
                "type": "object",
                "properties": {
                    "mood": {
                        "type": "string",
                        "enum": ["default", "workout", "party", "chill", "melancholy", "motivation", "focus"],
                        "description": "Настроение потока Flow (по умолчанию — из настроек плагина)"
                    },
                    "account": {
                        "type": "string",
                        "description": "Имя или псевдоним аккаунта Deezer (необязательно)"
                    }
                }
            }
        }),
    ]
}

fn truncate_panel_message(msg: &str) -> String {
    let trimmed = msg.trim();
    if trimmed.chars().count() <= MAX_PANEL_MESSAGE_CHARS {
        return trimmed.to_string();
    }
    let mut out: String = trimmed
        .chars()
        .take(MAX_PANEL_MESSAGE_CHARS.saturating_sub(1))
        .collect();
    out.push('…');
    out
}

fn panel_message(msg: impl AsRef<str>) -> Value {
    json!({ "message": truncate_panel_message(msg.as_ref()) })
}

fn parse_speaker(params: &Value) -> Option<Speaker> {
    params
        .get("speaker")
        .filter(|v| v.is_object())
        .and_then(|v| serde_json::from_value::<Speaker>(v.clone()).ok())
}

/// Чистая реализация шагов `add-account` (удобна для модульного тестирования без `HostLink`).
async fn handle_add_account_step(
    step: &str,
    value: &str,
    wizard: &Arc<Mutex<WizardState>>,
    accounts: &Arc<Mutex<AccountStore>>,
    deezer: &DeezerClient,
    verify_online: bool,
) -> Value {
    match step {
        "" => {
            wizard.lock().await.reset_add();
            json!({
                "prompt": {
                    "step": "arl",
                    "type": "password",
                    "label": "Вставьте cookie arl из браузера (deezer.com)"
                }
            })
        }
        "arl" => {
            let clean = extract_arl(value);
            if clean.is_empty() {
                return json!({
                    "message": "ARL-токен пустой. Скопируйте значение cookie arl с сайта deezer.com.",
                    "prompt": {
                        "step": "arl",
                        "type": "password",
                        "label": "Вставьте cookie arl из браузера (deezer.com)"
                    }
                });
            }
            let mut w = wizard.lock().await;
            w.add_arl = Some(clean);
            json!({
                "prompt": {
                    "step": "label",
                    "type": "text",
                    "label": "Имя профиля (например: Дима, Аня)"
                }
            })
        }
        "label" => {
            let Some(arl) = wizard.lock().await.add_arl.take() else {
                return panel_message(
                    "Сессия добавления сброшена. Нажмите «Добавить аккаунт» снова.",
                );
            };
            let label = value.trim();
            let saved = {
                let mut store = accounts.lock().await;
                let select = store.is_empty();
                store.upsert_account(&arl, Some(label), None, None, select)
            };

            let acc = match saved {
                Ok(a) => a,
                Err(e) => return panel_message(e),
            };

            let display_name = AccountStore::display_label(&acc);

            if verify_online {
                match deezer.get_user_data(&acc.arl, true).await {
                    Ok(session) => {
                        let mut store = accounts.lock().await;
                        store.update_verified_info(
                            &acc.id,
                            session.user_id,
                            &session.display_name,
                            &session.email,
                            &session.country,
                            session.can_stream_hq,
                            session.can_stream_lossless,
                        );
                        let quality = if session.can_stream_lossless {
                            "FLAC / HiFi"
                        } else if session.can_stream_hq {
                            "MP3 320"
                        } else {
                            "MP3 128"
                        };
                        let who = if !session.display_name.is_empty() {
                            session.display_name
                        } else {
                            format!("UID {}", session.user_id)
                        };
                        return panel_message(format!(
                            "Аккаунт «{display_name}» добавлен и проверен: {who} ({quality}). Псевдонимы и привязку к голосу можно задать в «Управление аккаунтами»."
                        ));
                    }
                    Err(e) => {
                        eprintln!("deezer-плагин: проверка нового аккаунта не удалась: {e}");
                        return panel_message(format!(
                            "Аккаунт «{display_name}» добавлен. Проверить вход сейчас не удалось — попробуйте позже кнопкой «Проверить аккаунт»."
                        ));
                    }
                }
            }

            panel_message(format!(
                "Аккаунт «{display_name}» добавлен. Псевдонимы и привязку к голосу можно задать в «Управление аккаунтами»."
            ))
        }
        _ => panel_message("Неизвестный шаг добавления аккаунта. Начните заново."),
    }
}

/// Чистая реализация шагов `manage-accounts` (без `check`, который передаётся опционально).
async fn handle_manage_accounts_step(
    step: &str,
    value: &str,
    wizard: &Arc<Mutex<WizardState>>,
    accounts: &Arc<Mutex<AccountStore>>,
    deezer: &DeezerClient,
    player: Option<&Player>,
) -> Value {
    match step {
        "" => {
            let options: Vec<Value> = {
                let store = accounts.lock().await;
                if store.is_empty() {
                    return panel_message(
                        "Аккаунты не добавлены. Нажмите «Добавить аккаунт».",
                    );
                }
                let def_id = store.default_account_id().to_string();
                store
                    .accounts()
                    .iter()
                    .take(100)
                    .map(|acc| {
                        let mut title = AccountStore::display_label(acc);
                        let mut tags = Vec::new();
                        if acc.id == def_id {
                            tags.push("основной");
                        }
                        if !acc.voiceprint_id.trim().is_empty() {
                            tags.push("голос");
                        }
                        if !tags.is_empty() {
                            title.push_str(&format!(" ({})", tags.join(", ")));
                        }
                        json!({
                            "value": acc.id,
                            "label": title,
                        })
                    })
                    .collect()
            };

            wizard.lock().await.manage_account_id = None;
            json!({
                "prompt": {
                    "step": "pick",
                    "type": "select",
                    "label": "Выберите аккаунт Deezer",
                    "options": options
                }
            })
        }
        "pick" => {
            let acc_id = value.trim();
            let exists = {
                let store = accounts.lock().await;
                store.find_by_id(acc_id).is_some()
            };
            if !exists {
                return panel_message("Выбранный аккаунт не найден.");
            }
            wizard.lock().await.manage_account_id = Some(acc_id.to_string());
            json!({
                "prompt": {
                    "step": "op",
                    "type": "select",
                    "label": "Действие с аккаунтом",
                    "options": [
                        { "value": "select", "label": "Сделать основным" },
                        { "value": "check", "label": "Проверить вход и подписку" },
                        { "value": "voice", "label": "Привязать ID голоса" },
                        { "value": "unvoice", "label": "Отвязать голос" },
                        { "value": "rename", "label": "Изменить имя профиля" },
                        { "value": "aliases", "label": "Задать псевдонимы" },
                        { "value": "clear-aliases", "label": "Очистить псевдонимы" },
                        { "value": "remove", "label": "Удалить аккаунт" }
                    ]
                }
            })
        }
        "op" => {
            let Some(acc_id) = wizard.lock().await.manage_account_id.clone() else {
                return panel_message(
                    "Аккаунт не выбран. Откройте «Управление аккаунтами» заново.",
                );
            };
            match value.trim() {
                "select" => {
                    if let Some(p) = player {
                        match p.switch_account(&acc_id).await {
                            Ok(msg) | Err(msg) => panel_message(msg),
                        }
                    } else {
                        let res = {
                            let mut store = accounts.lock().await;
                            store.select_default(&acc_id)
                        };
                        match res {
                            Ok(acc) => panel_message(format!(
                                "Аккаунт «{}» сделан основным.",
                                AccountStore::display_label(&acc)
                            )),
                            Err(e) => panel_message(e),
                        }
                    }
                }
                "check" => {
                    if let Some(p) = player {
                        match p.check_account(Some(&acc_id)).await {
                            Ok(msg) | Err(msg) => panel_message(msg),
                        }
                    } else {
                        panel_message("Проверка аккаунта недоступна в автономном режиме.")
                    }
                }
                "remove" => {
                    let res = {
                        let mut store = accounts.lock().await;
                        store.remove_account(&acc_id)
                    };
                    match res {
                        Ok((removed, was_playing)) => {
                            if was_playing && let Some(p) = player {
                                p.shutdown().await;
                            }
                            deezer.invalidate_session(&removed.arl).await;
                            wizard.lock().await.manage_account_id = None;
                            panel_message(format!(
                                "Аккаунт «{}» удалён.",
                                AccountStore::display_label(&removed)
                            ))
                        }
                        Err(e) => panel_message(e),
                    }
                }
                "voice" => json!({
                    "prompt": {
                        "step": "voice_val",
                        "type": "text",
                        "label": "ID голоса из «Узнавания по голосу» (или «-» для отвязки)"
                    }
                }),
                "unvoice" => {
                    wizard.lock().await.manage_account_id = None;
                    let res = {
                        let mut store = accounts.lock().await;
                        store.update_account(&acc_id, None, None, Some(""), None)
                    };
                    match res {
                        Ok(acc) => panel_message(format!(
                            "Привязка к голосу для «{}» снята.",
                            AccountStore::display_label(&acc)
                        )),
                        Err(e) => panel_message(e),
                    }
                }
                "rename" => json!({
                    "prompt": {
                        "step": "rename_val",
                        "type": "text",
                        "label": "Новое имя профиля"
                    }
                }),
                "aliases" => json!({
                    "prompt": {
                        "step": "aliases_val",
                        "type": "text",
                        "label": "Псевдонимы через запятую (или «-» для очистки)"
                    }
                }),
                "clear-aliases" => {
                    wizard.lock().await.manage_account_id = None;
                    let res = {
                        let mut store = accounts.lock().await;
                        store.update_account(&acc_id, None, Some(Vec::new()), None, None)
                    };
                    match res {
                        Ok(acc) => panel_message(format!(
                            "Псевдонимы аккаунта «{}» очищены.",
                            AccountStore::display_label(&acc)
                        )),
                        Err(e) => panel_message(e),
                    }
                }
                _ => panel_message("Неизвестное действие с аккаунтом."),
            }
        }
        "voice_val" => {
            let Some(acc_id) = wizard.lock().await.manage_account_id.take() else {
                return panel_message(
                    "Аккаунт не выбран. Откройте «Управление аккаунтами» заново.",
                );
            };
            let raw_vp = value.trim();
            let vp = if raw_vp == "-" { "" } else { raw_vp };
            let res = {
                let mut store = accounts.lock().await;
                store.update_account(&acc_id, None, None, Some(vp), None)
            };
            match res {
                Ok(acc) => {
                    let name = AccountStore::display_label(&acc);
                    if vp.is_empty() {
                        panel_message(format!("Привязка к голосу для «{name}» снята."))
                    } else {
                        panel_message(format!(
                            "Для аккаунта «{name}» установлен ID голоса «{vp}»."
                        ))
                    }
                }
                Err(e) => panel_message(e),
            }
        }
        "rename_val" => {
            let Some(acc_id) = wizard.lock().await.manage_account_id.take() else {
                return panel_message(
                    "Аккаунт не выбран. Откройте «Управление аккаунтами» заново.",
                );
            };
            let new_label = value.trim();
            let res = {
                let mut store = accounts.lock().await;
                store.update_account(&acc_id, Some(new_label), None, None, None)
            };
            match res {
                Ok(acc) => panel_message(format!(
                    "Имя профиля обновлено: «{}».",
                    AccountStore::display_label(&acc)
                )),
                Err(e) => panel_message(e),
            }
        }
        "aliases_val" => {
            let Some(acc_id) = wizard.lock().await.manage_account_id.take() else {
                return panel_message(
                    "Аккаунт не выбран. Откройте «Управление аккаунтами» заново.",
                );
            };
            let trimmed_aliases = value.trim();
            let aliases = if trimmed_aliases == "-" {
                Vec::new()
            } else {
                parse_aliases_str(trimmed_aliases)
            };
            let res = {
                let mut store = accounts.lock().await;
                store.update_account(&acc_id, None, Some(aliases), None, None)
            };
            match res {
                Ok(acc) => {
                    let name = AccountStore::display_label(&acc);
                    if acc.aliases.is_empty() {
                        panel_message(format!("Псевдонимы аккаунта «{name}» очищены."))
                    } else {
                        panel_message(format!(
                            "Псевдонимы аккаунта «{name}»: {}.",
                            acc.aliases.join(", ")
                        ))
                    }
                }
                Err(e) => panel_message(e),
            }
        }
        _ => panel_message("Неизвестный шаг управления аккаунтами. Начните заново."),
    }
}

impl Plugin for DeezerPlugin {
    fn tools(&self) -> Vec<Value> {
        build_tools()
    }

    fn configure(&self, settings: Map<String, Value>) {
        let player = self.player.clone();
        let parsed = PluginSettings::from_map(&settings);
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                player.apply_settings(parsed).await;
            });
        }
    }

    fn stop(&self) {
        let player = self.player.clone();
        let webui = self.webui.clone();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                webui.stop().await;
                player.shutdown().await;
            });
        }
    }

    fn request(&self, method: &str, params: Value) -> Response<'_> {
        let method = method.to_owned();
        let player = self.player.clone();
        let wizard = self.wizard.clone();
        let webui = self.webui.clone();

        Box::pin(async move {
            match method.as_str() {
                "music" => {
                    let op = params["op"].as_str().unwrap_or("");
                    let args = &params["args"];
                    player.handle_music(op, args).await
                }
                "volume" => {
                    if let Some(v) = params["v"].as_f64() {
                        player.set_volume(v as f32);
                    }
                    Ok(Value::Null)
                }
                "command" => {
                    let text = params
                        .as_str()
                        .or_else(|| params["text"].as_str())
                        .unwrap_or("");
                    let speaker = parse_speaker(&params);
                    match player.handle_fast_command(text, speaker.as_ref()).await {
                        Some(ans) => Ok(json!(ans)),
                        None => Ok(Value::Null),
                    }
                }
                "tool" => {
                    let name = params["name"].as_str().unwrap_or("");
                    let args = &params["arguments"];
                    let speaker = parse_speaker(&params);

                    match name {
                        "deezer_accounts" => {
                            let action = args["action"].as_str().unwrap_or("list").trim();
                            match action {
                                "list" => Ok(json!(player.list_accounts_summary().await)),
                                "switch" => {
                                    let account = args["account"].as_str().unwrap_or("").trim();
                                    if account.is_empty() {
                                        return Ok(json!(
                                            "Укажите имя или псевдоним аккаунта Deezer, на который нужно переключиться."
                                        ));
                                    }
                                    player.switch_account(account).await.map(|msg| json!(msg))
                                }
                                _ => Err(format!(
                                    "Неизвестное действие для аккаунтов Deezer: {action}"
                                )),
                            }
                        }
                        "deezer_flow" => {
                            let mood = args["mood"]
                                .as_str()
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                                .map(FlowMood::from_str_opt);
                            let account = args["account"]
                                .as_str()
                                .map(str::trim)
                                .filter(|s| !s.is_empty());
                            player
                                .start_flow_for_account(account, mood, speaker.as_ref())
                                .await
                                .map(|msg| json!(msg))
                        }
                        _ => Err(format!("Неизвестный инструмент: {name}")),
                    }
                }
                "panel.action" => {
                    let action = params["action"].as_str().unwrap_or("").trim();
                    let step = params["step"].as_str().unwrap_or("").trim();
                    let value = params["value"].as_str().unwrap_or("");

                    match action {
                        "accounts-web" => match webui.ensure_started(player.clone()).await {
                            Ok(url) => Ok(panel_message(format!(
                                "Откройте в браузере: {url} — там можно добавлять профили, включать Flow, проверять вход и привязывать голоса (страница закроется сама через час бездействия)."
                            ))),
                            Err(e) => Ok(panel_message(format!(
                                "Не удалось запустить страницу управления аккаунтами: {e}"
                            ))),
                        },
                        "arl-help" => Ok(panel_message(ARL_HELP_TEXT)),
                        "check" => match player.check_account(None).await {
                            Ok(msg) | Err(msg) => Ok(panel_message(msg)),
                        },
                        "flow" => match player.start_flow_for_account(None, None, None).await {
                            Ok(msg) | Err(msg) => Ok(panel_message(msg)),
                        },
                        "add-account" => {
                            let accounts = player.accounts_store();
                            let resp = handle_add_account_step(
                                step,
                                value,
                                &wizard,
                                &accounts,
                                player.deezer(),
                                true,
                            )
                            .await;
                            Ok(resp)
                        }
                        "manage-accounts" => {
                            let accounts = player.accounts_store();
                            let resp = handle_manage_accounts_step(
                                step,
                                value,
                                &wizard,
                                &accounts,
                                player.deezer(),
                                Some(&player),
                            )
                            .await;
                            Ok(resp)
                        }
                        _ => Ok(panel_message(format!("Неизвестное действие: {action}"))),
                    }
                }
                _ => Ok(Value::Null),
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;
    use std::time::{SystemTime, UNIX_EPOCH};

    const CORE_TOOLS: &[&str] = &[
        "smart_home",
        "play_music",
        "music_control",
        "alice_command",
        "recall_conversation",
        "edit_memory",
        "switch_profile",
        "review_current_wake",
        "not_for_me",
        "home_assistant",
        "xiaomi_home",
        "smart_life",
    ];

    fn temp_accounts_path(tag: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!(
            "deezer_plugin_test_{tag}_{}_{nanos}.json",
            std::process::id()
        ))
    }

    #[test]
    fn tools_use_flat_schema_and_non_reserved_names() {
        let tools = build_tools();
        assert_eq!(tools.len(), 2);

        let reserved: HashSet<&str> = CORE_TOOLS.iter().copied().collect();
        let mut names = HashSet::new();

        for tool in &tools {
            assert_eq!(tool["type"], "function");
            assert!(
                tool.get("function").is_none(),
                "tool must use flat format without nested `function` key"
            );
            let name = tool["name"].as_str().expect("tool must have string name");
            assert!(!name.is_empty());
            assert!(
                !reserved.contains(name),
                "tool name {name} collides with CORE_TOOLS"
            );
            assert!(names.insert(name.to_string()));
            assert!(
                tool["description"]
                    .as_str()
                    .map(|s| !s.is_empty())
                    .unwrap_or(false)
            );
            assert!(
                tool["parameters"].is_object(),
                "tool parameters must be a JSON object"
            );
            assert_eq!(tool["parameters"]["type"], "object");
        }

        assert!(names.contains("deezer_accounts"));
        assert!(names.contains("deezer_flow"));
    }

    #[test]
    fn arl_help_message_fits_panel_limit() {
        let res = panel_message(ARL_HELP_TEXT);
        let msg = res["message"].as_str().unwrap();
        assert!(msg.contains("deezer.com"));
        assert!(msg.contains("arl"));
        assert!(msg.chars().count() <= 500);
    }

    #[tokio::test]
    async fn add_account_wizard_steps_save_account() {
        let path = temp_accounts_path("add_wizard");
        let wizard = Arc::new(Mutex::new(WizardState::default()));
        let accounts = Arc::new(Mutex::new(AccountStore::load(&path)));
        let deezer = DeezerClient::new();

        // Step 0 -> prompt for arl
        let r0 = handle_add_account_step("", "", &wizard, &accounts, &deezer, false).await;
        assert_eq!(r0["prompt"]["step"], "arl");
        assert_eq!(r0["prompt"]["type"], "password");

        // Empty ARL rejected with re-prompt
        let r_bad = handle_add_account_step("arl", "   ", &wizard, &accounts, &deezer, false).await;
        assert!(r_bad["message"].is_string());
        assert_eq!(r_bad["prompt"]["step"], "arl");

        // Valid ARL (even in Cookie format) -> prompt for label
        let r1 = handle_add_account_step(
            "arl",
            "Cookie: sid=abc; arl=test_token_12345; lang=ru",
            &wizard,
            &accounts,
            &deezer,
            false,
        )
        .await;
        assert_eq!(r1["prompt"]["step"], "label");
        assert_eq!(r1["prompt"]["type"], "text");

        // Label -> saved to AccountStore immediately (2-step wizard, no empty-input traps)
        let r2 = handle_add_account_step("label", "Дима", &wizard, &accounts, &deezer, false).await;
        let msg = r2["message"].as_str().unwrap();
        assert!(msg.contains("Дима"));
        assert!(msg.contains("добавлен"));

        let store = accounts.lock().await;
        assert_eq!(store.len(), 1);
        let acc = store.default_account().unwrap();
        assert_eq!(acc.arl, "test_token_12345");
        assert_eq!(acc.label, "Дима");
        assert!(acc.aliases.is_empty());
        assert!(acc.voiceprint_id.is_empty());

        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test]
    async fn manage_accounts_wizard_handles_empty_and_rename() {
        let path = temp_accounts_path("manage_wizard");
        let wizard = Arc::new(Mutex::new(WizardState::default()));
        let accounts = Arc::new(Mutex::new(AccountStore::load(&path)));
        let deezer = DeezerClient::new();

        // Empty store returns helpful message
        let empty = handle_manage_accounts_step("", "", &wizard, &accounts, &deezer, None).await;
        assert!(empty["message"].as_str().unwrap().contains("Добавить аккаунт"));

        // Add one account and open manage-accounts
        let acc_id = {
            let mut store = accounts.lock().await;
            store
                .upsert_account("token_abc", Some("Аня"), None, Some("vp_anya"), true)
                .unwrap()
                .id
        };

        let pick = handle_manage_accounts_step("", "", &wizard, &accounts, &deezer, None).await;
        assert_eq!(pick["prompt"]["step"], "pick");
        assert_eq!(pick["prompt"]["type"], "select");
        let opts = pick["prompt"]["options"].as_array().unwrap();
        assert_eq!(opts.len(), 1);
        assert_eq!(opts[0]["value"], acc_id);
        assert!(opts[0]["label"].as_str().unwrap().contains("основной"));
        assert!(opts[0]["label"].as_str().unwrap().contains("голос"));

        let op = handle_manage_accounts_step("pick", &acc_id, &wizard, &accounts, &deezer, None)
            .await;
        assert_eq!(op["prompt"]["step"], "op");
        assert_eq!(op["prompt"]["options"].as_array().unwrap().len(), 8);

        let rename_prompt =
            handle_manage_accounts_step("op", "rename", &wizard, &accounts, &deezer, None).await;
        assert_eq!(rename_prompt["prompt"]["step"], "rename_val");

        let renamed = handle_manage_accounts_step(
            "rename_val",
            "Анна",
            &wizard,
            &accounts,
            &deezer,
            None,
        )
        .await;
        assert!(renamed["message"].as_str().unwrap().contains("Анна"));
        assert_eq!(accounts.lock().await.default_account().unwrap().label, "Анна");

        let _ = std::fs::remove_file(&path);
    }
}
