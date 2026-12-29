//! Локальный LAN-веб-интерфейс управления аккаунтами Deezer (`http://<ip колонки>:8897`).
//!
//! Запускается по запросу, принимает подключения только из локальной сети,
//! автоматически закрывается после `OPEN_FOR` бездействия и никогда не отдаёт raw `arl`.

use std::net::{IpAddr, Ipv4Addr, UdpSocket};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex, Semaphore, watch};
use tokio::task::JoinHandle;

use crate::accounts::{AccountStore, parse_aliases};
use crate::player::Player;

pub const PORT: u16 = 8897;
pub const FALLBACK_PORT: u16 = 8896;

/// Время жизни веб-сервера после последнего обращения.
pub const OPEN_FOR: Duration = Duration::from_secs(60 * 60);

const MAX_HEAD: usize = 8 * 1024;
const MAX_BODY: usize = 16 * 1024;
const IO_TIMEOUT: Duration = Duration::from_secs(10);
const HANDLE_TIMEOUT: Duration = Duration::from_secs(40);
const MAX_CONNS: usize = 16;

struct ServerHandle {
    port: u16,
    last_activity: Arc<StdMutex<Instant>>,
    shutdown_tx: watch::Sender<bool>,
    task: JoinHandle<()>,
}

/// Управляемый локальный HTTP-сервер страницы аккаунтов Deezer.
#[derive(Clone, Default)]
pub struct WebUi {
    inner: Arc<Mutex<Option<ServerHandle>>>,
}

impl WebUi {
    pub fn new() -> Self {
        Self::default()
    }

    /// Запускает сервер (если ещё не запущен) или продлевает его таймер бездействия.
    /// Возвращает URL вида `http://<lan_ip>:<port>`.
    pub async fn ensure_started(&self, player: Player) -> Result<String, String> {
        let mut guard = self.inner.lock().await;
        if let Some(handle) = guard.as_ref() {
            if !handle.task.is_finished() {
                if let Ok(mut last) = handle.last_activity.lock() {
                    *last = Instant::now();
                }
                return Ok(format!("http://{}:{}", detect_lan_ip(), handle.port));
            }
            *guard = None;
        }

        let (listener, port) = bind_listener().await?;
        let last_activity = Arc::new(StdMutex::new(Instant::now()));
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        let task = tokio::spawn(accept_loop(
            listener,
            player,
            Arc::clone(&last_activity),
            shutdown_rx,
        ));

        *guard = Some(ServerHandle {
            port,
            last_activity,
            shutdown_tx,
            task,
        });

        Ok(format!("http://{}:{}", detect_lan_ip(), port))
    }

    /// Останавливает фоновый веб-сервер, если он запущен.
    pub async fn stop(&self) {
        let handle = self.inner.lock().await.take();
        if let Some(h) = handle {
            let _ = h.shutdown_tx.send(true);
            h.task.abort();
        }
    }
}

async fn bind_listener() -> Result<(TcpListener, u16), String> {
    match TcpListener::bind((Ipv4Addr::UNSPECIFIED, PORT)).await {
        Ok(l) => Ok((l, PORT)),
        Err(err1) => match TcpListener::bind((Ipv4Addr::UNSPECIFIED, FALLBACK_PORT)).await {
            Ok(l) => Ok((l, FALLBACK_PORT)),
            Err(err2) => Err(format!(
                "Не удалось открыть веб-интерфейс на портах {PORT} ({err1}) и {FALLBACK_PORT} ({err2})"
            )),
        },
    }
}

/// Определяет локальный IP-адрес колонки через UDP-сокет (без отправки пакетов).
fn detect_lan_ip() -> String {
    if let Ok(sock) = UdpSocket::bind("0.0.0.0:0")
        && sock.connect("8.8.8.8:80").is_ok()
        && let Ok(addr) = sock.local_addr()
    {
        let ip = addr.ip();
        if !ip.is_unspecified() && !ip.is_loopback() {
            return ip.to_string();
        }
    }
    "<ip колонки>".to_string()
}

/// Клиент из домашней сети: частный, loopback или link-local адрес (включая IPv4-mapped IPv6).
pub fn is_lan(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(a) => a.is_private() || a.is_loopback() || a.is_link_local(),
        IpAddr::V6(a) => {
            if let Some(v4) = a.to_ipv4_mapped() {
                return is_lan(IpAddr::V4(v4));
            }
            let first = a.segments()[0];
            a.is_loopback() || (first & 0xfe00) == 0xfc00 || (first & 0xffc0) == 0xfe80
        }
    }
}

async fn accept_loop(
    listener: TcpListener,
    player: Player,
    last_activity: Arc<StdMutex<Instant>>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let sem = Arc::new(Semaphore::new(MAX_CONNS));

    loop {
        let deadline = {
            let last = last_activity
                .lock()
                .map(|g| *g)
                .unwrap_or_else(|_| Instant::now());
            tokio::time::Instant::from_std(last + OPEN_FOR)
        };

        tokio::select! {
            changed = shutdown_rx.changed() => {
                if changed.is_err() || *shutdown_rx.borrow() {
                    break;
                }
            }
            _ = tokio::time::sleep_until(deadline) => {
                let elapsed = last_activity
                    .lock()
                    .map(|g| g.elapsed())
                    .unwrap_or(OPEN_FOR);
                if elapsed >= OPEN_FOR {
                    break;
                }
            }
            accept_res = listener.accept() => {
                let Ok((stream, peer)) = accept_res else {
                    continue;
                };
                let Ok(permit) = Arc::clone(&sem).try_acquire_owned() else {
                    drop(stream);
                    continue;
                };
                let player_clone = player.clone();
                let activity_clone = Arc::clone(&last_activity);
                tokio::spawn(async move {
                    let _permit = permit;
                    handle_connection(stream, peer.ip(), player_clone, activity_clone).await;
                });
            }
        }
    }
}

// -----------------------------------------------------------------------------
// Минимальный HTTP/1.1 парсер и обработчик соединений
// -----------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HttpRequest {
    pub method: String,
    pub path: String,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl HttpRequest {
    pub fn header(&self, name: &str) -> Option<&str> {
        let needle = name.to_ascii_lowercase();
        self.headers
            .iter()
            .find(|(k, _)| k == &needle)
            .map(|(_, v)| v.as_str())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ParseError {
    Incomplete,
    BadRequest,
    HeaderTooLarge,
    BodyTooLarge,
}

fn find_header_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n")
}

/// Разбирает HTTP/1.1 запрос из буфера с проверкой лимитов `MAX_HEAD` и `MAX_BODY`.
pub fn parse_http_request(buf: &[u8]) -> Result<HttpRequest, ParseError> {
    let Some(head_end) = find_header_end(buf) else {
        return if buf.len() > MAX_HEAD {
            Err(ParseError::HeaderTooLarge)
        } else {
            Err(ParseError::Incomplete)
        };
    };

    if head_end > MAX_HEAD {
        return Err(ParseError::HeaderTooLarge);
    }

    let head_str = std::str::from_utf8(&buf[..head_end]).map_err(|_| ParseError::BadRequest)?;
    let mut lines = head_str.split("\r\n");
    let req_line = lines.next().ok_or(ParseError::BadRequest)?;
    let mut parts = req_line.split_whitespace();
    let method = parts.next().ok_or(ParseError::BadRequest)?;
    let target = parts.next().ok_or(ParseError::BadRequest)?;
    let version = parts.next().ok_or(ParseError::BadRequest)?;
    if !version.starts_with("HTTP/1.") {
        return Err(ParseError::BadRequest);
    }

    let path = target.split('?').next().unwrap_or(target).to_string();

    let mut headers = Vec::new();
    let mut content_length: usize = 0;

    for line in lines {
        if line.is_empty() {
            continue;
        }
        let Some((name, val)) = line.split_once(':') else {
            return Err(ParseError::BadRequest);
        };
        let key = name.trim().to_ascii_lowercase();
        let value = val.trim().to_string();
        if key == "content-length" {
            content_length = value
                .parse::<usize>()
                .map_err(|_| ParseError::BadRequest)?;
            if content_length > MAX_BODY {
                return Err(ParseError::BodyTooLarge);
            }
        }
        headers.push((key, value));
    }

    let body_slice = &buf[head_end + 4..];
    if content_length > 0 {
        if body_slice.len() < content_length {
            return Err(ParseError::Incomplete);
        }
        Ok(HttpRequest {
            method: method.to_ascii_uppercase(),
            path,
            headers,
            body: body_slice[..content_length].to_vec(),
        })
    } else {
        if body_slice.len() > MAX_BODY {
            return Err(ParseError::BodyTooLarge);
        }
        Ok(HttpRequest {
            method: method.to_ascii_uppercase(),
            path,
            headers,
            body: Vec::new(),
        })
    }
}

async fn read_http_request(stream: &mut TcpStream) -> Result<HttpRequest, ParseError> {
    let mut buf = Vec::with_capacity(2048);
    let mut chunk = [0u8; 2048];
    let limit = MAX_HEAD + 4 + MAX_BODY;

    loop {
        match parse_http_request(&buf) {
            Ok(req) => return Ok(req),
            Err(ParseError::Incomplete) => {}
            Err(err) => return Err(err),
        }

        if buf.len() >= limit {
            return Err(ParseError::BodyTooLarge);
        }

        let n = match tokio::time::timeout(IO_TIMEOUT, stream.read(&mut chunk)).await {
            Ok(Ok(0)) => return Err(ParseError::BadRequest),
            Ok(Ok(n)) => n,
            Ok(Err(_)) | Err(_) => return Err(ParseError::BadRequest),
        };
        buf.extend_from_slice(&chunk[..n]);
    }
}

struct HttpResponse {
    status: u16,
    reason: &'static str,
    content_type: &'static str,
    body: Vec<u8>,
}

impl HttpResponse {
    fn html(body: &str) -> Self {
        Self {
            status: 200,
            reason: "OK",
            content_type: "text/html; charset=utf-8",
            body: body.as_bytes().to_vec(),
        }
    }

    fn json(status: u16, reason: &'static str, val: Value) -> Self {
        Self {
            status,
            reason,
            content_type: "application/json; charset=utf-8",
            body: serde_json::to_vec(&val).unwrap_or_else(|_| b"{}".to_vec()),
        }
    }

    fn text(status: u16, reason: &'static str, body: &str) -> Self {
        Self {
            status,
            reason,
            content_type: "text/plain; charset=utf-8",
            body: body.as_bytes().to_vec(),
        }
    }
}

async fn write_http_response(stream: &mut TcpStream, resp: &HttpResponse) {
    let head = format!(
        "HTTP/1.1 {} {}\r\n\
         Content-Type: {}\r\n\
         Content-Length: {}\r\n\
         Cache-Control: no-store\r\n\
         X-Content-Type-Options: nosniff\r\n\
         Connection: close\r\n\r\n",
        resp.status,
        resp.reason,
        resp.content_type,
        resp.body.len()
    );
    let _ = tokio::time::timeout(IO_TIMEOUT, async {
        let _ = stream.write_all(head.as_bytes()).await;
        let _ = stream.write_all(&resp.body).await;
        let _ = stream.flush().await;
    })
    .await;
}

async fn handle_connection(
    mut stream: TcpStream,
    peer_ip: IpAddr,
    player: Player,
    last_activity: Arc<StdMutex<Instant>>,
) {
    if !is_lan(peer_ip) {
        let resp = HttpResponse::text(
            403,
            "Forbidden",
            "403 Forbidden: доступ разрешён только из локальной сети",
        );
        write_http_response(&mut stream, &resp).await;
        return;
    }

    if let Ok(mut last) = last_activity.lock() {
        *last = Instant::now();
    }

    let req = match read_http_request(&mut stream).await {
        Ok(r) => r,
        Err(ParseError::HeaderTooLarge) => {
            write_http_response(
                &mut stream,
                &HttpResponse::text(431, "Request Header Fields Too Large", "Headers too large"),
            )
            .await;
            return;
        }
        Err(ParseError::BodyTooLarge) => {
            write_http_response(
                &mut stream,
                &HttpResponse::text(413, "Payload Too Large", "Body too large"),
            )
            .await;
            return;
        }
        Err(_) => {
            write_http_response(
                &mut stream,
                &HttpResponse::text(400, "Bad Request", "Bad Request"),
            )
            .await;
            return;
        }
    };

    let resp = match tokio::time::timeout(HANDLE_TIMEOUT, route_request(req, &player)).await {
        Ok(r) => r,
        Err(_) => HttpResponse::json(
            504,
            "Gateway Timeout",
            json!({ "ok": false, "error": "Превышено время ожидания ответа от Deezer." }),
        ),
    };

    write_http_response(&mut stream, &resp).await;
}

// -----------------------------------------------------------------------------
// Маршрутизация HTTP API
// -----------------------------------------------------------------------------

async fn accounts_payload(player: &Player) -> (Value, String, String) {
    let is_playing = player
        .remote_state()
        .await
        .get("playing")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let store_arc = player.accounts_store();
    let store = store_arc.lock().await;
    let list = store.public_list(is_playing);
    let active_id = store.default_account_id().to_string();
    let playback_id = store.playback_account_id().to_string();
    (json!(list), active_id, playback_id)
}

async fn ok_api(player: &Player, message: String) -> HttpResponse {
    let (accounts, active_id, playback_id) = accounts_payload(player).await;
    HttpResponse::json(
        200,
        "OK",
        json!({
            "ok": true,
            "message": message,
            "accounts": accounts,
            "active_id": active_id,
            "playback_id": playback_id,
        }),
    )
}

fn err_api(status: u16, reason: &'static str, error: impl Into<String>) -> HttpResponse {
    HttpResponse::json(
        status,
        reason,
        json!({
            "ok": false,
            "error": error.into(),
        }),
    )
}

fn parse_json_body(body: &[u8]) -> Result<Value, HttpResponse> {
    serde_json::from_slice::<Value>(body)
        .map_err(|_| err_api(400, "Bad Request", "Некорректный JSON в теле запроса."))
}

fn opt_str_field(obj: &serde_json::Map<String, Value>, key: &str) -> Option<String> {
    obj.get(key).and_then(|v| match v {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    })
}

async fn route_request(req: HttpRequest, player: &Player) -> HttpResponse {
    match (req.method.as_str(), req.path.as_str()) {
        ("GET", "/") => HttpResponse::html(INDEX_HTML),
        ("GET", "/api/accounts") => {
            let (accounts, active_id, playback_id) = accounts_payload(player).await;
            HttpResponse::json(
                200,
                "OK",
                json!({
                    "accounts": accounts,
                    "active_id": active_id,
                    "playback_id": playback_id,
                }),
            )
        }
        ("POST", "/api/accounts/add") => handle_add(req.body, player).await,
        ("POST", "/api/accounts/select") => handle_select(req.body, player).await,
        ("POST", "/api/accounts/update") => handle_update(req.body, player).await,
        ("POST", "/api/accounts/check") => handle_check(req.body, player).await,
        ("POST", "/api/accounts/flow") => handle_flow(req.body, player).await,
        ("POST", "/api/accounts/remove") => handle_remove(req.body, player).await,
        _ => {
            if req.path.starts_with("/api/") {
                err_api(404, "Not Found", "Маршрут не найден.")
            } else {
                HttpResponse::text(404, "Not Found", "404 Not Found")
            }
        }
    }
}

async fn handle_add(body: Vec<u8>, player: &Player) -> HttpResponse {
    let val = match parse_json_body(&body) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let Some(obj) = val.as_object() else {
        return err_api(400, "Bad Request", "Ожидался JSON-объект.");
    };

    let arl = opt_str_field(obj, "arl").unwrap_or_default();
    let label = opt_str_field(obj, "label").filter(|s| !s.trim().is_empty());
    let aliases = obj.get("aliases").map(parse_aliases).filter(|v| !v.is_empty());
    let voiceprint_id = opt_str_field(obj, "voiceprint_id").filter(|s| !s.trim().is_empty());

    let acc = {
        let store_arc = player.accounts_store();
        let mut store = store_arc.lock().await;
        match store.upsert_account(
            &arl,
            label.as_deref(),
            aliases,
            voiceprint_id.as_deref(),
            false,
        ) {
            Ok(acc) => acc,
            Err(e) => return err_api(400, "Bad Request", e),
        }
    };

    let msg = match player.deezer().get_user_data(&acc.arl, true).await {
        Ok(sess) => {
            let store_arc = player.accounts_store();
            let mut store = store_arc.lock().await;
            store.update_verified_info(
                &acc.id,
                sess.user_id,
                &sess.display_name,
                &sess.email,
                &sess.country,
                sess.can_stream_hq,
                sess.can_stream_lossless,
            );
            let who = if !sess.display_name.is_empty() && !sess.email.is_empty() {
                format!("{} ({})", sess.display_name, sess.email)
            } else if !sess.display_name.is_empty() {
                sess.display_name
            } else if !sess.email.is_empty() {
                sess.email
            } else {
                format!("UID {}", sess.user_id)
            };
            let quality = if sess.can_stream_lossless {
                "FLAC / HiFi"
            } else if sess.can_stream_hq {
                "MP3 320"
            } else {
                "MP3 128"
            };
            format!("Deezer подключён: {who} ({quality}).")
        }
        Err(err) => format!("Аккаунт сохранён, но не удалось проверить онлайн: {err}"),
    };

    ok_api(player, msg).await
}

async fn handle_select(body: Vec<u8>, player: &Player) -> HttpResponse {
    let val = match parse_json_body(&body) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let id = val
        .as_object()
        .and_then(|o| opt_str_field(o, "id"))
        .unwrap_or_default();
    if id.trim().is_empty() {
        return err_api(400, "Bad Request", "Не указан ID аккаунта.");
    }

    match player.switch_account(&id).await {
        Ok(msg) => ok_api(player, msg).await,
        Err(e) => err_api(400, "Bad Request", e),
    }
}

async fn handle_update(body: Vec<u8>, player: &Player) -> HttpResponse {
    let val = match parse_json_body(&body) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let Some(obj) = val.as_object() else {
        return err_api(400, "Bad Request", "Ожидался JSON-объект.");
    };

    let id = opt_str_field(obj, "id").unwrap_or_default();
    if id.trim().is_empty() {
        return err_api(400, "Bad Request", "Не указан ID аккаунта.");
    }

    let label = opt_str_field(obj, "label");
    let aliases = obj.get("aliases").map(parse_aliases);
    let voiceprint_id = opt_str_field(obj, "voiceprint_id");

    let updated = {
        let store_arc = player.accounts_store();
        let mut store = store_arc.lock().await;
        match store.update_account(
            &id,
            label.as_deref(),
            aliases,
            voiceprint_id.as_deref(),
            None,
        ) {
            Ok(acc) => acc,
            Err(e) => return err_api(400, "Bad Request", e),
        }
    };

    let name = AccountStore::display_label(&updated);
    ok_api(player, format!("Настройки профиля «{name}» сохранены.")).await
}

async fn handle_check(body: Vec<u8>, player: &Player) -> HttpResponse {
    let val = match parse_json_body(&body) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let id = val
        .as_object()
        .and_then(|o| opt_str_field(o, "id"))
        .unwrap_or_default();
    if id.trim().is_empty() {
        return err_api(400, "Bad Request", "Не указан ID аккаунта.");
    }

    match player.check_account(Some(&id)).await {
        Ok(msg) => ok_api(player, msg).await,
        Err(e) => err_api(400, "Bad Request", e),
    }
}

async fn handle_flow(body: Vec<u8>, player: &Player) -> HttpResponse {
    let val = match parse_json_body(&body) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let id = val
        .as_object()
        .and_then(|o| opt_str_field(o, "id"))
        .unwrap_or_default();
    if id.trim().is_empty() {
        return err_api(400, "Bad Request", "Не указан ID аккаунта.");
    }

    match player.start_flow_for_account(Some(&id), None, None).await {
        Ok(msg) => ok_api(player, msg).await,
        Err(e) => err_api(400, "Bad Request", e),
    }
}

async fn handle_remove(body: Vec<u8>, player: &Player) -> HttpResponse {
    let val = match parse_json_body(&body) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let id = val
        .as_object()
        .and_then(|o| opt_str_field(o, "id"))
        .unwrap_or_default();
    if id.trim().is_empty() {
        return err_api(400, "Bad Request", "Не указан ID аккаунта.");
    }

    let (removed, was_playing) = {
        let store_arc = player.accounts_store();
        let mut store = store_arc.lock().await;
        match store.remove_account(&id) {
            Ok(v) => v,
            Err(e) => return err_api(400, "Bad Request", e),
        }
    };

    player.deezer().invalidate_session(&removed.arl).await;
    if was_playing {
        player.shutdown().await;
    }

    let name = AccountStore::display_label(&removed);
    ok_api(player, format!("Аккаунт «{name}» удалён.")).await
}

// -----------------------------------------------------------------------------
// Встроенная веб-страница (YaJarvis dark theme)
// -----------------------------------------------------------------------------

pub const INDEX_HTML: &str = r##"<!doctype html>
<html lang="ru">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Deezer — аккаунты | YaJarvis</title>
  <style>
    :root {
      --bg: #141418;
      --surface: #1a1a22;
      --surface-2: #22222c;
      --input: #111116;
      --border: #2b2b36;
      --text: #f3f4f6;
      --muted: #9ca3af;
      --accent: #ff802b;
      --accent-hover: #ff944d;
      --danger: #f87171;
      --danger-hover: #fca5a5;
      --ok: #34d399;
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      padding: 24px 16px 56px;
      background: var(--bg);
      color: var(--text);
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Inter, sans-serif;
      font-size: 14px;
      line-height: 1.45;
    }
    .wrap {
      max-width: 680px;
      margin: 0 auto;
    }
    header {
      margin-bottom: 18px;
    }
    h1 {
      margin: 0 0 4px;
      font-size: 22px;
      font-weight: 700;
      letter-spacing: -0.01em;
    }
    .lead {
      margin: 0;
      color: var(--muted);
      font-size: 13px;
    }
    .banner {
      display: none;
      margin: 0 0 16px;
      padding: 11px 14px;
      border-radius: 10px;
      font-size: 13px;
      border: 1px solid var(--border);
      background: var(--surface);
      white-space: pre-wrap;
      word-break: break-word;
    }
    .banner.show { display: block; }
    .banner.ok {
      border-color: rgba(52, 211, 153, 0.35);
      background: rgba(52, 211, 153, 0.09);
      color: #d1fae5;
    }
    .banner.err {
      border-color: rgba(248, 113, 113, 0.4);
      background: rgba(248, 113, 113, 0.1);
      color: #fee2e2;
    }
    .card {
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: 14px;
      overflow: hidden;
      margin-bottom: 18px;
    }
    .card-head {
      padding: 14px 18px;
      border-bottom: 1px solid var(--border);
      font-size: 15px;
      font-weight: 600;
    }
    .card-body {
      padding: 16px 18px;
    }
    .empty {
      padding: 22px 18px;
      color: var(--muted);
      text-align: center;
      font-size: 13px;
    }
    .acc-item {
      padding: 16px 18px;
      border-top: 1px solid var(--border);
    }
    .acc-item:first-child {
      border-top: none;
    }
    .acc-title {
      font-size: 15px;
      font-weight: 700;
      color: var(--text);
      margin: 0 0 4px;
    }
    .acc-sub {
      color: var(--muted);
      font-size: 13px;
      margin: 0 0 12px;
      word-break: break-word;
    }
    .badge-active {
      color: var(--accent);
      font-weight: 600;
    }
    .badge-playing {
      color: var(--ok);
      font-weight: 600;
    }
    .btn-row {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      gap: 8px;
    }
    button {
      font: inherit;
      font-size: 13px;
      font-weight: 600;
      border-radius: 8px;
      padding: 7px 13px;
      cursor: pointer;
      transition: background 0.15s, border-color 0.15s, color 0.15s, opacity 0.15s;
    }
    button:disabled {
      opacity: 0.55;
      cursor: default;
    }
    .btn-primary {
      background: var(--accent);
      color: #ffffff;
      border: 1px solid var(--accent);
    }
    .btn-primary:hover:not(:disabled) {
      background: var(--accent-hover);
      border-color: var(--accent-hover);
    }
    .btn-outline {
      background: var(--surface-2);
      color: var(--text);
      border: 1px solid var(--border);
    }
    .btn-outline:hover:not(:disabled) {
      background: #2b2b38;
      border-color: #3a3a4a;
    }
    .btn-danger {
      background: transparent;
      color: var(--danger);
      border: 1px solid transparent;
    }
    .btn-danger:hover:not(:disabled) {
      color: var(--danger-hover);
      background: rgba(248, 113, 113, 0.1);
    }
    details {
      margin-top: 12px;
    }
    details summary {
      cursor: pointer;
      color: var(--muted);
      font-size: 13px;
      user-select: none;
      list-style: none;
      display: inline-flex;
      align-items: center;
      gap: 6px;
    }
    details summary::-webkit-details-marker { display: none; }
    details summary::before {
      content: "▸";
      display: inline-block;
      transition: transform 0.15s;
    }
    details[open] summary::before {
      transform: rotate(90deg);
    }
    details summary:hover {
      color: var(--text);
    }
    .details-body {
      margin-top: 12px;
      padding: 12px 14px;
      background: var(--input);
      border: 1px solid var(--border);
      border-radius: 10px;
    }
    .field {
      margin-bottom: 12px;
    }
    .field:last-child {
      margin-bottom: 0;
    }
    .field label {
      display: block;
      margin-bottom: 5px;
      font-size: 12px;
      color: var(--muted);
    }
    input[type="text"],
    input[type="password"] {
      width: 100%;
      padding: 9px 11px;
      border-radius: 8px;
      border: 1px solid var(--border);
      background: var(--input);
      color: var(--text);
      font: inherit;
      font-size: 13px;
      outline: none;
    }
    .details-body input[type="text"],
    .details-body input[type="password"] {
      background: var(--surface);
    }
    input:focus {
      border-color: var(--accent);
    }
    .pw-wrap {
      display: flex;
      gap: 8px;
    }
    .pw-wrap input {
      flex: 1;
      min-width: 0;
    }
    .help-list {
      margin: 0;
      padding-left: 18px;
      color: var(--muted);
      font-size: 13px;
    }
    .help-list li {
      margin-bottom: 6px;
    }
    .help-list code {
      background: var(--surface-2);
      color: var(--text);
      padding: 1px 5px;
      border-radius: 4px;
      font-size: 12px;
    }
  </style>
</head>
<body>
  <div class="wrap">
    <header>
      <h1>Deezer — аккаунты</h1>
      <p class="lead">Управление профилями, Flow, псевдонимами и голосовой привязкой в YaJarvis</p>
    </header>

    <div id="banner" class="banner" role="status" aria-live="polite"></div>

    <section class="card" aria-label="Подключённые аккаунты">
      <div id="accounts-list" class="empty">Загрузка списка аккаунтов…</div>
    </section>

    <section class="card" aria-label="Добавить аккаунт">
      <div class="card-head">Добавить аккаунт</div>
      <div class="card-body">
        <form id="add-form">
          <div class="field">
            <label for="add-arl">ARL-токен</label>
            <div class="pw-wrap">
              <input id="add-arl" type="password" autocomplete="off" spellcheck="false"
                     placeholder="Вставьте значение cookie arl или строку Cookie: ..." required>
              <button type="button" id="toggle-arl" class="btn-outline">Показать</button>
            </div>
          </div>

          <div class="field">
            <label for="add-label">Имя профиля (например: Глеб, Аня)</label>
            <input id="add-label" type="text" autocomplete="off" placeholder="Глеб">
          </div>

          <details>
            <summary>Псевдонимы и голос (необязательно)</summary>
            <div class="details-body">
              <div class="field">
                <label for="add-aliases">Псевдонимы через запятую</label>
                <input id="add-aliases" type="text" autocomplete="off" placeholder="папа, муж">
              </div>
              <div class="field">
                <label for="add-vp">ID голоса (из «Узнавания по голосу»)</label>
                <input id="add-vp" type="text" autocomplete="off" placeholder="voiceprint_id">
              </div>
            </div>
          </details>

          <div class="btn-row" style="margin-top: 14px;">
            <button type="submit" id="add-submit" class="btn-primary">Добавить аккаунт</button>
          </div>
        </form>

        <details>
          <summary>Как получить ARL-токен</summary>
          <div class="details-body">
            <ol class="help-list">
              <li>Откройте <code>deezer.com</code> в браузере и войдите в нужный аккаунт.</li>
              <li>Нажмите <code>F12</code> → вкладка <strong>Application</strong> (Приложение) → <strong>Cookies</strong> → <code>https://www.deezer.com</code>.</li>
              <li>Найдите cookie с именем <code>arl</code> и скопируйте его значение (или воспользуйтесь расширением <strong>Cookie-Editor</strong>).</li>
              <li>Вставьте значение в поле выше — поддерживается как чистый токен, так и <code>arl=...</code> или полный заголовок <code>Cookie: ...</code>.</li>
            </ol>
          </div>
        </details>
      </div>
    </section>
  </div>

  <script>
    const listEl = document.getElementById('accounts-list');
    const bannerEl = document.getElementById('banner');
    const addForm = document.getElementById('add-form');
    const addArl = document.getElementById('add-arl');
    const addLabel = document.getElementById('add-label');
    const addAliases = document.getElementById('add-aliases');
    const addVp = document.getElementById('add-vp');
    const addSubmit = document.getElementById('add-submit');
    const toggleArl = document.getElementById('toggle-arl');

    let bannerTimer = null;

    function showBanner(msg, isError) {
      if (!msg) return;
      bannerEl.textContent = msg;
      bannerEl.className = 'banner show ' + (isError ? 'err' : 'ok');
      if (bannerTimer) clearTimeout(bannerTimer);
      bannerTimer = setTimeout(() => {
        bannerEl.className = 'banner';
      }, 9000);
    }

    function esc(s) {
      return String(s == null ? '' : s)
        .replace(/&/g, '&amp;')
        .replace(/</g, '&lt;')
        .replace(/>/g, '&gt;')
        .replace(/"/g, '&quot;')
        .replace(/'/g, '&#39;');
    }

    function displayTitle(acc) {
      if (acc.label && acc.label.trim()) return acc.label.trim();
      if (acc.display_name && acc.display_name.trim()) return acc.display_name.trim();
      if (acc.email && acc.email.trim()) return acc.email.trim();
      if (acc.user_id && acc.user_id > 0) return 'UID ' + acc.user_id;
      return 'Аккаунт';
    }

    function qualityText(acc) {
      if (!acc.verified) return 'не проверен';
      if (acc.has_lossless) return 'FLAC / HiFi';
      if (acc.has_hq) return 'MP3 320';
      return 'MP3 128';
    }

    function buildSubtitleHtml(acc) {
      const parts = [];
      if (acc.display_name && acc.display_name.trim()) {
        parts.push(esc(acc.display_name.trim()));
      }
      if (acc.email && acc.email.trim()) {
        parts.push(esc(acc.email.trim()));
      }
      parts.push(esc(qualityText(acc)));
      if (acc.active) {
        parts.push('<span class="badge-active">Основной</span>');
      }
      if (acc.playing) {
        parts.push('<span class="badge-playing">Играет</span>');
      }
      if (acc.voiceprint_id && acc.voiceprint_id.trim()) {
        parts.push('Голос привязан');
      }
      return parts.join(' · ');
    }

    async function apiPost(url, payload, triggerBtn) {
      if (triggerBtn) triggerBtn.disabled = true;
      try {
        const res = await fetch(url, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify(payload || {})
        });
        const data = await res.json().catch(() => ({}));
        if (!res.ok || data.ok === false) {
          showBanner(data.error || ('Ошибка запроса (' + res.status + ')'), true);
          return null;
        }
        if (data.message) showBanner(data.message, false);
        if (Array.isArray(data.accounts)) renderAccounts(data.accounts);
        return data;
      } catch (e) {
        showBanner('Нет связи с колонкой: ' + e.message, true);
        return null;
      } finally {
        if (triggerBtn) triggerBtn.disabled = false;
      }
    }

    function renderAccounts(accounts) {
      if (!accounts || accounts.length === 0) {
        listEl.className = 'empty';
        listEl.innerHTML = 'Аккаунты Deezer пока не добавлены. Добавьте первый ARL-токен ниже.';
        return;
      }
      listEl.className = '';
      listEl.innerHTML = accounts.map(acc => {
        const title = displayTitle(acc);
        const aliasesStr = Array.isArray(acc.aliases) ? acc.aliases.join(', ') : '';
        const makePrimaryBtn = acc.active
          ? ''
          : '<button type="button" class="btn-outline" data-act="select" data-id="' + esc(acc.id) + '">Сделать основным</button>';

        return (
          '<div class="acc-item" data-id="' + esc(acc.id) + '">' +
            '<div class="acc-title">' + esc(title) + '</div>' +
            '<div class="acc-sub">' + buildSubtitleHtml(acc) + '</div>' +
            '<div class="btn-row">' +
              makePrimaryBtn +
              '<button type="button" class="btn-primary" data-act="flow" data-id="' + esc(acc.id) + '">Flow</button>' +
              '<button type="button" class="btn-outline" data-act="check" data-id="' + esc(acc.id) + '">Проверить</button>' +
              '<button type="button" class="btn-danger" data-act="remove" data-id="' + esc(acc.id) + '" data-name="' + esc(title) + '">Удалить</button>' +
            '</div>' +
            '<details>' +
              '<summary>Имя, псевдонимы и голос</summary>' +
              '<div class="details-body">' +
                '<div class="field">' +
                  '<label>Имя профиля</label>' +
                  '<input type="text" data-field="label" value="' + esc(acc.label || '') + '" placeholder="Например: Глеб">' +
                '</div>' +
                '<div class="field">' +
                  '<label>Псевдонимы через запятую</label>' +
                  '<input type="text" data-field="aliases" value="' + esc(aliasesStr) + '" placeholder="папа, муж">' +
                '</div>' +
                '<div class="field">' +
                  '<label>ID голоса (из «Узнавания по голосу»)</label>' +
                  '<input type="text" data-field="voiceprint_id" value="' + esc(acc.voiceprint_id || '') + '" placeholder="voiceprint_id">' +
                '</div>' +
                '<div class="btn-row">' +
                  '<button type="button" class="btn-outline" data-act="save" data-id="' + esc(acc.id) + '">Сохранить</button>' +
                '</div>' +
              '</div>' +
            '</details>' +
          '</div>'
        );
      }).join('');
    }

    listEl.addEventListener('click', async (ev) => {
      const btn = ev.target.closest('button[data-act]');
      if (!btn) return;
      const act = btn.dataset.act;
      const id = btn.dataset.id;

      if (act === 'select') {
        await apiPost('/api/accounts/select', { id }, btn);
      } else if (act === 'flow') {
        await apiPost('/api/accounts/flow', { id }, btn);
      } else if (act === 'check') {
        await apiPost('/api/accounts/check', { id }, btn);
      } else if (act === 'remove') {
        const name = btn.dataset.name || id;
        if (!confirm('Удалить аккаунт «' + name + '»?')) return;
        await apiPost('/api/accounts/remove', { id }, btn);
      } else if (act === 'save') {
        const card = btn.closest('.acc-item');
        const label = card.querySelector('input[data-field="label"]').value;
        const aliases = card.querySelector('input[data-field="aliases"]').value;
        const voiceprint_id = card.querySelector('input[data-field="voiceprint_id"]').value;
        await apiPost('/api/accounts/update', { id, label, aliases, voiceprint_id }, btn);
      }
    });

    toggleArl.addEventListener('click', () => {
      const hidden = addArl.type === 'password';
      addArl.type = hidden ? 'text' : 'password';
      toggleArl.textContent = hidden ? 'Скрыть' : 'Показать';
    });

    addForm.addEventListener('submit', async (ev) => {
      ev.preventDefault();
      const payload = {
        arl: addArl.value,
        label: addLabel.value,
        aliases: addAliases.value,
        voiceprint_id: addVp.value
      };
      const res = await apiPost('/api/accounts/add', payload, addSubmit);
      if (res) {
        addArl.value = '';
        addLabel.value = '';
        addAliases.value = '';
        addVp.value = '';
        addArl.type = 'password';
        toggleArl.textContent = 'Показать';
      }
    });

    async function loadAccounts() {
      try {
        const res = await fetch('/api/accounts', { cache: 'no-store' });
        const data = await res.json();
        renderAccounts(data.accounts || []);
      } catch (e) {
        listEl.className = 'empty';
        listEl.textContent = 'Не удалось загрузить аккаунты: ' + e.message;
      }
    }

    loadAccounts();
  </script>
</body>
</html>
"##;

// -----------------------------------------------------------------------------
// Юнит-тесты
// -----------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::Ipv6Addr;

    #[test]
    fn test_is_lan_ipv4_and_ipv6() {
        // Частные IPv4
        assert!(is_lan(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 10))));
        assert!(is_lan(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 5))));
        assert!(is_lan(IpAddr::V4(Ipv4Addr::new(172, 16, 0, 1))));
        // Loopback и link-local IPv4
        assert!(is_lan(IpAddr::V4(Ipv4Addr::LOCALHOST)));
        assert!(is_lan(IpAddr::V4(Ipv4Addr::new(169, 254, 1, 2))));

        // Публичные IPv4 отклоняются
        assert!(!is_lan(IpAddr::V4(Ipv4Addr::new(8, 8, 8, 8))));
        assert!(!is_lan(IpAddr::V4(Ipv4Addr::new(1, 1, 1, 1))));
        assert!(!is_lan(IpAddr::V4(Ipv4Addr::new(93, 184, 216, 34))));

        // IPv6 loopback, ULA (fc00::/7), link-local (fe80::/10)
        assert!(is_lan(IpAddr::V6(Ipv6Addr::LOCALHOST)));
        assert!(is_lan(IpAddr::V6("fd12:3456:789a::1".parse().unwrap())));
        assert!(is_lan(IpAddr::V6("fc00::1".parse().unwrap())));
        assert!(is_lan(IpAddr::V6("fe80::1".parse().unwrap())));

        // IPv4-mapped IPv6
        assert!(is_lan(IpAddr::V6("::ffff:192.168.0.5".parse().unwrap())));
        assert!(!is_lan(IpAddr::V6("::ffff:8.8.8.8".parse().unwrap())));

        // Публичный IPv6 отклоняется
        assert!(!is_lan(IpAddr::V6("2001:4860:4860::8888".parse().unwrap())));
    }

    #[test]
    fn test_parse_http_request_get_and_post() {
        let raw_get = b"GET /?foo=bar HTTP/1.1\r\nHost: 192.168.1.5:8897\r\n\r\n";
        let req = parse_http_request(raw_get).expect("GET должен разбираться");
        assert_eq!(req.method, "GET");
        assert_eq!(req.path, "/");
        assert_eq!(req.header("host"), Some("192.168.1.5:8897"));
        assert!(req.body.is_empty());

        let json_body = r#"{"arl":"abc123","label":"Глеб"}"#;
        let raw_post = format!(
            "POST /api/accounts/add HTTP/1.1\r\nHost: 127.0.0.1:8897\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}extra",
            json_body.len(),
            json_body
        );
        let req = parse_http_request(raw_post.as_bytes()).expect("POST должен разбираться");
        assert_eq!(req.method, "POST");
        assert_eq!(req.path, "/api/accounts/add");
        assert_eq!(req.body, json_body.as_bytes());
    }

    #[test]
    fn test_parse_http_request_content_length_and_limits() {
        // Неполное тело при указанном Content-Length
        let partial = b"POST /api/accounts/add HTTP/1.1\r\nContent-Length: 20\r\n\r\n{\"arl\":\"1\"}";
        assert_eq!(parse_http_request(partial), Err(ParseError::Incomplete));

        // Слишком большой Content-Length
        let huge_cl = format!(
            "POST /api/accounts/add HTTP/1.1\r\nContent-Length: {}\r\n\r\n",
            MAX_BODY + 1
        );
        assert_eq!(
            parse_http_request(huge_cl.as_bytes()),
            Err(ParseError::BodyTooLarge)
        );

        // Слишком большие заголовки
        let big_hdr = format!(
            "GET / HTTP/1.1\r\nX-Pad: {}\r\n\r\n",
            "a".repeat(MAX_HEAD + 10)
        );
        assert_eq!(
            parse_http_request(big_hdr.as_bytes()),
            Err(ParseError::HeaderTooLarge)
        );
    }

    #[test]
    fn test_index_html_contains_required_ui_elements() {
        for expected in [
            "Сделать основным",
            "Flow",
            "Проверить",
            "Удалить",
            "Имя, псевдонимы и голос",
            "Добавить аккаунт",
            "Псевдонимы и голос (необязательно)",
            "Как получить ARL-токен",
        ] {
            assert!(
                INDEX_HTML.contains(expected),
                "INDEX_HTML должен содержать «{expected}»"
            );
        }
    }
}
