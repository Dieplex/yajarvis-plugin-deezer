//! Дорога к Deezer: напрямую или через VPN Джарвиса.
//!
//! Как и в официальном плагине YouTube (`jarvis-home-common`), маршрут запрашивается у ядра
//! YaJarvis (`network` RPC, право `network`, с версии `0.11.8`) по требованию перед сетевыми
//! запросами, а `reqwest::Client` кэшируется по текущему маршруту и пересоздаётся только при
//! его смене. При включённом, но неработающем VPN трафик никогда не уходит напрямую.

use std::net::SocketAddr;
use std::sync::{LazyLock, Mutex, OnceLock};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use jarvis_plugin_sdk::Value;
use jarvis_plugin_sdk::process::HostLink;
use reqwest::header::{ACCEPT_LANGUAGE, HeaderMap, HeaderValue};

/// Начало ошибки, когда VPN включён, но не работает.
pub const VPN_DOWN: &str = "VPN Джарвиса не работает";

const API_USER_AGENT: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36";
const STREAM_USER_AGENT: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36";
const DEFAULT_ACCEPT_LANGUAGE: &str = "ru-RU,ru;q=0.9,en;q=0.8";

const API_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const API_TIMEOUT: Duration = Duration::from_secs(20);
const STREAM_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const STREAM_READ_TIMEOUT: Duration = Duration::from_secs(20);
const STREAM_TCP_KEEPALIVE: Duration = Duration::from_secs(20);

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum Route {
    #[default]
    Direct,
    Vpn {
        socks: String,
        user: String,
        pass: String,
    },
    /// VPN включён, но не работает (или ядро вернуло некорректный маршрут). Напрямую не идём.
    Blocked(String),
}

impl Route {
    /// Разбирает ответ ядра на метод `network`:
    /// - `{}` — напрямую;
    /// - `{"socks": "127.0.0.1:port", "user": "...", "pass": "..."}` — через локальный SOCKS5 VPN;
    /// - `{"error": "..."}` — VPN включён, но недоступен (напрямую не идём).
    pub fn parse(v: &Value) -> Route {
        if let Some(err) = v.get("error").and_then(Value::as_str)
            && !err.is_empty()
        {
            return Route::Blocked(err.to_string());
        }
        if !v.is_object() {
            return Route::Blocked("Нет маршрута подключения".to_string());
        }

        if let Some(socks_raw) = v.get("socks").and_then(Value::as_str)
            && !socks_raw.is_empty()
        {
            let Ok(addr) = socks_raw.parse::<SocketAddr>() else {
                return Route::Blocked("Неверный SOCKS VPN".to_string());
            };
            if !addr.ip().is_loopback() || addr.port() == 0 {
                return Route::Blocked("Неверный SOCKS VPN".to_string());
            }

            let user = v.get("user").and_then(Value::as_str).unwrap_or("");
            let pass = v.get("pass").and_then(Value::as_str).unwrap_or("");
            if (!user.is_empty() || !pass.is_empty())
                && (!(1..=255).contains(&user.len()) || !(1..=255).contains(&pass.len()))
            {
                return Route::Blocked("Неверный SOCKS VPN".to_string());
            }

            return Route::Vpn {
                socks: addr.to_string(),
                user: user.to_string(),
                pass: pass.to_string(),
            };
        }

        if ["socks", "user", "pass"]
            .iter()
            .any(|k| v.get(*k).is_some())
        {
            return Route::Blocked("Неполный маршрут VPN".to_string());
        }

        Route::Direct
    }
}

/// Кэш одного `reqwest::Client`, привязанного к последнему использованному `Route`.
#[derive(Default)]
struct ClientCache {
    entry: Mutex<Option<(Route, reqwest::Client)>>,
}

impl ClientCache {
    fn get_or_build(
        &self,
        route: &Route,
        build: impl FnOnce(&Route) -> Result<reqwest::Client, String>,
    ) -> Result<reqwest::Client, String> {
        if let Route::Blocked(reason) = route {
            return Err(format!("{VPN_DOWN}: {reason}"));
        }

        let mut guard = self.entry.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((cached_route, client)) = guard.as_ref()
            && cached_route == route
        {
            return Ok(client.clone());
        }

        let client = build(route)?;
        *guard = Some((route.clone(), client.clone()));
        Ok(client)
    }

    fn clear(&self) {
        self.entry.lock().unwrap_or_else(|e| e.into_inner()).take();
    }
}

static HOST: OnceLock<HostLink> = OnceLock::new();
static NETWORK_UNSUPPORTED: AtomicBool = AtomicBool::new(false);
static LAST_ROUTE: LazyLock<Mutex<Option<Route>>> = LazyLock::new(|| Mutex::new(None));
static API_CLIENT_CACHE: LazyLock<ClientCache> = LazyLock::new(ClientCache::default);
static STREAM_CLIENT_CACHE: LazyLock<ClientCache> = LazyLock::new(ClientCache::default);

/// Привязывает `HostLink` ядра YaJarvis для запросов маршрута `network`.
pub fn attach_host(host: HostLink) {
    let _ = HOST.set(host);
}

/// Последний известный маршрут (для диагностики и отображения статуса).
pub fn current_route() -> Route {
    LAST_ROUTE
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clone()
        .unwrap_or_default()
}

/// Сбрасывает кэшированные HTTP-клиенты (вызывается при остановке плагина).
pub fn close() {
    API_CLIENT_CACHE.clear();
    STREAM_CLIENT_CACHE.clear();
}

fn record_route(next: &Route) {
    let mut guard = LAST_ROUTE.lock().unwrap_or_else(|e| e.into_inner());
    if guard.as_ref() == Some(next) {
        return;
    }
    match next {
        Route::Vpn { .. } => eprintln!("deezer-плагин: Deezer идёт через VPN Джарвиса"),
        Route::Blocked(why) => eprintln!("deezer-плагин: {VPN_DOWN}: {why}"),
        Route::Direct if guard.is_some() => eprintln!("deezer-плагин: Deezer идёт напрямую"),
        Route::Direct => {}
    }
    *guard = Some(next.clone());
}

/// Запрашивает актуальный маршрут у ядра YaJarvis по требованию.
///
/// Если `HostLink` не привязан (например, в автономных модульных тестах) или ядро старше `0.11.8`
/// и не знает метод `network`, возвращает `Route::Direct`.
pub async fn resolve_route() -> Result<Route, String> {
    if NETWORK_UNSUPPORTED.load(Ordering::Relaxed) {
        return Ok(Route::Direct);
    }

    let Some(core) = HOST.get() else {
        return Ok(Route::Direct);
    };

    let route = match core.network().await {
        Ok(v) => Route::parse(&v),
        Err(e) if e.contains("недоступен") => {
            NETWORK_UNSUPPORTED.store(true, Ordering::Relaxed);
            Route::Direct
        }
        Err(e) => return Err(format!("{VPN_DOWN}: {e}")),
    };

    record_route(&route);
    Ok(route)
}

/// Возвращает кэшированный HTTP-клиент для Deezer API с актуальным маршрутом VPN.
pub async fn api_client() -> Result<reqwest::Client, String> {
    let route = resolve_route().await?;
    API_CLIENT_CACHE.get_or_build(&route, |r| build_http_client(r, API_TIMEOUT, false))
}

/// Возвращает кэшированный потоковый HTTP-клиент для Deezer CDN с актуальным маршрутом VPN.
pub async fn stream_client() -> Result<reqwest::Client, String> {
    let route = resolve_route().await?;
    STREAM_CLIENT_CACHE.get_or_build(&route, build_stream_client)
}

fn apply_proxy(
    builder: reqwest::ClientBuilder,
    route: &Route,
) -> Result<reqwest::ClientBuilder, String> {
    // Отключаем системные переменные окружения (HTTP_PROXY/ALL_PROXY), чтобы маршрут
    // определялся исключительно ответом ядра YaJarvis.
    let mut builder = builder.no_proxy();

    if let Route::Vpn { socks, user, pass } = route {
        let mut proxy = reqwest::Proxy::all(format!("socks5h://{socks}"))
            .map_err(|e| format!("неверный адрес SOCKS5 прокси '{socks}': {e}"))?;
        if !user.is_empty() {
            proxy = proxy.basic_auth(user, pass);
        }
        builder = builder.proxy(proxy);
    }

    Ok(builder)
}

/// Собирает HTTP-клиент `reqwest` для API Deezer с браузерными заголовками, таймаутом и учётом VPN.
pub fn build_http_client(
    route: &Route,
    timeout: Duration,
    cookie_store: bool,
) -> Result<reqwest::Client, String> {
    if let Route::Blocked(reason) = route {
        return Err(format!("{VPN_DOWN}: {reason}"));
    }

    let mut headers = HeaderMap::new();
    headers.insert(
        ACCEPT_LANGUAGE,
        HeaderValue::from_static(DEFAULT_ACCEPT_LANGUAGE),
    );

    let builder = reqwest::Client::builder()
        .user_agent(API_USER_AGENT)
        .default_headers(headers)
        .connect_timeout(API_CONNECT_TIMEOUT)
        .timeout(timeout)
        .cookie_store(cookie_store);

    apply_proxy(builder, route)?
        .build()
        .map_err(|e| format!("не удалось создать HTTP-клиент: {e}"))
}

/// Собирает потоковый HTTP-клиент `reqwest` для скачивания аудио с Deezer CDN с учётом VPN.
/// Без общего `.timeout(...)`: трек стримится минуты подряд.
pub fn build_stream_client(route: &Route) -> Result<reqwest::Client, String> {
    if let Route::Blocked(reason) = route {
        return Err(format!("{VPN_DOWN}: {reason}"));
    }

    let builder = reqwest::Client::builder()
        .user_agent(STREAM_USER_AGENT)
        .connect_timeout(STREAM_CONNECT_TIMEOUT)
        .read_timeout(STREAM_READ_TIMEOUT)
        .tcp_keepalive(STREAM_TCP_KEEPALIVE);

    apply_proxy(builder, route)?
        .build()
        .map_err(|e| format!("не удалось создать потоковый HTTP-клиент: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use jarvis_plugin_sdk::json;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn route_parse_handles_direct_vpn_and_blocked() {
        assert_eq!(Route::parse(&json!({})), Route::Direct);
        assert_eq!(
            Route::parse(&json!(null)),
            Route::Blocked("Нет маршрута подключения".into())
        );

        let vpn = Route::Vpn {
            socks: "127.0.0.1:1080".into(),
            user: "u".into(),
            pass: "p".into(),
        };
        assert_eq!(
            Route::parse(&json!({"socks": "127.0.0.1:1080", "user": "u", "pass": "p", "udp": true})),
            vpn
        );

        let vpn_v6 = Route::Vpn {
            socks: "[::1]:1080".into(),
            user: "u".into(),
            pass: "p".into(),
        };
        assert_eq!(
            Route::parse(&json!({"socks": "[::1]:1080", "user": "u", "pass": "p"})),
            vpn_v6
        );

        assert_eq!(
            Route::parse(&json!({"error": "плагин VPN запускается"})),
            Route::Blocked("плагин VPN запускается".into())
        );

        // `error` takes precedence over `socks`.
        assert_eq!(
            Route::parse(&json!({"error": "отключен", "socks": "127.0.0.1:1080"})),
            Route::Blocked("отключен".into())
        );
    }

    #[test]
    fn route_parse_rejects_invalid_and_incomplete_vpn_routes() {
        // Non-loopback SOCKS address must be rejected.
        assert_eq!(
            Route::parse(&json!({"socks": "192.168.1.1:1080", "user": "u", "pass": "p"})),
            Route::Blocked("Неверный SOCKS VPN".into())
        );
        // Port 0 must be rejected.
        assert_eq!(
            Route::parse(&json!({"socks": "127.0.0.1:0", "user": "u", "pass": "p"})),
            Route::Blocked("Неверный SOCKS VPN".into())
        );
        // Incomplete credentials (user without pass) must be rejected.
        assert_eq!(
            Route::parse(&json!({"socks": "127.0.0.1:1080", "user": "u", "pass": ""})),
            Route::Blocked("Неверный SOCKS VPN".into())
        );
        // Partial VPN object without socks must not silently fall back to Direct.
        assert_eq!(
            Route::parse(&json!({"user": "u", "pass": "p"})),
            Route::Blocked("Неполный маршрут VPN".into())
        );
        assert_eq!(
            Route::parse(&json!({"socks": ""})),
            Route::Blocked("Неполный маршрут VPN".into())
        );
    }

    #[test]
    fn build_http_and_stream_clients_direct_and_vpn() {
        assert!(build_http_client(&Route::Direct, Duration::from_secs(10), true).is_ok());
        assert!(build_http_client(&Route::Direct, Duration::from_secs(5), false).is_ok());
        assert!(build_stream_client(&Route::Direct).is_ok());

        let route_with_auth = Route::Vpn {
            socks: "127.0.0.1:1080".into(),
            user: "alice".into(),
            pass: "secret".into(),
        };
        assert!(build_http_client(&route_with_auth, Duration::from_secs(10), true).is_ok());
        assert!(build_stream_client(&route_with_auth).is_ok());

        let route_no_auth = Route::Vpn {
            socks: "127.0.0.1:1080".into(),
            user: String::new(),
            pass: String::new(),
        };
        assert!(build_http_client(&route_no_auth, Duration::from_secs(10), false).is_ok());
        assert!(build_stream_client(&route_no_auth).is_ok());
    }

    #[test]
    fn build_clients_blocked_returns_vpn_down_error() {
        let route = Route::Blocked("нет соединения".into());
        let err = build_http_client(&route, Duration::from_secs(10), true).unwrap_err();
        assert_eq!(err, format!("{VPN_DOWN}: нет соединения"));

        let stream_err = build_stream_client(&route).unwrap_err();
        assert_eq!(stream_err, format!("{VPN_DOWN}: нет соединения"));
    }

    #[test]
    fn client_cache_reuses_same_route_and_rebuilds_on_change() {
        let cache = ClientCache::default();
        let builds = AtomicUsize::new(0);
        let builder = |r: &Route| {
            builds.fetch_add(1, Ordering::SeqCst);
            build_http_client(r, Duration::from_secs(10), false)
        };

        assert!(cache.get_or_build(&Route::Direct, builder).is_ok());
        assert!(cache.get_or_build(&Route::Direct, builder).is_ok());
        assert_eq!(builds.load(Ordering::SeqCst), 1);

        let vpn1 = Route::Vpn {
            socks: "127.0.0.1:1080".into(),
            user: "u1".into(),
            pass: "p1".into(),
        };
        assert!(cache.get_or_build(&vpn1, builder).is_ok());
        assert!(cache.get_or_build(&vpn1, builder).is_ok());
        assert_eq!(builds.load(Ordering::SeqCst), 2);

        // Switching VPN server / port must rebuild client.
        let vpn2 = Route::Vpn {
            socks: "127.0.0.1:1081".into(),
            user: "u2".into(),
            pass: "p2".into(),
        };
        assert!(cache.get_or_build(&vpn2, builder).is_ok());
        assert_eq!(builds.load(Ordering::SeqCst), 3);

        // Blocked route must fail without building.
        let blocked = Route::Blocked("VPN остановлен".into());
        assert!(cache.get_or_build(&blocked, builder).is_err());
        assert_eq!(builds.load(Ordering::SeqCst), 3);

        // Clearing cache forces rebuild on next call.
        cache.clear();
        assert!(cache.get_or_build(&vpn2, builder).is_ok());
        assert_eq!(builds.load(Ordering::SeqCst), 4);
    }
}
