//! Дорога к Deezer: напрямую или через VPN Джарвиса.
//!
//! Решает хозяин колонки переключателем в настройках VPN, а ядро (с 0.11.8, право `network`)
//! отвечает, куда идти. Местный адрес VPN меняется вместе с сервером, поэтому спрашиваем всё время.

use jarvis_plugin_sdk::Value;
use jarvis_plugin_sdk::process::HostLink;
use reqwest::header::{ACCEPT_LANGUAGE, HeaderMap, HeaderValue};
use std::sync::LazyLock;
use std::time::Duration;
use tokio::sync::watch;

const ASK_EVERY: Duration = Duration::from_secs(2);
/// Столько первый запрос ждёт, пока ядро скажет дорогу.
const FIRST_ANSWER: Duration = Duration::from_secs(4);
/// Начало ошибки, когда VPN включён, но не работает.
pub const VPN_DOWN: &str = "VPN Джарвиса не работает";

const USER_AGENT: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36";
const DEFAULT_ACCEPT_LANGUAGE: &str = "ru-RU,ru;q=0.9,en;q=0.8";

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum Route {
    #[default]
    Direct,
    Vpn {
        socks: String,
        user: String,
        pass: String,
    },
    /// VPN включён, но не работает. Напрямую не идём: хозяин выбрал VPN.
    Blocked(String),
}

/// `None` — ядро ещё не ответило.
pub type Road = watch::Receiver<Option<Route>>;

impl Route {
    /// Ответ ядра: `{}` — напрямую, `{socks, user, pass}` — через VPN, `{error}` — VPN не работает.
    pub fn parse(v: &Value) -> Route {
        let s = |k: &str| v[k].as_str().unwrap_or("").to_string();
        if !s("error").is_empty() {
            Route::Blocked(s("error"))
        } else if !s("socks").is_empty() {
            Route::Vpn {
                socks: s("socks"),
                user: s("user"),
                pass: s("pass"),
            }
        } else {
            Route::Direct
        }
    }
}

static ROAD: LazyLock<watch::Sender<Option<Route>>> =
    LazyLock::new(|| watch::channel(Some(Route::Direct)).0);

pub fn road() -> Road {
    ROAD.subscribe()
}

/// Дорога на сейчас; пока ядро молчит, недолго ждём.
pub async fn known(road: &mut Road) -> Route {
    match tokio::time::timeout(FIRST_ANSWER, road.wait_for(Option::is_some)).await {
        Ok(Ok(route)) => route.clone().unwrap_or_default(),
        _ => Route::Direct,
    }
}

/// Текущий известный маршрут без ожидания.
pub fn current_route() -> Route {
    ROAD.borrow().clone().unwrap_or_default()
}

/// Спрашивает ядро, пока жив плагин. Ядро старше 0.11.8 вызова не знает: тогда всегда напрямую.
pub async fn follow(core: HostLink) {
    ROAD.send_replace(None);
    loop {
        let next = match core.network().await {
            Ok(v) => Route::parse(&v),
            Err(e) if e.contains("недоступен") => {
                ROAD.send_replace(Some(Route::Direct));
                return;
            }
            Err(_) => {
                tokio::time::sleep(ASK_EVERY).await;
                continue;
            }
        };
        ROAD.send_if_modified(|now| {
            if now.as_ref() == Some(&next) {
                return false;
            }
            match &next {
                Route::Vpn { .. } => eprintln!("deezer-плагин: Deezer идёт через VPN Джарвиса"),
                Route::Blocked(why) => eprintln!("deezer-плагин: {VPN_DOWN}: {why}"),
                Route::Direct if now.is_some() => eprintln!("deezer-плагин: Deezer идёт напрямую"),
                Route::Direct => {}
            }
            *now = Some(next);
            true
        });
        tokio::time::sleep(ASK_EVERY).await;
    }
}

/// Собирает HTTP-клиент `reqwest` с браузерными заголовками, таймаутом и учётом маршрута VPN.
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

    let mut builder = reqwest::Client::builder()
        .user_agent(USER_AGENT)
        .default_headers(headers)
        .timeout(timeout)
        .cookie_store(cookie_store);

    if let Route::Vpn { socks, user, pass } = route {
        let mut proxy = reqwest::Proxy::all(format!("socks5h://{socks}"))
            .map_err(|e| format!("неверный адрес SOCKS5 прокси '{socks}': {e}"))?;
        if !user.is_empty() {
            proxy = proxy.basic_auth(user, pass);
        }
        builder = builder.proxy(proxy);
    }

    builder
        .build()
        .map_err(|e| format!("не удалось создать HTTP-клиент: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use jarvis_plugin_sdk::json;

    #[test]
    fn route_parse_handles_direct_vpn_and_blocked() {
        assert_eq!(Route::parse(&json!({})), Route::Direct);
        assert_eq!(Route::parse(&json!(null)), Route::Direct);

        let vpn = Route::Vpn {
            socks: "127.0.0.1:1080".into(),
            user: "u".into(),
            pass: "p".into(),
        };
        assert_eq!(
            Route::parse(&json!({"socks": "127.0.0.1:1080", "user": "u", "pass": "p", "udp": true})),
            vpn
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
    fn build_http_client_direct_succeeds() {
        let client = build_http_client(&Route::Direct, Duration::from_secs(10), true);
        assert!(client.is_ok());

        let client_no_cookies = build_http_client(&Route::Direct, Duration::from_secs(5), false);
        assert!(client_no_cookies.is_ok());
    }

    #[test]
    fn build_http_client_blocked_returns_vpn_down_error() {
        let route = Route::Blocked("нет соединения".into());
        let err = build_http_client(&route, Duration::from_secs(10), true).unwrap_err();
        assert_eq!(err, format!("{VPN_DOWN}: нет соединения"));
    }

    #[test]
    fn build_http_client_vpn_with_and_without_auth() {
        let route_with_auth = Route::Vpn {
            socks: "127.0.0.1:1080".into(),
            user: "alice".into(),
            pass: "secret".into(),
        };
        assert!(build_http_client(&route_with_auth, Duration::from_secs(10), true).is_ok());

        let route_no_auth = Route::Vpn {
            socks: "127.0.0.1:1080".into(),
            user: String::new(),
            pass: String::new(),
        };
        assert!(build_http_client(&route_no_auth, Duration::from_secs(10), false).is_ok());
    }
}
