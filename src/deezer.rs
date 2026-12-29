//! Клиент Deezer API (приватный `gw-light.php`, публичный `api.deezer.com` и `media.deezer.com`).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use reqwest::header::{ACCEPT_LANGUAGE, COOKIE, SET_COOKIE, USER_AGENT};
use serde_json::{Map, Value, json};
use tokio::sync::RwLock;

use crate::types::{AlbumItem, ArtistItem, DeezerSession, FlowMood, PlaylistItem, Quality, StreamInfo, Track};

const GW_LIGHT_URL: &str = "https://www.deezer.com/ajax/gw-light.php";
const MEDIA_GET_URL: &str = "https://media.deezer.com/v1/get_url";
const PUBLIC_API_BASE: &str = "https://api.deezer.com";

const HTTP_TIMEOUT: Duration = Duration::from_secs(20);
const SESSION_TTL: Duration = Duration::from_secs(20 * 60);

const BROWSER_USER_AGENT: &str =
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36";

#[derive(Clone, Debug)]
struct CachedSession {
    session: DeezerSession,
    sid_cookie: Option<String>,
    fetched_at: Instant,
}

/// Асинхронный клиент Deezer с кэшированием сессий по ARL и поддержкой динамического маршрута VPN.
#[derive(Clone, Default)]
pub struct DeezerClient {
    sessions: Arc<RwLock<HashMap<String, CachedSession>>>,
}

impl DeezerClient {
    pub fn new() -> Self {
        Self::default()
    }

    /// Инвалидировать кэшированную сессию для указанного ARL.
    pub async fn invalidate_session(&self, arl: &str) {
        let key = arl.trim();
        if key.is_empty() {
            return;
        }
        let mut guard = self.sessions.write().await;
        guard.remove(key);
    }

    /// Создаёт HTTP-клиент с актуальным маршрутом из `crate::net::current_route()`.
    fn http_client(&self) -> Result<reqwest::Client, String> {
        let route = crate::net::current_route();
        crate::net::build_http_client(&route, HTTP_TIMEOUT, false)
    }

    /// Получить данные пользователя и токены сессии через `deezer.getUserData`.
    pub async fn get_user_data(&self, arl: &str, force_refresh: bool) -> Result<DeezerSession, String> {
        self.get_cached_session(arl, force_refresh)
            .await
            .map(|c| c.session)
    }

    async fn get_cached_session(&self, arl: &str, force_refresh: bool) -> Result<CachedSession, String> {
        let arl_trimmed = arl.trim();
        if arl_trimmed.is_empty() {
            return Err("ARL-токен Deezer не задан".to_string());
        }

        if !force_refresh {
            let guard = self.sessions.read().await;
            if let Some(cached) = guard.get(arl_trimmed)
                && cached.fetched_at.elapsed() < SESSION_TTL {
                    return Ok(cached.clone());
                }
        }

        let client = self.http_client()?;
        let url = format!("{GW_LIGHT_URL}?method=deezer.getUserData&input=3&api_version=1.0&api_token=");
        let resp = client
            .post(&url)
            .header(USER_AGENT, BROWSER_USER_AGENT)
            .header(ACCEPT_LANGUAGE, "ru-RU,ru;q=0.9,en;q=0.8")
            .header(COOKIE, format!("arl={arl_trimmed}"))
            .json(&json!({}))
            .send()
            .await
            .map_err(|e| format!("Ошибка подключения к Deezer (getUserData): {e}"))?;

        if !resp.status().is_success() {
            return Err(format!("Deezer вернул HTTP {} при авторизации", resp.status()));
        }

        let sid_cookie = extract_sid_cookie(resp.headers());
        let body: Value = resp
            .json()
            .await
            .map_err(|e| format!("Ошибка разбора ответа Deezer getUserData: {e}"))?;

        let session = parse_user_data(&body)?;
        let cached = CachedSession {
            session,
            sid_cookie,
            fetched_at: Instant::now(),
        };

        let mut guard = self.sessions.write().await;
        guard.insert(arl_trimmed.to_string(), cached.clone());
        Ok(cached)
    }

    /// Выполняет POST-запрос к `gw-light.php` с автоматическим обновлением CSRF `api_token` при истечении.
    async fn gw_call(&self, arl: &str, method: &str, body: Value) -> Result<Value, String> {
        let arl_trimmed = arl.trim();
        let mut cached = self.get_cached_session(arl_trimmed, false).await?;

        for attempt in 0..2 {
            let client = self.http_client()?;
            let url = format!(
                "{GW_LIGHT_URL}?method={}&input=3&api_version=1.0&api_token={}",
                urlencoding::encode(method),
                urlencoding::encode(&cached.session.api_token)
            );
            let cookie_header = match &cached.sid_cookie {
                Some(sid) if !sid.is_empty() => format!("arl={arl_trimmed}; sid={sid}"),
                _ => format!("arl={arl_trimmed}"),
            };

            let resp = client
                .post(&url)
                .header(USER_AGENT, BROWSER_USER_AGENT)
                .header(ACCEPT_LANGUAGE, "ru-RU,ru;q=0.9,en;q=0.8")
                .header(COOKIE, cookie_header)
                .json(&body)
                .send()
                .await
                .map_err(|e| format!("Ошибка запроса Deezer ({method}): {e}"))?;

            if !resp.status().is_success() {
                return Err(format!("Deezer ({method}) вернул HTTP {}", resp.status()));
            }

            if let Some(new_sid) = extract_sid_cookie(resp.headers()) {
                let mut guard = self.sessions.write().await;
                if let Some(entry) = guard.get_mut(arl_trimmed) {
                    entry.sid_cookie = Some(new_sid.clone());
                }
                cached.sid_cookie = Some(new_sid);
            }

            let json_resp: Value = resp
                .json()
                .await
                .map_err(|e| format!("Ошибка JSON Deezer ({method}): {e}"))?;

            if attempt == 0 && is_invalid_token_error(&json_resp) {
                cached = self.get_cached_session(arl_trimmed, true).await?;
                continue;
            }

            if let Some(err_msg) = extract_gw_error(&json_resp) {
                return Err(format!("Ошибка Deezer ({method}): {err_msg}"));
            }

            return Ok(json_resp.get("results").cloned().unwrap_or(Value::Null));
        }

        Err(format!("Не удалось выполнить запрос Deezer ({method}) после обновления токена"))
    }

    /// Выполняет GET-запрос к публичному `https://api.deezer.com/...`.
    async fn public_get(&self, path_and_query: &str) -> Result<Value, String> {
        let client = self.http_client()?;
        let url = if path_and_query.starts_with("http://") || path_and_query.starts_with("https://") {
            path_and_query.to_string()
        } else {
            format!("{PUBLIC_API_BASE}{path_and_query}")
        };

        let resp = client
            .get(&url)
            .header(USER_AGENT, BROWSER_USER_AGENT)
            .header(ACCEPT_LANGUAGE, "ru-RU,ru;q=0.9,en;q=0.8")
            .send()
            .await
            .map_err(|e| format!("Ошибка запроса к Deezer API: {e}"))?;

        if !resp.status().is_success() {
            return Err(format!("Deezer API вернул HTTP {}", resp.status()));
        }

        let json_resp: Value = resp
            .json()
            .await
            .map_err(|e| format!("Ошибка разбора ответа Deezer API: {e}"))?;

        if let Some(err_obj) = json_resp.get("error").and_then(Value::as_object) {
            let msg = err_obj
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("неизвестная ошибка");
            let code = err_obj.get("code").and_then(Value::as_u64).unwrap_or(0);
            return Err(format!("Ошибка Deezer API ({code}): {msg}"));
        }

        Ok(json_resp)
    }

    /// Получить URL и формат аудиопотока трека через `media.deezer.com/v1/get_url`.
    pub async fn resolve_stream(
        &self,
        arl: &str,
        track: &Track,
        quality: Quality,
    ) -> Result<StreamInfo, String> {
        if track.id.trim().is_empty() {
            return Err("Не указан ID трека".to_string());
        }

        let mut session = self.get_user_data(arl, false).await?;
        if session.license_token.is_empty() {
            session = self.get_user_data(arl, true).await?;
            if session.license_token.is_empty() {
                return Err(
                    "Не удалось получить license_token Deezer (проверьте подписку или ARL-токен)".to_string(),
                );
            }
        }

        let mut track_token = track.track_token.clone();
        let mut fetched_fresh_token = false;
        if track_token.is_empty() {
            track_token = self.fetch_track_token(arl, &track.id).await?;
            fetched_fresh_token = true;
        }

        let formats: Vec<Value> = quality
            .fallback_formats()
            .into_iter()
            .map(|fmt| json!({ "cipher": "BF_CBC_STRIPE", "format": fmt }))
            .collect();

        for attempt in 0..2 {
            let payload = json!({
                "license_token": session.license_token,
                "media": [{
                    "type": "FULL",
                    "formats": formats,
                }],
                "track_tokens": [track_token],
            });

            let client = self.http_client()?;
            let resp = client
                .post(MEDIA_GET_URL)
                .header(USER_AGENT, BROWSER_USER_AGENT)
                .json(&payload)
                .send()
                .await
                .map_err(|e| format!("Ошибка запроса потока Deezer: {e}"))?;

            if !resp.status().is_success() {
                return Err(format!(
                    "Сервер потоков Deezer вернул HTTP {}",
                    resp.status()
                ));
            }

            let body: Value = resp
                .json()
                .await
                .map_err(|e| format!("Ошибка разбора ответа media.deezer.com: {e}"))?;

            match parse_media_url_response(&track.id, &body) {
                Ok(info) => return Ok(info),
                Err(err) => {
                    if attempt == 0 {
                        let err_code = extract_media_error_code(&body);
                        // Код 2002 — истёкший track_token; 1000 — истёкший license_token.
                        if err_code == Some(2002) && !fetched_fresh_token {
                            if let Ok(fresh) = self.fetch_track_token(arl, &track.id).await {
                                track_token = fresh;
                                fetched_fresh_token = true;
                                continue;
                            }
                        } else if err_code == Some(1000)
                            && let Ok(fresh_session) = self.get_user_data(arl, true).await {
                                session = fresh_session;
                                continue;
                            }
                    }
                    return Err(err);
                }
            }
        }

        Err("Трек недоступен для полного воспроизведения (проверьте подписку Deezer или регион/VPN)".to_string())
    }

    async fn fetch_track_token(&self, arl: &str, track_id: &str) -> Result<String, String> {
        let res = self
            .gw_call(arl, "song.getData", json!({ "sng_id": track_id }))
            .await?;
        let token = json_str(res.get("TRACK_TOKEN"));
        if token.is_empty() {
            return Err(
                "Трек недоступен для полного воспроизведения (проверьте подписку Deezer или регион/VPN)".to_string(),
            );
        }
        Ok(token)
    }

    /// Поиск треков, либо треков топового альбома / исполнителя / плейлиста в зависимости от `search_type`.
    pub async fn search(
        &self,
        query: &str,
        search_type: Option<&str>,
        limit: usize,
    ) -> Result<Vec<Track>, String> {
        let q = query.trim();
        if q.is_empty() {
            return Ok(Vec::new());
        }
        let lim = limit.clamp(1, 100);
        let encoded = urlencoding::encode(q);

        match search_type.map(|s| s.trim().to_ascii_lowercase()).as_deref() {
            Some("album") => {
                let albums = self.search_albums(q, 1).await?;
                if let Some(first) = albums.first() {
                    let (mut tracks, _) = self.album_tracks(&first.id).await?;
                    tracks.truncate(lim);
                    Ok(tracks)
                } else {
                    Ok(Vec::new())
                }
            }
            Some("artist") => {
                let json = self
                    .public_get(&format!("/search/artist?q={encoded}&limit=1"))
                    .await?;
                let first_id = json
                    .get("data")
                    .and_then(Value::as_array)
                    .and_then(|arr| arr.first())
                    .map(|item| json_id(item.get("id")))
                    .unwrap_or_default();
                if first_id.is_empty() {
                    return Ok(Vec::new());
                }
                let (mut tracks, _) = self.artist_top(&first_id).await?;
                tracks.truncate(lim);
                Ok(tracks)
            }
            Some("playlist") => {
                let playlists = self.search_playlists(q, 1).await?;
                if let Some(first) = playlists.first() {
                    let json = self
                        .public_get(&format!("/playlist/{}/tracks?limit={lim}", first.id))
                        .await?;
                    Ok(parse_api_tracks_array(json.get("data")))
                } else {
                    Ok(Vec::new())
                }
            }
            _ => {
                let json = self
                    .public_get(&format!("/search/track?q={encoded}&limit={lim}"))
                    .await?;
                Ok(parse_api_tracks_array(json.get("data")))
            }
        }
    }

    /// Поиск альбомов через публичный API Deezer.
    pub async fn search_albums(&self, query: &str, limit: usize) -> Result<Vec<AlbumItem>, String> {
        let q = query.trim();
        if q.is_empty() {
            return Ok(Vec::new());
        }
        let lim = limit.clamp(1, 100);
        let encoded = urlencoding::encode(q);
        let json = self
            .public_get(&format!("/search/album?q={encoded}&limit={lim}"))
            .await?;
        Ok(parse_items_array(json.get("data"), parse_album_item))
    }

    /// Поиск плейлистов через публичный API Deezer.
    pub async fn search_playlists(&self, query: &str, limit: usize) -> Result<Vec<PlaylistItem>, String> {
        let q = query.trim();
        if q.is_empty() {
            return Ok(Vec::new());
        }
        let lim = limit.clamp(1, 100);
        let encoded = urlencoding::encode(q);
        let json = self
            .public_get(&format!("/search/playlist?q={encoded}&limit={lim}"))
            .await?;
        Ok(parse_items_array(json.get("data"), parse_playlist_item))
    }

    /// Получить трек по ID (сначала `gw-light.php` `song.getData` для `track_token`, затем fallback на публичный API).
    pub async fn track_by_id(&self, arl: &str, track_id: &str) -> Result<Track, String> {
        let id = track_id.trim();
        if id.is_empty() {
            return Err("Пустой ID трека".to_string());
        }

        if !arl.trim().is_empty()
            && let Ok(res) = self
                .gw_call(arl, "song.getData", json!({ "sng_id": id }))
                .await
                && let Some(track) = parse_gw_track(&res) {
                    return Ok(track);
                }

        let json = self
            .public_get(&format!("/track/{}", urlencoding::encode(id)))
            .await?;
        parse_api_track(&json).ok_or_else(|| format!("Трек {id} не найден в Deezer"))
    }

    /// Персональный поток Deezer Flow с поддержкой настроения.
    pub async fn flow(&self, arl: &str, mood: FlowMood) -> Result<Vec<Track>, String> {
        let session = self.get_user_data(arl, false).await?;

        let mut body = Map::new();
        body.insert("user_id".to_string(), json!(session.user_id));
        if let Some(config_id) = mood.deezer_config_id() {
            body.insert("config_id".to_string(), json!(config_id));
        }

        if let Ok(res) = self
            .gw_call(arl, "radio.getUserRadio", Value::Object(body))
            .await
        {
            let tracks = parse_gw_tracks_array(res.get("data"));
            if !tracks.is_empty() {
                return Ok(tracks);
            }
        }

        let json = self
            .public_get(&format!("/user/{}/flow?limit=40", session.user_id))
            .await?;
        Ok(parse_api_tracks_array(json.get("data")))
    }

    /// Похожие треки (радио по треку) с откатом на похожих исполнителей.
    pub async fn similar_tracks(
        &self,
        arl: &str,
        track_id: &str,
        artist_id: &str,
    ) -> Result<Vec<Track>, String> {
        let tid = track_id.trim();
        let aid = artist_id.trim();

        if !arl.trim().is_empty() && !tid.is_empty()
            && let Ok(res) = self
                .gw_call(
                    arl,
                    "song.getSearchTrackMix",
                    json!({
                        "sng_id": tid,
                        "start_with_input_track": "false",
                    }),
                )
                .await
            {
                let tracks: Vec<Track> = parse_gw_tracks_array(res.get("data"))
                    .into_iter()
                    .filter(|t| t.id != tid)
                    .collect();
                if !tracks.is_empty() {
                    return Ok(tracks);
                }
            }

        if aid.is_empty() {
            return Ok(Vec::new());
        }

        let mut collected = Vec::new();
        let mut seen: HashSet<String> = HashSet::new();
        if !tid.is_empty() {
            seen.insert(tid.to_string());
        }

        if let Ok(related_json) = self
            .public_get(&format!("/artist/{}/related?limit=5", urlencoding::encode(aid)))
            .await
            && let Some(artists) = related_json.get("data").and_then(Value::as_array) {
                for artist in artists.iter().take(3) {
                    let rel_id = json_id(artist.get("id"));
                    if rel_id.is_empty() {
                        continue;
                    }
                    if let Ok((top, _)) = self.artist_top(&rel_id).await {
                        for track in top.into_iter().take(6) {
                            if seen.insert(track.id.clone()) {
                                collected.push(track);
                            }
                        }
                    }
                }
            }

        if collected.is_empty()
            && let Ok((top, _)) = self.artist_top(aid).await {
                for track in top {
                    if seen.insert(track.id.clone()) {
                        collected.push(track);
                    }
                }
            }

        Ok(collected)
    }

    /// Любимые треки пользователя через `gw-light.php` `favorite_song.getList` (работает для приватных профилей).
    pub async fn liked_tracks(&self, arl: &str, limit: usize) -> Result<(Vec<Track>, usize), String> {
        let session = self.get_user_data(arl, false).await?;
        let nb = limit.clamp(1, 2000);
        let res = self
            .gw_call(
                arl,
                "favorite_song.getList",
                json!({
                    "user_id": session.user_id,
                    "nb": nb,
                    "start": 0,
                }),
            )
            .await?;

        let tracks = parse_gw_tracks_array(res.get("data"));
        let total = json_u64(res.get("total"))
            .max(json_u64(res.get("count"))) as usize;
        let total = if total == 0 { tracks.len() } else { total };
        Ok((tracks, total))
    }

    /// Плейлисты пользователя (`deezer.pageProfile` с откатом на публичный API).
    pub async fn user_playlists(&self, arl: &str) -> Result<Vec<PlaylistItem>, String> {
        let session = self.get_user_data(arl, false).await?;

        if let Ok(res) = self
            .gw_call(
                arl,
                "deezer.pageProfile",
                json!({
                    "user_id": session.user_id,
                    "tab": "playlists",
                    "nb": 100,
                }),
            )
            .await
        {
            let data = res
                .get("TAB")
                .and_then(|t| t.get("playlists"))
                .and_then(|p| p.get("data"));
            let items = parse_items_array(data, parse_playlist_item);
            if !items.is_empty() {
                return Ok(items);
            }
        }

        let json = self
            .public_get(&format!("/user/{}/playlists?limit=100", session.user_id))
            .await?;
        Ok(parse_items_array(json.get("data"), parse_playlist_item))
    }

    /// Любимые альбомы пользователя (`deezer.pageProfile` с откатом на публичный API).
    pub async fn liked_albums(&self, arl: &str) -> Result<Vec<AlbumItem>, String> {
        let session = self.get_user_data(arl, false).await?;

        if let Ok(res) = self
            .gw_call(
                arl,
                "deezer.pageProfile",
                json!({
                    "user_id": session.user_id,
                    "tab": "albums",
                    "nb": 100,
                }),
            )
            .await
        {
            let data = res
                .get("TAB")
                .and_then(|t| t.get("albums"))
                .and_then(|a| a.get("data"));
            let items = parse_items_array(data, parse_album_item);
            if !items.is_empty() {
                return Ok(items);
            }
        }

        let json = self
            .public_get(&format!("/user/{}/albums?limit=100", session.user_id))
            .await?;
        Ok(parse_items_array(json.get("data"), parse_album_item))
    }

    /// Любимые исполнители пользователя (`deezer.pageProfile` с откатом на публичный API).
    pub async fn liked_artists(&self, arl: &str) -> Result<Vec<ArtistItem>, String> {
        let session = self.get_user_data(arl, false).await?;

        if let Ok(res) = self
            .gw_call(
                arl,
                "deezer.pageProfile",
                json!({
                    "user_id": session.user_id,
                    "tab": "artists",
                    "nb": 100,
                }),
            )
            .await
        {
            let data = res
                .get("TAB")
                .and_then(|t| t.get("artists"))
                .and_then(|a| a.get("data"));
            let items = parse_items_array(data, parse_artist_item);
            if !items.is_empty() {
                return Ok(items);
            }
        }

        let json = self
            .public_get(&format!("/user/{}/artists?limit=100", session.user_id))
            .await?;
        Ok(parse_items_array(json.get("data"), parse_artist_item))
    }

    /// Треки плейлиста (`deezer.pagePlaylist` для приватных плейлистов с откатом на публичный API).
    pub async fn playlist_tracks(
        &self,
        arl: &str,
        playlist_id: &str,
    ) -> Result<(Vec<Track>, String), String> {
        let pid = playlist_id.trim();
        if pid.is_empty() {
            return Err("Пустой ID плейлиста".to_string());
        }

        if !arl.trim().is_empty()
            && let Ok(res) = self
                .gw_call(
                    arl,
                    "deezer.pagePlaylist",
                    json!({
                        "playlist_id": pid,
                        "lang": "ru",
                        "nb": 500,
                        "start": 0,
                        "tab": 0,
                        "tags": true,
                        "header": true,
                    }),
                )
                .await
            {
                let title = json_str(res.get("DATA").and_then(|d| d.get("TITLE")));
                let tracks = parse_gw_tracks_array(res.get("SONGS").and_then(|s| s.get("data")));
                if !tracks.is_empty() || !title.is_empty() {
                    return Ok((tracks, title));
                }
            }

        let json = self
            .public_get(&format!("/playlist/{}", urlencoding::encode(pid)))
            .await?;
        let title = json_str(json.get("title"));
        let tracks = parse_api_tracks_array(json.get("tracks").and_then(|t| t.get("data")));
        Ok((tracks, title))
    }

    /// Треки альбома через публичный API Deezer.
    pub async fn album_tracks(&self, album_id: &str) -> Result<(Vec<Track>, String), String> {
        let aid = album_id.trim();
        if aid.is_empty() {
            return Err("Пустой ID альбома".to_string());
        }

        let json = self
            .public_get(&format!("/album/{}", urlencoding::encode(aid)))
            .await?;
        let title = json_str(json.get("title"));
        let cover = pick_api_cover(&json);
        let album_artist = json_str(json.get("artist").and_then(|a| a.get("name")));
        let album_artist_id = json_id(json.get("artist").and_then(|a| a.get("id")));

        let mut tracks = parse_api_tracks_array(json.get("tracks").and_then(|t| t.get("data")));
        for track in &mut tracks {
            if track.album.is_empty() {
                track.album = title.clone();
            }
            if track.album_id.is_empty() {
                track.album_id = aid.to_string();
            }
            if track.art.is_empty() && !cover.is_empty() {
                track.art = cover.clone();
            }
            if track.author.is_empty() && !album_artist.is_empty() {
                track.author = album_artist.clone();
            }
            if track.artist_id.is_empty() && !album_artist_id.is_empty() {
                track.artist_id = album_artist_id.clone();
            }
        }

        Ok((tracks, title))
    }

    /// Топ треков исполнителя через публичный API Deezer.
    pub async fn artist_top(&self, artist_id: &str) -> Result<(Vec<Track>, String), String> {
        let aid = artist_id.trim();
        if aid.is_empty() {
            return Err("Пустой ID исполнителя".to_string());
        }
        let encoded = urlencoding::encode(aid);
        let info = self.public_get(&format!("/artist/{encoded}")).await?;
        let name = json_str(info.get("name"));

        let top = self
            .public_get(&format!("/artist/{encoded}/top?limit=50"))
            .await?;
        let tracks = parse_api_tracks_array(top.get("data"));
        Ok((tracks, name))
    }

    /// Чарт популярных треков Deezer.
    pub async fn chart_tracks(&self) -> Result<Vec<Track>, String> {
        let json = self.public_get("/chart/0/tracks?limit=50").await?;
        Ok(parse_api_tracks_array(json.get("data")))
    }

    /// Добавить или убрать трек из любимых (`favorite_song.add` / `favorite_song.remove`).
    pub async fn like_track(&self, arl: &str, track_id: &str, liked: bool) -> Result<(), String> {
        let tid = track_id.trim();
        if tid.is_empty() {
            return Err("Пустой ID трека".to_string());
        }
        let method = if liked {
            "favorite_song.add"
        } else {
            "favorite_song.remove"
        };
        self.gw_call(arl, method, json!({ "SNG_ID": tid })).await?;
        Ok(())
    }
}

/// URL обложки альбома/трека по MD5-хэшу `ALB_PICTURE` (500x500 JPEG, <= 2 МБ).
pub fn cover_url_from_md5(md5: &str) -> String {
    let trimmed = md5.trim();
    if trimmed.is_empty() {
        String::new()
    } else {
        format!("https://e-cdns-images.dzcdn.net/images/cover/{trimmed}/500x500-000000-80-0-0.jpg")
    }
}

fn image_url_from_md5(kind: &str, md5: &str) -> String {
    let trimmed = md5.trim();
    if trimmed.is_empty() {
        String::new()
    } else {
        let folder = match kind.trim() {
            "playlist" => "playlist",
            "artist" => "artist",
            "user" => "user",
            _ => "cover",
        };
        format!("https://e-cdns-images.dzcdn.net/images/{folder}/{trimmed}/500x500-000000-80-0-0.jpg")
    }
}

fn pick_api_cover(obj: &Value) -> String {
    for key in ["cover_big", "cover_medium", "cover", "cover_xl", "cover_small"] {
        let val = json_str(obj.get(key));
        if !val.is_empty() {
            return val;
        }
    }
    String::new()
}

fn pick_api_picture(obj: &Value) -> String {
    for key in [
        "picture_big",
        "picture_medium",
        "picture",
        "picture_xl",
        "picture_small",
    ] {
        let val = json_str(obj.get(key));
        if !val.is_empty() {
            return val;
        }
    }
    String::new()
}

fn extract_sid_cookie(headers: &reqwest::header::HeaderMap) -> Option<String> {
    for val in headers.get_all(SET_COOKIE) {
        if let Ok(s) = val.to_str()
            && let Some(first_part) = s.split(';').next()
                && let Some((name, value)) = first_part.split_once('=')
                    && name.trim().eq_ignore_ascii_case("sid") {
                        let v = value.trim();
                        if !v.is_empty() {
                            return Some(v.to_string());
                        }
                    }
    }
    None
}

fn is_invalid_token_error(json: &Value) -> bool {
    let Some(err) = json.get("error").and_then(Value::as_object) else {
        return false;
    };
    if err.contains_key("VALID_TOKEN_REQUIRED") || err.contains_key("NEED_API_AUTH_REQUIRED") {
        return true;
    }
    err.iter().any(|(k, v)| {
        let kl = k.to_ascii_lowercase();
        let vl = v.as_str().unwrap_or("").to_ascii_lowercase();
        kl.contains("token") || vl.contains("csrf") || vl.contains("valid_token")
    })
}

fn extract_gw_error(json: &Value) -> Option<String> {
    match json.get("error") {
        Some(Value::Object(map)) if !map.is_empty() => {
            let parts: Vec<String> = map
                .iter()
                .map(|(k, v)| match v.as_str() {
                    Some(s) if !s.is_empty() => format!("{k}: {s}"),
                    _ => k.clone(),
                })
                .collect();
            Some(parts.join(", "))
        }
        Some(Value::Array(arr)) if !arr.is_empty() => {
            let parts: Vec<String> = arr
                .iter()
                .filter_map(|v| v.as_str().map(ToString::to_string))
                .collect();
            if parts.is_empty() {
                Some(format!("{arr:?}"))
            } else {
                Some(parts.join(", "))
            }
        }
        _ => None,
    }
}

fn extract_media_error_code(json: &Value) -> Option<u64> {
    json.get("data")
        .and_then(Value::as_array)
        .and_then(|arr| arr.first())
        .and_then(|item| item.get("errors"))
        .and_then(Value::as_array)
        .and_then(|errs| errs.first())
        .and_then(|e| e.get("code"))
        .and_then(Value::as_u64)
}

/// Разбор ответа `deezer.getUserData`.
pub fn parse_user_data(json: &Value) -> Result<DeezerSession, String> {
    let results = json
        .get("results")
        .ok_or_else(|| "Пустой ответ Deezer getUserData".to_string())?;
    let user = results
        .get("USER")
        .ok_or_else(|| "Отсутствует блок USER в ответе Deezer".to_string())?;

    let user_id = json_u64(user.get("USER_ID"));
    if user_id == 0 {
        return Err("Неверный или устаревший ARL-токен Deezer".to_string());
    }

    let blog_name = json_str(user.get("BLOG_NAME"));
    let name = json_str(user.get("NAME"));
    let email = json_str(user.get("EMAIL"));
    let display_name = if !blog_name.is_empty() {
        blog_name
    } else if !name.is_empty() {
        name
    } else {
        email.clone()
    };

    let country = {
        let c = json_str(results.get("COUNTRY"));
        if !c.is_empty() {
            c
        } else {
            json_str(user.get("COUNTRY"))
        }
    };

    let api_token = json_str(results.get("checkForm"));
    let options = user.get("OPTIONS");
    let license_token = json_str(options.and_then(|o| o.get("license_token")));
    let can_stream_hq = json_bool(options.and_then(|o| o.get("web_hq")))
        || json_bool(options.and_then(|o| o.get("mobile_hq")));
    let can_stream_lossless = json_bool(options.and_then(|o| o.get("web_lossless")))
        || json_bool(options.and_then(|o| o.get("mobile_lossless")));

    Ok(DeezerSession {
        user_id,
        display_name,
        email,
        country,
        api_token,
        license_token,
        can_stream_hq,
        can_stream_lossless,
    })
}

/// Разбор ответа `media.deezer.com/v1/get_url`.
pub fn parse_media_url_response(track_id: &str, json: &Value) -> Result<StreamInfo, String> {
    let first = json
        .get("data")
        .and_then(Value::as_array)
        .and_then(|arr| arr.first());

    if let Some(item) = first {
        if let Some(media0) = item
            .get("media")
            .and_then(Value::as_array)
            .and_then(|m| m.first())
        {
            let url = media0
                .get("sources")
                .and_then(Value::as_array)
                .and_then(|sources| sources.first())
                .map(|s| json_str(s.get("url")))
                .unwrap_or_default();

            if !url.is_empty() {
                let format = {
                    let f = json_str(media0.get("format"));
                    if f.is_empty() {
                        "MP3_128".to_string()
                    } else {
                        f
                    }
                };
                let cipher_type = json_str(media0.get("cipher").and_then(|c| c.get("type")));
                let encrypted = !cipher_type.eq_ignore_ascii_case("NONE");

                return Ok(StreamInfo {
                    track_id: track_id.to_string(),
                    url,
                    format,
                    encrypted,
                });
            }
        }

        if let Some(err_obj) = item
            .get("errors")
            .and_then(Value::as_array)
            .and_then(|errs| errs.first())
        {
            let msg = json_str(err_obj.get("message"));
            let code = json_u64(err_obj.get("code"));
            if !msg.is_empty() {
                return Err(format!(
                    "Трек недоступен для полного воспроизведения (проверьте подписку Deezer или регион/VPN): {msg} (код {code})"
                ));
            }
        }
    }

    Err(
        "Трек недоступен для полного воспроизведения (проверьте подписку Deezer или регион/VPN)"
            .to_string(),
    )
}

/// Разбор объекта трека из приватного `gw-light.php`.
pub fn parse_gw_track(v: &Value) -> Option<Track> {
    let id = json_id(v.get("SNG_ID"));
    if id.is_empty() {
        return None;
    }

    let title = json_str(v.get("SNG_TITLE"));
    let mut author = json_str(v.get("ART_NAME"));
    if author.is_empty()
        && let Some(artists) = v.get("ARTISTS").and_then(Value::as_array) {
            let names: Vec<String> = artists
                .iter()
                .map(|a| json_str(a.get("ART_NAME")))
                .filter(|s| !s.is_empty())
                .collect();
            author = names.join(", ");
        }

    let album = json_str(v.get("ALB_TITLE"));
    let art = cover_url_from_md5(&json_str(v.get("ALB_PICTURE")));
    let duration = json_u64(v.get("DURATION"));
    let album_id = json_id(v.get("ALB_ID"));
    let artist_id = json_id(v.get("ART_ID"));
    let track_token = json_str(v.get("TRACK_TOKEN"));
    let preview_url = v
        .get("MEDIA")
        .and_then(Value::as_array)
        .and_then(|arr| arr.first())
        .map(|m| json_str(m.get("HREF")))
        .unwrap_or_default();

    Some(Track {
        url: format!("https://www.deezer.com/track/{id}"),
        id,
        title,
        author,
        album,
        art,
        duration,
        updated: None,
        album_id,
        artist_id,
        track_token,
        preview_url,
    })
}

/// Разбор объекта трека из публичного `api.deezer.com`.
pub fn parse_api_track(v: &Value) -> Option<Track> {
    let id = json_id(v.get("id"));
    if id.is_empty() {
        return None;
    }

    let title = json_str(v.get("title"));
    let artist_obj = v.get("artist");
    let author = json_str(artist_obj.and_then(|a| a.get("name")));
    let artist_id = json_id(artist_obj.and_then(|a| a.get("id")));

    let album_obj = v.get("album");
    let album = json_str(album_obj.and_then(|a| a.get("title")));
    let album_id = json_id(album_obj.and_then(|a| a.get("id")));
    let art = album_obj.map(pick_api_cover).unwrap_or_default();

    let duration = json_u64(v.get("duration"));
    let preview_url = json_str(v.get("preview"));
    let url = {
        let link = json_str(v.get("link"));
        if link.is_empty() {
            format!("https://www.deezer.com/track/{id}")
        } else {
            link
        }
    };

    Some(Track {
        id,
        title,
        author,
        album,
        art,
        url,
        duration,
        updated: None,
        album_id,
        artist_id,
        track_token: String::new(),
        preview_url,
    })
}

/// Разбор элемента плейлиста (поддерживает форматы `gw-light.php` и `api.deezer.com`).
pub fn parse_playlist_item(v: &Value) -> Option<PlaylistItem> {
    let gw_id = json_id(v.get("PLAYLIST_ID"));
    if !gw_id.is_empty() {
        let title = json_str(v.get("TITLE"));
        let author = {
            let p = json_str(v.get("PARENT_USERNAME"));
            if !p.is_empty() {
                p
            } else {
                json_str(v.get("USERNAME"))
            }
        };
        let pic_md5 = json_str(v.get("PLAYLIST_PICTURE"));
        let pic_type = {
            let t = json_str(v.get("PICTURE_TYPE"));
            if t.is_empty() { "playlist".to_string() } else { t }
        };
        let thumb = image_url_from_md5(&pic_type, &pic_md5);
        let nb = json_u64(v.get("NB_SONG")).max(json_u64(v.get("NB_TRACKS")));
        let liked = json_bool(v.get("IS_LOVED_TRACK")) || json_id(v.get("TYPE")) == "4";
        return Some(PlaylistItem {
            id: gw_id,
            title,
            author,
            thumb,
            count: if nb > 0 { nb.to_string() } else { String::new() },
            generated: false,
            liked,
            track_count: if nb > 0 { Some(nb) } else { None },
        });
    }

    let api_id = json_id(v.get("id"));
    if api_id.is_empty() {
        return None;
    }
    let title = json_str(v.get("title"));
    let author = json_str(v.get("user").and_then(|u| u.get("name")));
    let thumb = pick_api_picture(v);
    let nb = json_u64(v.get("nb_tracks"));
    let liked = json_bool(v.get("is_loved_track"));

    Some(PlaylistItem {
        id: api_id,
        title,
        author,
        thumb,
        count: if nb > 0 { nb.to_string() } else { String::new() },
        generated: false,
        liked,
        track_count: if nb > 0 { Some(nb) } else { None },
    })
}

/// Разбор элемента альбома (поддерживает форматы `gw-light.php` и `api.deezer.com`).
pub fn parse_album_item(v: &Value) -> Option<AlbumItem> {
    let gw_id = json_id(v.get("ALB_ID"));
    if !gw_id.is_empty() {
        let title = json_str(v.get("ALB_TITLE"));
        let author = json_str(v.get("ART_NAME"));
        let thumb = cover_url_from_md5(&json_str(v.get("ALB_PICTURE")));
        let nb = json_u64(v.get("NUMBER_TRACK")).max(json_u64(v.get("NB_SONG")));
        return Some(AlbumItem {
            id: gw_id,
            title,
            author,
            thumb,
            count: if nb > 0 { nb.to_string() } else { String::new() },
        });
    }

    let api_id = json_id(v.get("id"));
    if api_id.is_empty() {
        return None;
    }
    let title = json_str(v.get("title"));
    let author = json_str(v.get("artist").and_then(|a| a.get("name")));
    let thumb = pick_api_cover(v);
    let nb = json_u64(v.get("nb_tracks"));

    Some(AlbumItem {
        id: api_id,
        title,
        author,
        thumb,
        count: if nb > 0 { nb.to_string() } else { String::new() },
    })
}

/// Разбор элемента исполнителя (поддерживает форматы `gw-light.php` и `api.deezer.com`).
pub fn parse_artist_item(v: &Value) -> Option<ArtistItem> {
    let gw_id = json_id(v.get("ART_ID"));
    if !gw_id.is_empty() {
        let title = json_str(v.get("ART_NAME"));
        let thumb = image_url_from_md5("artist", &json_str(v.get("ART_PICTURE")));
        return Some(ArtistItem {
            id: gw_id,
            title,
            thumb,
        });
    }

    let api_id = json_id(v.get("id"));
    if api_id.is_empty() {
        return None;
    }
    let title = json_str(v.get("name"));
    let thumb = pick_api_picture(v);

    Some(ArtistItem {
        id: api_id,
        title,
        thumb,
    })
}

fn parse_gw_tracks_array(val: Option<&Value>) -> Vec<Track> {
    parse_items_array(val, parse_gw_track)
}

fn parse_api_tracks_array(val: Option<&Value>) -> Vec<Track> {
    parse_items_array(val, parse_api_track)
}

fn parse_items_array<T>(val: Option<&Value>, parser: fn(&Value) -> Option<T>) -> Vec<T> {
    val.and_then(Value::as_array)
        .map(|arr| arr.iter().filter_map(parser).collect())
        .unwrap_or_default()
}

fn json_str(v: Option<&Value>) -> String {
    v.and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or("")
        .to_string()
}

fn json_id(v: Option<&Value>) -> String {
    match v {
        Some(Value::String(s)) => s.trim().to_string(),
        Some(Value::Number(n)) => n.to_string(),
        _ => String::new(),
    }
}

fn json_u64(v: Option<&Value>) -> u64 {
    match v {
        Some(Value::Number(n)) => n.as_u64().unwrap_or(0),
        Some(Value::String(s)) => s.trim().parse::<u64>().unwrap_or(0),
        _ => 0,
    }
}

fn json_bool(v: Option<&Value>) -> bool {
    match v {
        Some(Value::Bool(b)) => *b,
        Some(Value::Number(n)) => n.as_u64().unwrap_or(0) != 0,
        Some(Value::String(s)) => matches!(s.trim().to_ascii_lowercase().as_str(), "1" | "true"),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_parse_gw_track() {
        let raw = json!({
            "SNG_ID": "3135556",
            "SNG_TITLE": "Harder, Better, Faster, Stronger",
            "ART_ID": "27",
            "ART_NAME": "Daft Punk",
            "ALB_ID": "302127",
            "ALB_TITLE": "Discovery",
            "ALB_PICTURE": "2e018122cb56986277102d2041a592c8",
            "DURATION": "224",
            "TRACK_TOKEN": "AAAAAWtesttoken123",
            "MEDIA": [
                { "TYPE": "preview", "HREF": "https://cdns-preview.dzcdn.net/test.mp3" }
            ]
        });

        let track = parse_gw_track(&raw).expect("gw track must parse");
        assert_eq!(track.id, "3135556");
        assert_eq!(track.title, "Harder, Better, Faster, Stronger");
        assert_eq!(track.author, "Daft Punk");
        assert_eq!(track.album, "Discovery");
        assert_eq!(
            track.art,
            "https://e-cdns-images.dzcdn.net/images/cover/2e018122cb56986277102d2041a592c8/500x500-000000-80-0-0.jpg"
        );
        assert_eq!(track.url, "https://www.deezer.com/track/3135556");
        assert_eq!(track.duration, 224);
        assert_eq!(track.album_id, "302127");
        assert_eq!(track.artist_id, "27");
        assert_eq!(track.track_token, "AAAAAWtesttoken123");
        assert_eq!(track.preview_url, "https://cdns-preview.dzcdn.net/test.mp3");
    }

    #[test]
    fn test_parse_api_track() {
        let raw = json!({
            "id": 3135556,
            "title": "Harder, Better, Faster, Stronger",
            "link": "https://www.deezer.com/track/3135556",
            "duration": 224,
            "preview": "https://cdns-preview.dzcdn.net/test.mp3",
            "artist": {
                "id": 27,
                "name": "Daft Punk"
            },
            "album": {
                "id": 302127,
                "title": "Discovery",
                "cover": "https://api.deezer.com/album/302127/image",
                "cover_medium": "https://e-cdns-images.dzcdn.net/images/cover/abc/250x250.jpg",
                "cover_big": "https://e-cdns-images.dzcdn.net/images/cover/abc/500x500.jpg"
            }
        });

        let track = parse_api_track(&raw).expect("api track must parse");
        assert_eq!(track.id, "3135556");
        assert_eq!(track.title, "Harder, Better, Faster, Stronger");
        assert_eq!(track.author, "Daft Punk");
        assert_eq!(track.album, "Discovery");
        assert_eq!(
            track.art,
            "https://e-cdns-images.dzcdn.net/images/cover/abc/500x500.jpg"
        );
        assert_eq!(track.duration, 224);
        assert_eq!(track.artist_id, "27");
        assert_eq!(track.album_id, "302127");
        assert_eq!(track.preview_url, "https://cdns-preview.dzcdn.net/test.mp3");
    }

    #[test]
    fn test_parse_user_data_valid_and_invalid() {
        let valid = json!({
            "error": [],
            "results": {
                "COUNTRY": "FR",
                "checkForm": "csrf_token_abc",
                "USER": {
                    "USER_ID": 123456789,
                    "BLOG_NAME": "DaftFan",
                    "EMAIL": "fan@example.com",
                    "OPTIONS": {
                        "license_token": "lic_xyz_999",
                        "web_hq": true,
                        "mobile_hq": false,
                        "web_lossless": true,
                        "mobile_lossless": false
                    }
                }
            }
        });

        let session = parse_user_data(&valid).expect("valid user data");
        assert_eq!(session.user_id, 123456789);
        assert_eq!(session.display_name, "DaftFan");
        assert_eq!(session.email, "fan@example.com");
        assert_eq!(session.country, "FR");
        assert_eq!(session.api_token, "csrf_token_abc");
        assert_eq!(session.license_token, "lic_xyz_999");
        assert!(session.can_stream_hq);
        assert!(session.can_stream_lossless);

        let invalid = json!({
            "error": [],
            "results": {
                "USER": {
                    "USER_ID": 0
                }
            }
        });
        let err = parse_user_data(&invalid).unwrap_err();
        assert_eq!(err, "Неверный или устаревший ARL-токен Deezer");
    }

    #[test]
    fn test_parse_media_url_response_success_and_error() {
        let ok_encrypted = json!({
            "data": [{
                "media": [{
                    "media_type": "FULL",
                    "cipher": { "type": "BF_CBC_STRIPE" },
                    "format": "FLAC",
                    "sources": [{ "url": "https://e-cdns-proxy.dzcdn.net/mobile/1/stream.flac", "provider": "ak" }]
                }]
            }]
        });

        let info = parse_media_url_response("3135556", &ok_encrypted).expect("stream info");
        assert_eq!(info.track_id, "3135556");
        assert_eq!(info.url, "https://e-cdns-proxy.dzcdn.net/mobile/1/stream.flac");
        assert_eq!(info.format, "FLAC");
        assert!(info.encrypted);

        let ok_plain = json!({
            "data": [{
                "media": [{
                    "media_type": "FULL",
                    "cipher": { "type": "NONE" },
                    "format": "MP3_128",
                    "sources": [{ "url": "https://e-cdns-proxy.dzcdn.net/plain.mp3" }]
                }]
            }]
        });
        let plain = parse_media_url_response("3135556", &ok_plain).expect("plain stream");
        assert!(!plain.encrypted);
        assert_eq!(plain.format, "MP3_128");

        let err_resp = json!({
            "data": [{
                "errors": [{ "code": 2001, "message": "Track not available in your country" }]
            }]
        });
        let err = parse_media_url_response("3135556", &err_resp).unwrap_err();
        assert!(err.contains("Трек недоступен для полного воспроизведения"));
        assert!(err.contains("2001"));

        let empty_resp = json!({ "data": [{ "media": [] }] });
        let err2 = parse_media_url_response("3135556", &empty_resp).unwrap_err();
        assert!(err2.contains("Трек недоступен для полного воспроизведения"));
    }

    #[test]
    fn test_parse_playlist_item() {
        let gw_pl = json!({
            "PLAYLIST_ID": "908622995",
            "TITLE": "Любимые треки",
            "PARENT_USERNAME": "DaftFan",
            "PLAYLIST_PICTURE": "1234567890abcdef",
            "PICTURE_TYPE": "playlist",
            "NB_SONG": 42,
            "IS_LOVED_TRACK": true
        });
        let item = parse_playlist_item(&gw_pl).expect("gw playlist");
        assert_eq!(item.id, "908622995");
        assert_eq!(item.title, "Любимые треки");
        assert_eq!(item.author, "DaftFan");
        assert_eq!(
            item.thumb,
            "https://e-cdns-images.dzcdn.net/images/playlist/1234567890abcdef/500x500-000000-80-0-0.jpg"
        );
        assert_eq!(item.count, "42");
        assert_eq!(item.track_count, Some(42));
        assert!(item.liked);

        let api_pl = json!({
            "id": 908622995,
            "title": "Chill Mix",
            "nb_tracks": 15,
            "picture_big": "https://e-cdns-images.dzcdn.net/images/playlist/xyz/500x500.jpg",
            "user": { "name": "Deezer" }
        });
        let item2 = parse_playlist_item(&api_pl).expect("api playlist");
        assert_eq!(item2.id, "908622995");
        assert_eq!(item2.title, "Chill Mix");
        assert_eq!(item2.author, "Deezer");
        assert_eq!(item2.count, "15");
        assert_eq!(item2.track_count, Some(15));
        assert!(!item2.liked);
    }

    #[test]
    fn test_parse_album_and_artist_items() {
        let gw_album = json!({
            "ALB_ID": "302127",
            "ALB_TITLE": "Discovery",
            "ART_NAME": "Daft Punk",
            "ALB_PICTURE": "2e018122cb56986277102d2041a592c8",
            "NUMBER_TRACK": "14"
        });
        let alb = parse_album_item(&gw_album).expect("gw album");
        assert_eq!(alb.id, "302127");
        assert_eq!(alb.title, "Discovery");
        assert_eq!(alb.author, "Daft Punk");
        assert_eq!(alb.count, "14");
        assert!(alb.thumb.contains("2e018122cb56986277102d2041a592c8"));

        let api_album = json!({
            "id": 302127,
            "title": "Discovery",
            "nb_tracks": 14,
            "cover_big": "https://e-cdns-images.dzcdn.net/images/cover/abc/500x500.jpg",
            "artist": { "name": "Daft Punk" }
        });
        let alb2 = parse_album_item(&api_album).expect("api album");
        assert_eq!(alb2.id, "302127");
        assert_eq!(alb2.author, "Daft Punk");
        assert_eq!(alb2.count, "14");

        let gw_artist = json!({
            "ART_ID": "27",
            "ART_NAME": "Daft Punk",
            "ART_PICTURE": "f2bc007e9133c946ac3c3907ddc5d2ea"
        });
        let art = parse_artist_item(&gw_artist).expect("gw artist");
        assert_eq!(art.id, "27");
        assert_eq!(art.title, "Daft Punk");
        assert_eq!(
            art.thumb,
            "https://e-cdns-images.dzcdn.net/images/artist/f2bc007e9133c946ac3c3907ddc5d2ea/500x500-000000-80-0-0.jpg"
        );

        let api_artist = json!({
            "id": 27,
            "name": "Daft Punk",
            "picture_medium": "https://e-cdns-images.dzcdn.net/images/artist/abc/250x250.jpg"
        });
        let art2 = parse_artist_item(&api_artist).expect("api artist");
        assert_eq!(art2.id, "27");
        assert_eq!(art2.title, "Daft Punk");
        assert_eq!(
            art2.thumb,
            "https://e-cdns-images.dzcdn.net/images/artist/abc/250x250.jpg"
        );
    }
}
