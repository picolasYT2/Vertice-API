mod dashboard;
mod free_providers;
mod work;
mod platform;

use axum::body::Body;
use axum::extract::{ConnectInfo, DefaultBodyLimit, Path, Query, State};
use axum::http::{header, HeaderMap, HeaderName, HeaderValue, Method, Request, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::Router;
use bytes::Bytes;
use dashboard::{now_ms, DashboardMetrics, ModelMeta, SseObserver};
use free_providers::{
    create_free_providers, free_model_route, is_qwen_model, record_route_outcome, still_free,
    verified_free_models, verify_free_provider, FreeProvider,
};
use futures_util::StreamExt;
use rand::RngCore;
use reqwest::Client;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use subtle::ConstantTimeEq;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{ChildStdin, Command};
use tokio::sync::{oneshot, Mutex, Semaphore};
use tower_http::cors::{Any, CorsLayer};
use url::Url;
use work::{extract_work_owner, WorkError, WorkService};

const MAX_REQUEST_BYTES: usize = 1024 * 1024;
const CATALOG_TTL_MS: u64 = 30_000;
// How long an expired but healthy catalog may be served while it refreshes in the background.
const CATALOG_STALE_MS: u64 = 10 * 60_000;
const GPT_ALIAS: &str = "gpt6";
const GPT_MODEL: &str = "gpt-6";
const GPT_RETRY_DELAYS_MS: &[u64] = &[500, 1500];
const GPT_RETRY_STATUSES: &[u16] = &[500, 502, 503, 504];
const OVH_BASE: &str = "https://oai.endpoints.kepler.ai.cloud.ovh.net/v1/";
const NEMOTRON_MODEL: &str = "nemotron3-omni-30b";
const PUTER_MODEL: &str = "deepseek/deepseek-v4.1-flash";
const PUTER_PUBLIC_ID: &str = "puter/deepseek-v4.1-flash";
const ADMIN_SESSION_MS: u64 = 8 * 60 * 60_000;
const MODEL_TEST_COOLDOWN_MS: u64 = 15 * 60_000;

#[derive(Clone)]
struct ApiError {
    status: u16,
    code: String,
    message: String,
    headers: Vec<(String, String)>,
}

impl ApiError {
    fn new(status: u16, code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            status,
            code: code.into(),
            message: message.into(),
            headers: Vec::new(),
        }
    }

    fn with_header(mut self, k: impl Into<String>, v: impl Into<String>) -> Self {
        self.headers.push((k.into(), v.into()));
        self
    }

    fn into_response(self) -> Response {
        let typ = if self.status >= 500 {
            "server_error"
        } else if self.status == 429 {
            "rate_limit_error"
        } else {
            "invalid_request_error"
        };
        let body = serde_json::json!({
            "error": {
                "message": self.message,
                "type": typ,
                "code": self.code,
            }
        });
        let status = StatusCode::from_u16(self.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        let mut resp = (status, axum::Json(body)).into_response();
        resp.headers_mut().insert(
            header::CACHE_CONTROL,
            HeaderValue::from_static("no-store"),
        );
        for (k, v) in self.headers {
            if let (Ok(hn), Ok(hv)) = (HeaderName::from_bytes(k.as_bytes()), HeaderValue::from_str(&v)) {
                resp.headers_mut().insert(hn, hv);
            }
        }
        resp
    }
}

struct RegularCatalog {
    state: String,
    models: Vec<ModelMeta>,
    expires_at: u64,
    error: Option<String>,
}

struct RegularProvider {
    id: String,
    enabled: bool,
    url: Option<Url>,
    key: Option<String>,
    allowed_models: Option<HashSet<String>>,
    catalog: Mutex<Option<RegularCatalog>>,
    catalog_lock: Mutex<()>,
}

struct Config {
    providers: Vec<Arc<RegularProvider>>,
    host: String,
    port: u16,
    catalog_timeout_ms: u64,
    chat_timeout_ms: u64,
}

#[derive(Clone)]
struct Asset {
    content: Bytes,
    content_type: &'static str,
}

struct AdminAttempt {
    count: u32,
    until: u64,
}

struct KadoState {
    configured: bool,
    key: String,
    user: String,
    ready: bool,
    plain: String,
    stream: String,
    // One request at a time; the permit is released even if the client disconnects.
    slot: Arc<Semaphore>,
}

struct FreepiState {
    configured: bool,
    key: String,
    ready: bool,
    plain: String,
    stream: String,
    // One request at a time; the permit is released even if the client disconnects.
    slot: Arc<Semaphore>,
}

struct VeniceGuestState {
    status: String,
    http: Option<u16>,
    detail: Option<String>,
}

struct PuterHelper {
    stdin: Mutex<ChildStdin>,
    pending: Arc<Mutex<HashMap<u64, oneshot::Sender<Result<String, String>>>>>,
    next_id: Mutex<u64>,
}

struct PuterState {
    ready: bool,
    status: String,
    day: String,
    count: u32,
    // Concurrent public requests; permits are released even if the client disconnects.
    slots: Arc<Semaphore>,
    helper: Option<Arc<PuterHelper>>,
}

#[derive(Clone, serde::Serialize)]
struct ModelTestResult {
    id: String,
    status: String,
    ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<String>,
}

#[derive(Clone, serde::Serialize)]
struct ModelTestRun {
    #[serde(rename = "startedAt")]
    started_at: u64,
    #[serde(rename = "finishedAt")]
    finished_at: Option<u64>,
    total: usize,
    results: Vec<ModelTestResult>,
}

struct SelftestState {
    running: bool,
    results: Vec<Value>,
}

pub(crate) type UnifiedCatalog = Arc<std::collections::BTreeMap<String, Vec<String>>>;

struct AppState {
    client: Client,
    config: Config,
    free_providers: Vec<Arc<FreeProvider>>,
    unified: Mutex<(u64, UnifiedCatalog)>,
    metrics: Arc<DashboardMetrics>,
    work: Arc<WorkService>,
    assets: HashMap<String, Asset>,
    opencode_config: String,
    admin_sessions: Mutex<HashMap<String, u64>>,
    admin_attempts: Mutex<HashMap<String, AdminAttempt>>,
    dashboard_regular: Mutex<HashMap<String, (String, Vec<ModelMeta>)>>,
    dashboard_refreshed: Mutex<u64>,
    model_test: Mutex<Option<ModelTestRun>>,
    kado: Mutex<KadoState>,
    freepi: Mutex<FreepiState>,
    venice: Mutex<VeniceGuestState>,
    puter: Mutex<PuterState>,
    selftest: Mutex<SelftestState>,
}

fn read_int_env(name: &str, fallback: u64, maximum: u64) -> Result<u64, String> {
    let val = match std::env::var(name) {
        Ok(s) if !s.trim().is_empty() => s
            .trim()
            .parse::<u64>()
            .map_err(|_| format!("{name} debe ser un entero entre 1 y {maximum}."))?,
        _ => fallback,
    };
    if val < 1 || val > maximum {
        return Err(format!("{name} debe ser un entero entre 1 y {maximum}."));
    }
    Ok(val)
}

fn read_config() -> Result<Config, String> {
    let mut providers = Vec::new();
    for id in ["gpt", "gemini", "nvidia", "notrack", "ovh", "aihorde", "quotum", "poixe", "smartaipi", "coretoday", "ireze"] {
        let prefix = id.to_ascii_uppercase().replace('-', "_");
        let key = if id == "nvidia" || id == "ovh" {
            std::env::var("OVH_AI_ENDPOINTS_ACCESS_TOKEN").ok()
        } else {
            std::env::var(format!("{prefix}_API_KEY")).ok()
        }
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

        let base = if id == "ireze" {
            key.as_ref().map(|_| "https://ireze.site/v1".to_string())
        } else if id == "coretoday" {
            key.as_ref().map(|_| "https://api.core.today/llm/openai/v1".to_string())
        } else if id == "smartaipi" {
            key.as_ref().map(|_| "https://api.smartaipi.com/v1".to_string())
        } else if id == "poixe" {
            key.as_ref().map(|_| "https://api.poixe.com/v1".to_string())
        } else if id == "aihorde" {
            Some("https://oai.aihorde.net/v1".to_string())
        } else if id == "notrack" {
            key.as_ref().map(|_| "https://api.notrack.ai/v1".to_string())
        } else if id == "nvidia" || id == "ovh" {
            Some(OVH_BASE.to_string())
        } else {
            std::env::var(format!("{prefix}_BASE_URL"))
                .ok()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
        };

        let filter: Vec<String> = std::env::var(format!("{prefix}_MODELS"))
            .unwrap_or_default()
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();

        if base.is_none() || (matches!(id, "duck" | "glm" | "ovh") && filter.is_empty()) {
            providers.push(Arc::new(RegularProvider {
                id: id.to_string(),
                enabled: false,
                url: None,
                key: None,
                allowed_models: None,
                catalog: Mutex::new(None),
                catalog_lock: Mutex::new(()),
            }));
            continue;
        }

        let raw_base = base.unwrap();
        let normalized = if raw_base.ends_with('/') {
            raw_base
        } else {
            format!("{raw_base}/")
        };
        let url = Url::parse(&normalized).map_err(|_| format!("URL inválida para {prefix}_BASE_URL."))?;
        if !matches!(url.scheme(), "http" | "https")
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err(format!("URL inválida para {prefix}_BASE_URL."));
        }

        let allowed_models = match id {
            "aihorde" => Some(HashSet::from([
                "koboldcpp/G4-MeroMero-26B-A4B-it-uncensored-heretic.i1-IQ4_XS".to_string(),
            ])),
            "gpt" => Some(HashSet::from([GPT_MODEL.to_string()])),
            "nvidia" => Some(HashSet::from([NEMOTRON_MODEL.to_string()])),
            "notrack" => Some(HashSet::from(["notrack-uncensored".to_string()])),
            "duck" | "glm" | "ovh" => Some(filter.into_iter().collect()),
            _ => {
                if filter.is_empty() {
                    None
                } else {
                    Some(filter.into_iter().collect())
                }
            }
        };

        providers.push(Arc::new(RegularProvider {
            id: id.to_string(),
            enabled: true,
            url: Some(url),
            key,
            allowed_models,
            catalog: Mutex::new(None),
            catalog_lock: Mutex::new(()),
        }));
    }

    Ok(Config {
        providers,
        host: std::env::var("HOST")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "127.0.0.1".to_string()),
        port: read_int_env("PORT", 8787, 65535)? as u16,
        catalog_timeout_ms: read_int_env("CATALOG_TIMEOUT_MS", 15_000, 120_000)?,
        chat_timeout_ms: read_int_env("CHAT_TIMEOUT_MS", 180_000, 600_000)?,
    })
}

fn load_assets() -> Result<(HashMap<String, Asset>, String), String> {
    let opencode_config = std::fs::read_to_string("public/opencode.json")
        .map_err(|e| format!("No se pudo leer public/opencode.json: {e}"))?;
    let specs: &[(&str, &str, &str)] = &[
        ("/home", "home.html", "text/html"),
        ("/visual.mjs", "visual.mjs", "text/javascript"),
        ("/dashboard", "dashboard.html", "text/html"),
        ("/dashboard.css", "dashboard.css", "text/css"),
        ("/dashboard-ui.mjs", "dashboard-ui.mjs", "text/javascript"),
        ("/dashboard-map.json", "dashboard-map.json", "application/json"),
        ("/home.css", "home.css", "text/css"),
        ("/opencode.json", "opencode.json", "application/json"),
        ("/home.mjs", "home.mjs", "text/javascript"),
        ("/archivo.woff2", "archivo.woff2", "font/woff2"),
        ("/inter.woff2", "inter.woff2", "font/woff2"),
        ("/playground", "playground.html", "text/html"),
        ("/playground.css", "playground.css", "text/css"),
        ("/playground.mjs", "playground.mjs", "text/javascript"),
        ("/work.mjs", "work.mjs", "text/javascript"),
        ("/work.css", "work.css", "text/css"),
        ("/chat-format.mjs", "chat-format.mjs", "text/javascript"),
        ("/markdown-it.mjs", "markdown-it.mjs", "text/javascript"),
        ("/model-openai.svg", "model-openai.svg", "image/svg+xml"),
        ("/model-gemini.svg", "model-gemini.svg", "image/svg+xml"),
        ("/model-nvidia.svg", "model-nvidia.svg", "image/svg+xml"),
        ("/model-qwen.svg", "model-qwen.svg", "image/svg+xml"),
        ("/model-claude.svg", "model-claude.svg", "image/svg+xml"),
        ("/model-cohere.svg", "model-cohere.svg", "image/svg+xml"),
        ("/model-deepseek.svg", "model-deepseek.svg", "image/svg+xml"),
        ("/model-meta.svg", "model-meta.svg", "image/svg+xml"),
        ("/model-mistral.svg", "model-mistral.svg", "image/svg+xml"),
        ("/model-reflection.svg", "model-reflection.svg", "image/svg+xml"),
        ("/model-sensenova.svg", "model-sensenova.svg", "image/svg+xml"),
        ("/model-zai.svg", "model-zai.svg", "image/svg+xml"),
    ];

    let mut map = HashMap::new();
    for &(route, file, content_type) in specs {
        if route == "/opencode.json" {
            map.insert(
                route.to_string(),
                Asset {
                    content: Bytes::from(opencode_config.as_bytes().to_vec()),
                    content_type,
                },
            );
            continue;
        }
        let raw = std::fs::read(format!("public/{file}"))
            .map_err(|e| format!("No se pudo leer public/{file}: {e}"))?;
        let content = if route == "/home" {
            let escaped = opencode_config
                .trim_end()
                .replace('&', "&amp;")
                .replace('<', "&lt;")
                .replace('>', "&gt;");
            let html = String::from_utf8_lossy(&raw).replace("<!-- OPENCODE_CONFIG -->", &escaped);
            Bytes::from(html.into_bytes())
        } else {
            Bytes::from(raw)
        };
        map.insert(route.to_string(), Asset { content, content_type });
    }
    Ok((map, opencode_config))
}

fn json_ok(val: Value) -> Response {
    let mut resp = (StatusCode::OK, axum::Json(val)).into_response();
    resp.headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    resp
}

fn json_status(status: StatusCode, val: Value) -> Response {
    let mut resp = (status, axum::Json(val)).into_response();
    resp.headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    resp
}

async fn read_json_body(headers: &HeaderMap, body: Bytes) -> Result<Value, ApiError> {
    let ct = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if !ct.to_ascii_lowercase().starts_with("application/json") {
        return Err(ApiError::new(
            415,
            "unsupported_media_type",
            "Enviá Content-Type: application/json.",
        ));
    }
    if body.len() > MAX_REQUEST_BYTES {
        return Err(
            ApiError::new(413, "request_too_large", "El cuerpo supera 1 MiB.")
                .with_header("connection", "close"),
        );
    }
    serde_json::from_slice(&body)
        .map_err(|_| ApiError::new(400, "invalid_json", "El cuerpo debe contener JSON válido."))
}

enum RouteTarget {
    Unified { name: String, routes: Vec<RouteTarget> },
    Regular {
        provider: Arc<RegularProvider>,
        model: String,
    },
    Free {
        primary: free_providers::FreeCandidate,
        fallbacks: Vec<free_providers::FreeCandidate>,
    },
}

// A public name identifies a model, while the original IDs remain private routes.
fn canonical_model(id: &str) -> String {
    let mut s = id.rsplit('/').next().unwrap_or(id).to_ascii_lowercase().replace('_', "-");
    for suffix in [":free", "-free"] {
        if s.ends_with(suffix) { s.truncate(s.len() - suffix.len()); break; }
    }
    if let Some(rest) = s.strip_prefix("officina-") { s = rest.to_string(); }
    if s == "gpt6" { return "gpt-6".to_string(); }
    // Normalize common version spellings without removing variant names.
    static VERSION: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();
    let re = VERSION.get_or_init(|| regex::Regex::new(
        r"^(deepseek-v|gpt-|claude-(?:opus|sonnet|haiku)-|gemini-|glm-)([0-9]+)-([0-9]+)(-|$)"
    ).unwrap());
    s = re.replace(&s, "$1$2.$3$4").into_owned();
    static SNAPSHOT: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();
    let date = SNAPSHOT.get_or_init(|| regex::Regex::new(r"-(?:20[0-9]{2}-[0-9]{2}-[0-9]{2}|20[0-9]{6})$").unwrap());
    s = date.replace(&s, "").into_owned();
    if s == "deepseek-v4.1-flash-latest" { s = "deepseek-v4.1-flash".to_string(); }
    if s == "deepseek-v4.1-flash-latest-uncensored" { s = "deepseek-v4.1-flash-uncensored".to_string(); }
    if s.starts_with("deepseek-v4.1-flash-") {
        for date in ["1017", "1214"] {
            let tag = format!("-{date}");
            let base = format!("deepseek-v4.1-flash{tag}");
            if s == base || s == format!("{base}-uncensored") {
                s = s.replacen(&tag, "", 1);
            }
        }
    }
    s
}

pub(crate) async fn unified_catalog(state: &AppState) -> UnifiedCatalog {
    let mut cache = state.unified.lock().await;
    if cache.0 > now_ms() { return Arc::clone(&cache.1); }
    let mut aliases = std::collections::BTreeMap::<String, Vec<String>>::new();
    let mut add = |id: String| {
        let name = canonical_model(&id);
        if name.is_empty() { return; }
        let routes = aliases.entry(name).or_default();
        if !routes.contains(&id) { routes.push(id); }
    };
    let mut free = Vec::new();
    for provider in &state.free_providers {
        free.extend(verified_free_models(provider).await.into_iter().map(|m| m.id));
    }
    free.sort();
    for id in free { add(id); }
    let catalogs = futures_util::future::join_all(state.config.providers.iter().map(|p|
        load_regular_catalog(&state.client, p, state.config.catalog_timeout_ms)
    )).await;
    for (_, models, _) in catalogs {
        for m in models { add(m.id); }
    }
    if state.puter.lock().await.ready { add(PUTER_PUBLIC_ID.to_string()); }
    let aliases = Arc::new(aliases);
    *cache = (now_ms() + 15_000, Arc::clone(&aliases));
    aliases
}

async fn resolve_model(state: &AppState, model_id: &str) -> Result<RouteTarget, ApiError> {
    let aliases = unified_catalog(state).await;
    let name = canonical_model(model_id);
    let Some(ids) = aliases.get(&name) else {
        return resolve_model_legacy(state, model_id).await;
    };
    if model_id != name && !ids.iter().any(|id| id == model_id) {
        return resolve_model_legacy(state, model_id).await;
    }
    let mut routes = Vec::new();
    let mut seen = HashSet::new();
    for id in ids.iter() {
        if id == PUTER_PUBLIC_ID { continue; }
        match resolve_model_legacy(state, id).await {
            Ok(RouteTarget::Free { primary, fallbacks }) => {
                // Aliases of one model share routes; try each credential only once.
                let mut unique = std::iter::once(primary).chain(fallbacks).filter(|c| {
                    seen.insert((c.provider.id.clone(), c.provider.slot.clone(), c.catalog_model.clone()))
                });
                if let Some(primary) = unique.next() {
                    let fallbacks = unique.collect();
                    routes.push(RouteTarget::Free { primary, fallbacks });
                }
            }
            Ok(route) => routes.push(route),
            Err(_) => {}
        }
    }
    // Routes cooling down after a recent failure go last (stable sort keeps the rest in order).
    routes.sort_by_key(|r| matches!(r, RouteTarget::Free { primary, .. } if primary.cooling));
    if routes.is_empty() {
        return Err(ApiError::new(503, "model_unavailable", "El modelo no tiene una ruta disponible."));
    }
    Ok(RouteTarget::Unified { name, routes })
}

async fn resolve_model_legacy(state: &AppState, model_id: &str) -> Result<RouteTarget, ApiError> {
    if is_qwen_model(model_id) && !model_id.starts_with("quotum/") {
        return Err(ApiError::new(404, "model_not_found", "Ese modelo no está habilitado."));
    }
    if let Some(free) = free_model_route(&state.free_providers, model_id).await {
        return Ok(RouteTarget::Free {
            primary: free.primary,
            fallbacks: free.fallbacks,
        });
    }
    // Catalog IDs may themselves contain slashes. Resolve the complete Poixe
    // alias before interpreting a slash as a provider separator.
    if model_id != GPT_ALIAS && !model_id.starts_with("poixe/") {
        if let Some(provider) = state.config.providers.iter().find(|p| p.id == "poixe" && p.enabled) {
            let (_, catalog, _) = load_regular_catalog(&state.client, provider, state.config.catalog_timeout_ms).await;
            let alias = model_id.strip_suffix(":free").unwrap_or(model_id);
            if catalog.iter().any(|m| m.id == alias) {
                return Ok(RouteTarget::Regular { provider: provider.clone(), model: format!("{alias}:free") });
            }
        }
    }
    let is_gpt = model_id == GPT_ALIAS;
    let sep = model_id.find('/');
    let (provider_id, requested_model) = if is_gpt {
        ("gpt", GPT_MODEL)
    } else if let Some(idx) = sep {
        (&model_id[..idx], &model_id[idx + 1..])
    } else {
        ("", "")
    };
    let provider = state
        .config
        .providers
        .iter()
        .find(|p| p.id == provider_id)
        .cloned();

    if provider.is_none()
        || requested_model.trim().is_empty()
        || (!is_gpt && (sep.unwrap_or(0) < 1 || provider_id == "gpt"))
    {
        return Err(ApiError::new(400, "invalid_model", "Usá un ID de /v1/models."));
    }
    let provider = provider.unwrap();
    if !provider.enabled {
        return Err(ApiError::new(
            503,
            "provider_disabled",
            format!("El proveedor {} todavía no está configurado.", provider.id),
        ));
    }
    if provider.id == "poixe" {
        let alias = requested_model.strip_suffix(":free").unwrap_or(requested_model);
        let (_, catalog, _) = load_regular_catalog(&state.client, &provider, state.config.catalog_timeout_ms).await;
        if !catalog.iter().any(|m| m.id == alias) {
            return Err(ApiError::new(404, "model_not_found", "Ese modelo gratuito no está disponible."));
        }
        return Ok(RouteTarget::Regular { provider, model: format!("{alias}:free") });
    }
    if let Some(allowed) = &provider.allowed_models {
        if !allowed.contains(requested_model) {
            return Err(ApiError::new(404, "model_not_found", "Ese modelo no está habilitado."));
        }
    }
    Ok(RouteTarget::Regular {
        provider,
        model: requested_model.to_string(),
    })
}

async fn fetch_gpt_completion(
    client: &Client,
    url: Url,
    headers: reqwest::header::HeaderMap,
    body: Option<Vec<u8>>,
    timeout: Duration,
) -> Result<reqwest::Response, ApiError> {
    for attempt in 0.. {
        let wait = GPT_RETRY_DELAYS_MS.get(attempt).copied();
        let mut req = if let Some(ref b) = body {
            client.post(url.clone()).body(b.clone())
        } else {
            client.get(url.clone())
        };
        req = req.headers(headers.clone()).timeout(timeout);
        match req.send().await {
            Ok(resp) => {
                let status = resp.status().as_u16();
                if wait.is_none()
                    || !GPT_RETRY_STATUSES.contains(&status)
                    || resp.headers().contains_key("retry-after")
                {
                    return Ok(resp);
                }
            }
            Err(e) => {
                if e.is_timeout() || wait.is_none() {
                    return Err(ApiError::new(
                        503,
                        "provider_unavailable",
                        "GPT‑6 no está disponible momentáneamente. Probá de nuevo en unos segundos.",
                    )
                    .with_header("retry-after", "2"));
                }
            }
        }
        if let Some(ms) = wait {
            tokio::time::sleep(Duration::from_millis(ms)).await;
        }
    }
    unreachable!()
}

async fn call_provider_raw(
    client: &Client,
    provider_id: &str,
    base_url: &Url,
    key: Option<&str>,
    is_free_provider: bool,
    path: &str,
    timeout: Duration,
    mut body: Option<Value>,
    catalog_model: Option<&str>,
    free_provider_ref: Option<&FreeProvider>,
) -> Result<reqwest::Response, ApiError> {
    if let (Some(b), true, Some(fp)) = (body.as_mut(), is_free_provider, free_provider_ref) {
        let cat_m = catalog_model.or_else(|| b.get("model").and_then(|v| v.as_str())).unwrap_or("");
        if !still_free(client, fp, cat_m).await {
            return Err(ApiError::new(
                503,
                "free_model_unavailable",
                "El modelo no está disponible en el catálogo gratuito.",
            ));
        }
        let allowed_fields = [
            "model",
            "messages",
            "stream",
            "max_tokens",
            "max_completion_tokens",
            "temperature",
            "top_p",
            "stop",
            "seed",
            "presence_penalty",
            "frequency_penalty",
            "tools",
            "tool_choice",
            "parallel_tool_calls",
            "response_format",
            "reasoning_effort",
        ];
        if let Some(obj) = b.as_object_mut() {
            obj.retain(|k, _| allowed_fields.contains(&k.as_str()));
            if provider_id == "finalrouter" {
                if !obj.contains_key("max_tokens") {
                    if let Some(mct) = obj.get("max_completion_tokens").cloned() {
                        obj.insert("max_tokens".to_string(), mct);
                    }
                }
                obj.remove("max_completion_tokens");
                obj.remove("reasoning_effort");
                obj.remove("parallel_tool_calls");
            }
        }
    }

    let is_stream = body
        .as_ref()
        .and_then(|b| b.get("stream"))
        .and_then(|v| v.as_bool())
        .unwrap_or(false);

    let mut hdrs = reqwest::header::HeaderMap::new();
    hdrs.insert(
        reqwest::header::ACCEPT,
        HeaderValue::from_static(if is_stream {
            "text/event-stream"
        } else {
            "application/json"
        }),
    );
    if let Some(k) = key.filter(|s| !s.is_empty()) {
        if let Ok(hv) = HeaderValue::from_str(&format!("Bearer {k}")) {
            hdrs.insert(reqwest::header::AUTHORIZATION, hv);
        }
        if provider_id == "ryna" {
            if let Ok(hv) = HeaderValue::from_str(k) {
                hdrs.insert(HeaderName::from_static("x-bf-vk"), hv);
            }
        }
    }
    let body_bytes = if let Some(b) = body {
        hdrs.insert(
            reqwest::header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        Some(serde_json::to_vec(&b).map_err(|_| ApiError::new(500, "internal_error", "Error JSON."))?)
    } else {
        None
    };

    let url = base_url
        .join(path)
        .map_err(|_| ApiError::new(502, "provider_error", "URL de proveedor inválida."))?;

    let gpt_chat = provider_id == "gpt" && path == "chat/completions";
    let resp = if gpt_chat {
        fetch_gpt_completion(client, url, hdrs, body_bytes, timeout).await?
    } else {
        let mut req = if let Some(b) = body_bytes {
            client.post(url).body(b)
        } else {
            client.get(url)
        };
        req = req.headers(hdrs).timeout(timeout);
        req.send().await.map_err(|e| {
            if e.is_timeout() {
                ApiError::new(504, "provider_timeout", format!("{provider_id} superó el tiempo de espera."))
            } else {
                ApiError::new(502, "provider_error", format!("Falló la conexión o la respuesta de {provider_id}."))
            }
        })?
    };

    if resp.status().is_success() {
        return Ok(resp);
    }

    let status = resp.status().as_u16();
    let retry_after = resp
        .headers()
        .get("retry-after")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string());

    if gpt_chat && GPT_RETRY_STATUSES.contains(&status) {
        let mut err = ApiError::new(
            503,
            "provider_unavailable",
            "GPT‑6 no está disponible momentáneamente. Probá de nuevo en unos segundos.",
        );
        err = err.with_header("retry-after", retry_after.unwrap_or_else(|| "2".to_string()));
        return Err(err);
    }
    if status == 429 {
        let mut err = ApiError::new(
            429,
            "provider_rate_limit",
            format!("{provider_id} alcanzó su límite de solicitudes."),
        );
        if let Some(ra) = retry_after {
            err = err.with_header("retry-after", ra);
        }
        return Err(err);
    }
    if provider_id == "poixe" {
        if matches!(status, 401 | 403) {
            return Err(ApiError::new(503, "provider_credentials",
                "El servicio del modelo rechazó la credencial o no tiene cuota disponible."));
        }
        if status >= 500 {
            return Err(ApiError::new(503, "provider_unavailable",
                "El servicio del modelo falló temporalmente. Probá otro modelo."));
        }
    }
    if is_free_provider || matches!(status, 400 | 404 | 413 | 422) {
        if matches!(status, 400 | 404 | 413 | 422) {
            return Err(ApiError::new(
                status,
                "provider_rejected_request",
                format!("{provider_id} rechazó la solicitud (HTTP {status})."),
            ));
        }
    }
    Err(ApiError::new(
        502,
        "provider_error",
        format!("{provider_id} devolvió HTTP {status}."),
    ))
}

// Poixe lists paid and free variants under the same base ID. Only expose
// configured candidates that actually answer using the free variant.
async fn verify_poixe_catalog(
    client: &Client,
    provider: &RegularProvider,
    entries: &[Value],
    timeout_ms: u64,
) -> HashSet<String> {
    let defaults = "gpt-4o-mini,gemini-2.5-flash,gpt-5";
    let configured = std::env::var("POIXE_MODELS").unwrap_or_else(|_| defaults.to_string());
    let wanted: HashSet<String> = configured.split(',')
        .map(|s| s.trim().trim_end_matches(":free").to_string())
        .filter(|s| !s.is_empty()).collect();
    let candidates: HashSet<String> = entries.iter()
        .filter_map(|e| e.get("id").and_then(Value::as_str))
        .map(|id| id.trim_end_matches(":free").to_string())
        .filter(|id| wanted.contains(id) && !is_qwen_model(id))
        .collect();
    let results = futures_util::stream::iter(candidates.into_iter().map(|id| async move {
        let Some(base) = provider.url.as_ref() else { return None };
        let timeout = Duration::from_millis(timeout_ms.min(30_000));
        for streaming in [false, true] {
            let body = serde_json::json!({
                "model": format!("{id}:free"),
                "messages": [{"role": "user", "content": "Reply OK"}],
                "stream": streaming
            });
            let response = call_provider_raw(client, "poixe", base, provider.key.as_deref(),
                false, "chat/completions", timeout, Some(body), None, None).await.ok()?;
            if streaming {
                let is_sse = response.headers().get(header::CONTENT_TYPE)
                    .and_then(|v| v.to_str().ok()).is_some_and(|v| v.starts_with("text/event-stream"));
                if !is_sse { return None; }
                let mut stream = response.bytes_stream();
                let mut data = Vec::new();
                while let Some(chunk) = stream.next().await {
                    data.extend_from_slice(&chunk.ok()?);
                    if data.windows(9).any(|w| w == b"\"choices\"") { break; }
                    if data.len() > 16384 { return None; }
                }
                if !data.windows(9).any(|w| w == b"\"choices\"") { return None; }
            } else {
                let json: Value = response.json().await.ok()?;
                if !has_completion(&json) { return None; }
            }
        }
        Some(id)
    })).buffer_unordered(3).collect::<Vec<_>>().await;
    results.into_iter().flatten().collect()
}

async fn load_regular_catalog(
    client: &Client,
    provider: &Arc<RegularProvider>,
    timeout_ms: u64,
) -> (String, Vec<ModelMeta>, Option<String>) {
    if !provider.enabled {
        return ("disabled".to_string(), Vec::new(), None);
    }
    {
        let guard = provider.catalog.lock().await;
        if let Some(cat) = guard.as_ref() {
            let now = now_ms();
            let stale = cat.state == "ok" && now < cat.expires_at + CATALOG_STALE_MS;
            if cat.expires_at > now || stale {
                if cat.expires_at <= now && provider.catalog_lock.try_lock().is_ok() {
                    let (client, provider) = (client.clone(), Arc::clone(provider));
                    tokio::spawn(async move { refresh_regular_catalog(&client, &provider, timeout_ms).await });
                }
                return (cat.state.clone(), cat.models.clone(), cat.error.clone());
            }
        }
    }
    refresh_regular_catalog(client, provider, timeout_ms).await
}

async fn refresh_regular_catalog(
    client: &Client,
    provider: &RegularProvider,
    timeout_ms: u64,
) -> (String, Vec<ModelMeta>, Option<String>) {
    let _lock = provider.catalog_lock.lock().await;
    {
        let guard = provider.catalog.lock().await;
        if let Some(cat) = guard.as_ref() {
            if cat.expires_at > now_ms() {
                return (cat.state.clone(), cat.models.clone(), cat.error.clone());
            }
        }
    }

    let Some(base_url) = provider.url.as_ref() else {
        return ("disabled".to_string(), Vec::new(), None);
    };
    let timeout = Duration::from_millis(timeout_ms);
    let res = call_provider_raw(
        client,
        &provider.id,
        base_url,
        provider.key.as_deref(),
        false,
        "models",
        timeout,
        None,
        None,
        None,
    )
    .await;

    match res {
        Ok(resp) => match resp.json::<Value>().await {
            Ok(val) => {
                if let Some(arr) = val.get("data").and_then(|d| d.as_array()) {
                    let verified_poixe = if provider.id == "poixe" {
                        Some(verify_poixe_catalog(client, provider, arr, timeout_ms).await)
                    } else { None };
                    let mut seen = HashSet::new();
                    let mut models = Vec::new();
                    for entry in arr {
                        let Some(id) = entry.get("id").and_then(|v| v.as_str()) else { continue };

                        if let Some(verified) = &verified_poixe {
                            if !verified.contains(id.trim_end_matches(":free")) { continue; }
                        }
                        if provider.id == "coretoday" {
                            let lower = id.to_ascii_lowercase();
                            if ["realtime", "live-", "audio", "image", "embed", "transcrib", "whisper", "tts", "sora"].iter().any(|s| lower.contains(s)) { continue; }
                        }
                        if id.is_empty() || (provider.id != "quotum" && is_qwen_model(id)) {
                            continue;
                        }
                        if provider.id == "quotum" && (entry.get("type").and_then(Value::as_str) != Some("text") || entry.get("available").and_then(Value::as_bool) == Some(false)) { continue; }
                        if let Some(allowed) = &provider.allowed_models {
                            if !allowed.contains(id) {
                                continue;
                            }
                        }
                        if provider.id == "gemini"
                            && entry.pointer("/gemini/is_available").and_then(|v| v.as_bool()) == Some(false)
                        {
                            continue;
                        }
                        if seen.insert(if provider.id == "poixe" { id.trim_end_matches(":free").to_string() } else { id.to_string() }) {
                            models.push(ModelMeta {
                                id: if provider.id == "gpt" {
                                    GPT_ALIAS.to_string()
                                } else {
                                    if provider.id == "poixe" { id.trim_end_matches(":free").to_string() } else { format!("{}/{id}", provider.id) }
                                },
                                object: "model",
                                created: 0,
                                owned_by: if provider.id == "poixe" { "vertice".to_string() } else if provider.id == "gpt" {
                                    "openai".to_string()
                                } else {
                                    provider.id.clone()
                                },
                            });
                        }
                    }
                    let st = if models.is_empty() { "empty" } else { "ok" }.to_string();
                    let mut guard = provider.catalog.lock().await;
                    *guard = Some(RegularCatalog {
                        state: st.clone(),
                        models: models.clone(),
                        expires_at: now_ms() + if provider.id == "poixe" { 900_000 } else { CATALOG_TTL_MS },
                        error: None,
                    });
                    (st, models, None)
                } else {
                    let mut guard = provider.catalog.lock().await;
                    *guard = Some(RegularCatalog {
                        state: "unavailable".to_string(),
                        models: Vec::new(),
                        expires_at: now_ms() + 15_000,
                        error: Some("provider_error".to_string()),
                    });
                    ("unavailable".to_string(), Vec::new(), Some("provider_error".to_string()))
                }
            }
            Err(_) => {
                let mut guard = provider.catalog.lock().await;
                *guard = Some(RegularCatalog {
                    state: "unavailable".to_string(),
                    models: Vec::new(),
                    expires_at: now_ms() + 15_000,
                    error: Some("provider_error".to_string()),
                });
                ("unavailable".to_string(), Vec::new(), Some("provider_error".to_string()))
            }
        },
        Err(err) => {
            let code = if err.code == "provider_timeout" {
                "provider_timeout".to_string()
            } else {
                err.code
            };
            let mut guard = provider.catalog.lock().await;
            *guard = Some(RegularCatalog {
                state: "unavailable".to_string(),
                models: Vec::new(),
                expires_at: now_ms() + 15_000,
                error: Some(code.clone()),
            });
            ("unavailable".to_string(), Vec::new(), Some(code))
        }
    }
}

fn has_completion(result: &Value) -> bool {
    let Some(choices) = result.get("choices").and_then(|c| c.as_array()) else {
        return false;
    };
    choices.iter().any(|choice| {
        let Some(msg) = choice.get("message").or_else(|| choice.get("delta")) else {
            return false;
        };
        let content_ok = match msg.get("content") {
            Some(Value::String(s)) => !s.trim().is_empty(),
            Some(Value::Array(a)) => !a.is_empty(),
            _ => false,
        };
        let refusal_ok = msg
            .get("refusal")
            .and_then(|v| v.as_str())
            .is_some_and(|s| !s.trim().is_empty());
        let tools_ok = msg
            .get("tool_calls")
            .and_then(|v| v.as_array())
            .is_some_and(|a| !a.is_empty());
        let fn_ok = msg.get("function_call").is_some_and(|v| !v.is_null());
        content_ok || refusal_ok || tools_ok || fn_ok
    })
}

enum ChatResult {
    Json(Value),
    Stream(futures_util::stream::BoxStream<'static, Result<Bytes, std::io::Error>>),
}

async fn prepare_stream(
    resp: reqwest::Response,
    expected_model: Option<&str>,
) -> Result<futures_util::stream::BoxStream<'static, Result<Bytes, std::io::Error>>, ApiError> {
    let is_sse = resp
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|ct| ct.to_ascii_lowercase().starts_with("text/event-stream"));
    if !is_sse {
        return Err(ApiError::new(
            502,
            "invalid_provider_response",
            "El proveedor no devolvió una secuencia SSE.",
        ));
    }
    let mut stream = resp.bytes_stream();
    let mut buffered: Vec<Bytes> = Vec::new();
    let mut bytes_len = 0usize;
    let mut pending = String::new();
    let mut identified = expected_model.is_none();

    while bytes_len < 256_000 {
        let Some(chunk_res) = stream.next().await else {
            break;
        };
        let Ok(chunk) = chunk_res else {
            break;
        };
        bytes_len += chunk.len();
        pending.push_str(&String::from_utf8_lossy(&chunk));
        buffered.push(chunk);

        let mut lines: Vec<&str> = pending.split('\n').collect();
        let tail = lines.pop().unwrap_or("").to_string();
        for line in lines {
            let Some(rest) = line.strip_prefix("data:") else { continue };
            let payload = rest.trim();
            if payload == "[DONE]" {
                return Err(ApiError::new(
                    502,
                    "empty_provider_response",
                    "El proveedor no inició una respuesta válida.",
                ));
            }
            let Ok(event) = serde_json::from_str::<Value>(payload) else {
                return Err(ApiError::new(
                    502,
                    "empty_provider_response",
                    "El proveedor no inició una respuesta válida.",
                ));
            };
            if event.get("error").is_some_and(|v| !v.is_null()) {
                return Err(ApiError::new(
                    502,
                    "empty_provider_response",
                    "El proveedor no inició una respuesta válida.",
                ));
            }
            if let Some(exp) = expected_model {
                if let Some(m) = event.get("model").and_then(|v| v.as_str()) {
                    if m != exp {
                        return Err(ApiError::new(
                            502,
                            "empty_provider_response",
                            "El proveedor no inició una respuesta válida.",
                        ));
                    }
                    identified = true;
                }
            }
            if identified && has_completion(&event) {
                let prefix_stream = futures_util::stream::iter(
                    buffered.into_iter().map(Ok::<Bytes, std::io::Error>),
                );
                let rest_stream = stream.map(|r| r.map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e)));
                return Ok(Box::pin(prefix_stream.chain(rest_stream)));
            }
        }
        pending = tail;
    }

    Err(ApiError::new(
        502,
        "empty_provider_response",
        "El proveedor no inició una respuesta válida.",
    ))
}

// Rewrite complete SSE data lines so upstream model identifiers stay internal.
fn public_sse(
    stream: futures_util::stream::BoxStream<'static, Result<Bytes, std::io::Error>>,
    name: String,
) -> futures_util::stream::BoxStream<'static, Result<Bytes, std::io::Error>> {
    Box::pin(futures_util::stream::unfold((stream, Vec::<u8>::new(), name, false),
        |(mut stream, mut pending, name, mut ended)| async move {
            loop {
                if ended && pending.is_empty() { return None; }
                let mut out = Vec::new();
                // Consume every complete line, plus the unterminated last one at the end.
                let complete = if ended { pending.len() } else { pending.iter().rposition(|b| *b == b'\n').map_or(0, |i| i + 1) };
                let rest = pending.split_off(complete);
                let ready = std::mem::replace(&mut pending, rest);
                for line in ready.split_inclusive(|b| *b == b'\n') {
                    if let Ok(text) = std::str::from_utf8(line) {
                        if let Some(data) = text.trim_end().strip_prefix("data:") {
                            if let Ok(mut event) = serde_json::from_str::<Value>(data.trim()) {
                                if event.get("model").is_some() { event["model"] = Value::String(name.clone()); }
                                if let Some(obj) = event.as_object_mut() { obj.remove("provider"); }
                                out.extend_from_slice(format!("data: {event}\n").as_bytes());
                                continue;
                            }
                        }
                    }
                    out.extend_from_slice(line);
                }
                if !out.is_empty() { return Some((Ok(Bytes::from(out)), (stream, pending, name, ended))); }
                if pending.len() > 1_048_576 {
                    ended = true;
                    pending.clear();
                    return Some((Err(std::io::Error::other("Evento SSE demasiado grande")), (stream, pending, name, ended)));
                }
                match stream.next().await {
                    Some(Ok(chunk)) => pending.extend_from_slice(&chunk),
                    Some(Err(e)) => { ended = true; pending.clear(); return Some((Err(e), (stream, pending, name, ended))); }
                    None => ended = true,
                }
            }
        }))
}

async fn call_chat_route(
    state: &AppState,
    route: RouteTarget,
    body: &Value,
    timeout: Duration,
) -> Result<ChatResult, ApiError> {
    let want_stream = body.get("stream").and_then(|v| v.as_bool()).unwrap_or(false);
    let requested_model = body.get("model").and_then(|v| v.as_str()).unwrap_or("").to_string();

    match route {
        RouteTarget::Unified { name, routes } => {
            let mut last = ApiError::new(503, "model_unavailable", "El modelo no está disponible.");
            for route in routes {
                match Box::pin(call_chat_route(state, route, body, timeout)).await {
                    Ok(ChatResult::Json(mut result)) => {
                        result["model"] = Value::String(name.clone());
                        if let Some(obj) = result.as_object_mut() { obj.remove("provider"); }
                        return Ok(ChatResult::Json(result));
                    }
                    Ok(ChatResult::Stream(stream)) => return Ok(ChatResult::Stream(public_sse(stream, name))),
                    Err(err) => {
                        let retry = err.status == 429 || err.status >= 500 || err.status == 404;
                        last = err;
                        if !retry { break; }
                    }
                }
            }
            last.message = "No se pudo completar la solicitud para este modelo.".to_string();
            Err(last)
        }
        RouteTarget::Regular { provider, model } => {
            let mut req_body = body.clone();
            req_body["model"] = Value::String(model);
            let base = provider.url.as_ref().ok_or_else(|| {
                ApiError::new(503, "provider_disabled", "Proveedor deshabilitado.")
            })?;
            let resp = call_provider_raw(
                &state.client,
                &provider.id,
                base,
                provider.key.as_deref(),
                false,
                "chat/completions",
                timeout,
                Some(req_body),
                None,
                None,
            )
            .await?;
            if want_stream {
                let is_sse = resp
                    .headers()
                    .get(header::CONTENT_TYPE)
                    .and_then(|v| v.to_str().ok())
                    .is_some_and(|ct| ct.to_ascii_lowercase().starts_with("text/event-stream"));
                if !is_sse {
                    return Err(ApiError::new(
                        502,
                        "invalid_provider_response",
                        format!("{} no devolvió una secuencia SSE.", provider.id),
                    ));
                }
                let s = resp
                    .bytes_stream()
                    .map(|r| r.map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e)));
                Ok(ChatResult::Stream(Box::pin(s)))
            } else {
                let result: Value = resp.json().await.map_err(|_| {
                    ApiError::new(502, "provider_error", "Respuesta JSON inválida.")
                })?;
                if !has_completion(&result) {
                    return Err(ApiError::new(
                        502,
                        "empty_provider_response",
                        format!("{} devolvió una respuesta vacía.", provider.id),
                    ));
                }
                Ok(ChatResult::Json(result))
            }
        }
        RouteTarget::Free { primary, fallbacks } => {
            let mut last_err = ApiError::new(502, "provider_error", "Falló el proveedor.");
            for candidate in std::iter::once(primary).chain(fallbacks.into_iter()) {
                let mut req_body = body.clone();
                req_body["model"] = Value::String(candidate.model.clone());
                // Limits the wait for a valid answer (or for the first token when streaming).
                // A stream that has already started keeps the full request timeout.
                let attempt_timeout = timeout.min(Duration::from_secs(40));
                let attempt = async {
                    let resp = call_provider_raw(
                        &state.client,
                        &candidate.provider.id,
                        &candidate.provider.url,
                        Some(&candidate.provider.key),
                        true,
                        "chat/completions",
                        timeout,
                        Some(req_body),
                        Some(&candidate.catalog_model),
                        Some(&candidate.provider),
                    )
                    .await?;
                    let exp = if candidate.provider.id == "finalrouter" {
                        Some(candidate.model.as_str())
                    } else {
                        None
                    };
                    if want_stream {
                        let s = prepare_stream(resp, exp).await?;
                        Ok(ChatResult::Stream(s))
                    } else {
                        let mut result: Value = resp.json().await.map_err(|_| {
                            ApiError::new(502, "provider_error", "Respuesta JSON inválida.")
                        })?;
                        if let Some(e) = exp {
                            if result.get("model").and_then(|v| v.as_str()) != Some(e) {
                                return Err(ApiError::new(
                                    502,
                                    "unexpected_model",
                                    "El proveedor eligió otro modelo.",
                                ));
                            }
                        }
                        if !has_completion(&result) {
                            return Err(ApiError::new(
                                502,
                                "empty_provider_response",
                                "El proveedor devolvió una respuesta vacía.",
                            ));
                        }
                        result["model"] = Value::String(requested_model.clone());
                        Ok(ChatResult::Json(result))
                    }
                };
                let res: Result<ChatResult, ApiError> = tokio::time::timeout(attempt_timeout, attempt)
                    .await
                    .unwrap_or_else(|_| Err(ApiError::new(
                        504,
                        "provider_timeout",
                        "El proveedor superó el tiempo de espera.",
                    )));

                match res {
                    Ok(ok) => {
                        record_route_outcome(&candidate.provider, &candidate.catalog_model, None).await;
                        return Ok(ok);
                    }
                    Err(err) => {
                        let ra = err
                            .headers
                            .iter()
                            .find(|(k, _)| k.eq_ignore_ascii_case("retry-after"))
                            .and_then(|(_, v)| v.parse::<u64>().ok());
                        record_route_outcome(
                            &candidate.provider,
                            &candidate.catalog_model,
                            Some((err.status, &err.code, ra)),
                        )
                        .await;
                        eprintln!(
                            "[route-failure] {} {} {} {}",
                            candidate.provider.id, candidate.provider.slot, candidate.catalog_model, err.code
                        );
                        last_err = err;
                    }
                }
            }
            Err(last_err)
        }
    }
}

async fn admin_authenticated(state: &AppState, headers: &HeaderMap) -> bool {
    let cookie_hdr = headers
        .get(header::COOKIE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let token = cookie_hdr
        .split(';')
        .map(str::trim)
        .find_map(|p| p.strip_prefix("vertice_admin="));
    let Some(token) = token else {
        return false;
    };
    let mut sessions = state.admin_sessions.lock().await;
    let Some(&expires) = sessions.get(token) else {
        return false;
    };
    if expires <= now_ms() {
        sessions.remove(token);
        return false;
    }
    true
}

fn origin_country(headers: &HeaderMap) -> Option<String> {
    if std::env::var("RENDER").ok().as_deref() == Some("true") && headers.contains_key("cf-ray") {
        if let Some(code) = headers.get("cf-ipcountry").and_then(|v| v.to_str().ok()) {
            let c = code.trim();
            if c.len() == 2 && c.bytes().all(|b| b.is_ascii_uppercase()) && c != "ZZ" && c != "XX" {
                return Some(c.to_string());
            }
        }
    }
    None
}

async fn health_or_home(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    let accept = headers
        .get(header::ACCEPT)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if accept.contains("text/html") {
        if let Some(asset) = state.assets.get("/home") {
            let mut resp = (StatusCode::OK, asset.content.clone()).into_response();
            resp.headers_mut().insert(
                header::CONTENT_TYPE,
                HeaderValue::from_static("text/html; charset=utf-8"),
            );
            resp.headers_mut().insert(header::VARY, HeaderValue::from_static("Accept"));
            resp.headers_mut().insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
            return resp;
        }
    }
    let mut resp = json_ok(serde_json::json!({ "status": "ok", "service": "Vértice API" }));
    resp.headers_mut().insert(header::VARY, HeaderValue::from_static("Accept"));
    resp
}

async fn health_endpoint() -> Response {
    json_ok(serde_json::json!({ "status": "ok", "service": "Vértice API" }))
}

async fn static_asset(State(state): State<Arc<AppState>>, req: Request<Body>) -> Response {
    let path = req.uri().path();
    let Some(asset) = state.assets.get(path) else {
        return ApiError::new(404, "not_found", "Ruta inexistente.").into_response();
    };
    let body = if req.method() == Method::HEAD {
        Bytes::new()
    } else {
        asset.content.clone()
    };
    let mut resp = (StatusCode::OK, body).into_response();
    let ct = if asset.content_type.starts_with("text/") || asset.content_type == "application/json" {
        format!("{}; charset=utf-8", asset.content_type)
    } else {
        asset.content_type.to_string()
    };
    if let Ok(hv) = HeaderValue::from_str(&ct) {
        resp.headers_mut().insert(header::CONTENT_TYPE, hv);
    }
    resp.headers_mut().insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    resp
}

async fn models_endpoint(State(state): State<Arc<AppState>>) -> Response {
    let aliases = unified_catalog(&state).await;
    let data: Vec<ModelMeta> = aliases.keys().map(|id| ModelMeta {
        id: id.clone(), object: "model", created: 0, owned_by: "vertice".to_string(),
    }).collect();
    json_ok(serde_json::json!({ "object": "list", "data": data }))
}

async fn providers_endpoint(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if !admin_authenticated(&state, &headers).await {
        return ApiError::new(401, "admin_required", "Ingresá desde el Dashboard para ver /v1/providers.").into_response();
    }

    let mut list = Vec::new();
    for p in &state.config.providers {
        let (st, models, err) = load_regular_catalog(&state.client, p, state.config.catalog_timeout_ms).await;
        let mut obj = serde_json::json!({
            "id": p.id,
            "status": st,
            "model_count": models.len(),
        });
        if let Some(e) = err {
            obj["error"] = Value::String(e);
        }
        list.push(obj);
    }

    let mut grouped: HashMap<String, Vec<Arc<FreeProvider>>> = HashMap::new();
    for fp in &state.free_providers {
        grouped.entry(fp.id.clone()).or_default().push(Arc::clone(fp));
    }

    for (id, slots) in grouped {
        let mut model_ids = HashSet::new();
        let mut any_testing = false;
        let mut all_error = true;
        let mut primary_error = None;
        let mut primary_checks = Vec::new();
        let mut credentials = Vec::new();

        for (i, slot) in slots.iter().enumerate() {
            let verified = verified_free_models(slot).await;
            for m in &verified {
                model_ids.insert(m.id.clone());
            }
            let st = slot.state.lock().await;
            if st.testing {
                any_testing = true;
            }
            if st.error.is_none() {
                all_error = false;
            }
            if i == 0 {
                primary_error = st.error.clone();
                primary_checks = st
                    .results
                    .iter()
                    .map(|(k, v)| {
                        let mut val = serde_json::to_value(v).unwrap_or(Value::Null);
                        val["id"] = Value::String(k.clone());
                        val
                    })
                    .collect();
            }
            let slot_checks: Vec<Value> = st
                .results
                .iter()
                .map(|(k, v)| {
                    let mut c = serde_json::json!({ "id": k, "plain": v.plain, "stream": v.stream });
                    if let Some(re) = &v.runtime_error {
                        c["runtime_error"] = Value::String(re.clone());
                        if let Some(ra) = v.retry_at {
                            c["retryAt"] = Value::from(ra);
                        }
                    }
                    c
                })
                .collect();
            let mut cred = serde_json::json!({
                "slot": slot.slot,
                "testing": st.testing,
                "model_count": verified.len(),
                "catalog": st.catalog_info,
                "checks": slot_checks,
            });
            if let Some(e) = &st.error {
                cred["error"] = Value::String(e.clone());
            }
            credentials.push(cred);
        }

        let err = if all_error { primary_error } else { None };
        let status = if any_testing {
            "checking"
        } else if !model_ids.is_empty() {
            "ok"
        } else if err.is_some() {
            "unavailable"
        } else {
            "empty"
        };
        let mut obj = serde_json::json!({
            "id": id,
            "model_count": model_ids.len(),
            "status": status,
            "checks": primary_checks,
            "credentials": credentials,
        });
        if let Some(e) = err {
            obj["error"] = Value::String(e);
        }
        list.push(obj);
    }

    json_ok(serde_json::json!({ "providers": list }))
}

async fn chat_completions_endpoint(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let body = match read_json_body(&headers, body).await {
        Ok(b) => b,
        Err(e) => return e.into_response(),
    };

    let model_id = body.get("model").and_then(|v| v.as_str()).unwrap_or("");
    let messages = body.get("messages").and_then(|v| v.as_array());
    let stream_valid = body.get("stream").is_none_or(|v| v.is_boolean());
    if model_id.is_empty()
        || messages.is_none_or(|m| m.is_empty() || m.iter().any(|x| x.get("role").and_then(|r| r.as_str()).is_none()))
        || !stream_valid
    {
        return ApiError::new(
            400,
            "invalid_request",
            "Enviá model, messages y, opcionalmente, stream como booleano.",
        )
        .into_response();
    }

    if model_id == PUTER_PUBLIC_ID {
        return puter_public_chat(&state, body).await;
    }
    if canonical_model(model_id) == model_id {
        let aliases = unified_catalog(&state).await;
        if aliases.get(model_id).is_some_and(|ids| ids.len() == 1 && ids[0] == PUTER_PUBLIC_ID) {
            return puter_public_chat(&state, body).await;
        }
    }

    let route = match resolve_model(&state, model_id).await {
        Ok(r) => r,
        Err(e) => return e.into_response(),
    };

    let image_input = messages.unwrap().iter().any(|m| {
        m.get("content").and_then(|c| c.as_array()).is_some_and(|arr| {
            arr.iter().any(|part| part.get("type").and_then(|t| t.as_str()) == Some("image_url"))
        })
    });
    if image_input && canonical_model(model_id) != "gpt-6-luna" {
        let is_gemini = matches!(&route, RouteTarget::Regular { provider, .. } if provider.id == "gemini");
        return ApiError::new(
            400,
            "image_model_unsupported",
            if is_gemini {
                "Gemini en modo invitado solo admite texto"
            } else {
                "Este modelo solo admite texto."
            },
        )
        .into_response();
    }

    let want_stream = body.get("stream").and_then(|v| v.as_bool()).unwrap_or(false);
    let mut normalized_body = body.clone();
    normalized_body["stream"] = Value::Bool(want_stream);

    let country = origin_country(&headers);
    let mut tracker = state.metrics.track_request(model_id, country.as_deref());
    let timeout = Duration::from_millis(state.config.chat_timeout_ms);

    match call_chat_route(&state, route, &normalized_body, timeout).await {
        Ok(ChatResult::Json(result)) => {
            tracker.finish("ok", None);
            json_ok(result)
        }
        Ok(ChatResult::Stream(mut upstream)) => {
            let (tx, rx) = tokio::sync::mpsc::channel::<Result<Bytes, std::io::Error>>(64);
            tokio::spawn(async move {
                let mut observer = SseObserver::new();
                let mut first_token_ms: Option<f64> = None;
                let mut client_closed = false;

                while let Some(chunk_res) = upstream.next().await {
                    match chunk_res {
                        Ok(chunk) => {
                            if !observer.failed {
                                observer.feed(&chunk, || {
                                    first_token_ms = Some(tracker.elapsed_ms());
                                });
                            }
                            if tx.send(Ok(chunk)).await.is_err() {
                                client_closed = true;
                                break;
                            }
                        }
                        Err(e) => {
                            let _ = tx.send(Err(e)).await;
                            break;
                        }
                    }
                }
                observer.finish();
                if client_closed {
                    tracker.finish("cancelled", first_token_ms);
                } else {
                    tracker.finish(observer.outcome(), first_token_ms);
                }
            });

            let stream_body = Body::from_stream(tokio_stream::wrappers::ReceiverStream::new(rx));
            let mut resp = Response::new(stream_body);
            *resp.status_mut() = StatusCode::OK;
            resp.headers_mut().insert(
                header::CONTENT_TYPE,
                HeaderValue::from_static("text/event-stream; charset=utf-8"),
            );
            resp.headers_mut().insert(
                header::CACHE_CONTROL,
                HeaderValue::from_static("no-cache, no-transform"),
            );
            resp.headers_mut().insert(
                HeaderName::from_static("x-accel-buffering"),
                HeaderValue::from_static("no"),
            );
            resp
        }
        Err(err) => {
            tracker.finish("error", None);
            err.into_response()
        }
    }
}

async fn admin_login(
    State(state): State<Arc<AppState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let body = match read_json_body(&headers, body).await {
        Ok(b) => b,
        Err(e) => return e.into_response(),
    };
    let ip = addr.ip().to_string();
    let now = now_ms();

    {
        let mut attempts = state.admin_attempts.lock().await;
        attempts.retain(|_, v| v.until > now);
        if attempts.get(&ip).is_some_and(|a| a.count >= 8) {
            return ApiError::new(
                429,
                "admin_locked",
                "Demasiados intentos. Probá de nuevo más tarde.",
            )
            .into_response();
        }
    }

    let expected = std::env::var("ADMIN_PASSWORD").unwrap_or_default();
    let password = body.get("password").and_then(|v| v.as_str()).unwrap_or("");
    let hash_bytes = |s: &str| -> [u8; 32] {
        let mut h = Sha256::new();
        h.update(s.as_bytes());
        h.finalize().into()
    };

    if expected.is_empty() || !bool::from(hash_bytes(password).ct_eq(&hash_bytes(&expected))) {
        let mut attempts = state.admin_attempts.lock().await;
        let entry = attempts.entry(ip).or_insert(AdminAttempt {
            count: 0,
            until: now + 15 * 60_000,
        });
        entry.count += 1;
        return ApiError::new(401, "admin_invalid", "Contraseña incorrecta.").into_response();
    }

    state.admin_attempts.lock().await.remove(&ip);
    let mut rnd = [0u8; 32];
    rand::thread_rng().fill_bytes(&mut rnd);
    let token = hex::encode(rnd);
    state
        .admin_sessions
        .lock()
        .await
        .insert(token.clone(), now + ADMIN_SESSION_MS);

    let secure = if std::env::var("RENDER").ok().as_deref() == Some("true") {
        "; Secure"
    } else {
        ""
    };
    let cookie = format!("vertice_admin={token}; Path=/; HttpOnly; SameSite=Strict; Max-Age=28800{secure}");
    let mut resp = json_ok(serde_json::json!({ "ok": true }));
    if let Ok(hv) = HeaderValue::from_str(&cookie) {
        resp.headers_mut().insert(header::SET_COOKIE, hv);
    }
    resp
}

async fn admin_logout(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    let cookie_hdr = headers.get(header::COOKIE).and_then(|v| v.to_str().ok()).unwrap_or("");
    if let Some(token) = cookie_hdr.split(';').map(str::trim).find_map(|p| p.strip_prefix("vertice_admin=")) {
        state.admin_sessions.lock().await.remove(token);
    }
    let secure = if std::env::var("RENDER").ok().as_deref() == Some("true") { "; Secure" } else { "" };
    let cookie = format!("vertice_admin=; Path=/; HttpOnly; SameSite=Strict; Max-Age=0{secure}");
    let mut resp = json_ok(serde_json::json!({ "ok": true }));
    if let Ok(hv) = HeaderValue::from_str(&cookie) {
        resp.headers_mut().insert(header::SET_COOKIE, hv);
    }
    resp
}

async fn dashboard_catalog(state: &AppState) -> (Vec<ModelMeta>, HashSet<String>, HashSet<String>, bool) {
    let need_refresh = {
        let last = *state.dashboard_refreshed.lock().await;
        now_ms().saturating_sub(last) >= CATALOG_TTL_MS
    };
    if need_refresh {
        *state.dashboard_refreshed.lock().await = now_ms();
        for p in &state.config.providers {
            if !p.enabled {
                continue;
            }
            let (st, models, _) = load_regular_catalog(&state.client, p, state.config.catalog_timeout_ms).await;
            let mut reg = state.dashboard_regular.lock().await;
            let prev_models = reg.get(&p.id).map(|(_, m)| m.clone()).unwrap_or_default();
            let final_models = if st == "unavailable" { prev_models } else { models };
            reg.insert(p.id.clone(), (st, final_models));
        }
    }

    let reg = state.dashboard_regular.lock().await;
    let mut verified_models = Vec::new();
    for fp in &state.free_providers {
        verified_models.extend(verified_free_models(fp).await);
    }
    let verified_ids: HashSet<String> = verified_models.iter().map(|m| m.id.clone()).collect();

    let mut map: HashMap<String, ModelMeta> = HashMap::new();
    let mut offline_ids = HashSet::new();
    let mut degraded = false;
    for (st, models) in reg.values() {
        if st == "unavailable" {
            degraded = true;
            for m in models {
                offline_ids.insert(m.id.clone());
            }
        }
        for m in models {
            map.insert(m.id.clone(), m.clone());
        }
    }
    for m in verified_models {
        map.insert(m.id.clone(), m);
    }

    (map.into_values().collect(), verified_ids, offline_ids, degraded)
}

async fn dashboard_endpoint(
    State(state): State<Arc<AppState>>,
    req: Request<Body>,
) -> Response {
    let path = req.uri().path().to_string();
    if !admin_authenticated(&state, req.headers()).await {
        return ApiError::new(
            401,
            "admin_required",
            "Ingresá con la clave de administrador para ver el panel.",
        )
        .into_response();
    }
    let (models, verified_ids, offline_ids, degraded) = dashboard_catalog(&state).await;
    if path == "/dashboard/opencode.json" {
        let mut example: Value = serde_json::from_str(&state.opencode_config).unwrap_or(Value::Null);
        let static_models = example
            .pointer("/provider/vertice/models")
            .and_then(|v| v.as_object())
            .cloned()
            .unwrap_or_default();
        let mut out_models = serde_json::Map::new();
        for m in &models {
            if let Some(existing) = static_models.get(&m.id) {
                out_models.insert(m.id.clone(), existing.clone());
            } else {
                let mut name = m.id.as_str();
                for prefix in ["freeai/", "free/", "FREEAI/", "FREE/"] {
                    while let Some(rest) = name.strip_prefix(prefix) {
                        name = rest;
                    }
                }
                let lower = name.to_ascii_lowercase();
                let clean = if lower.ends_with(":free") || lower.ends_with("-free") {
                    &name[..name.len() - 5]
                } else {
                    name
                };
                out_models.insert(m.id.clone(), serde_json::json!({ "name": clean }));
            }
        }
        if let Some(vertice) = example.pointer_mut("/provider/vertice") {
            vertice["models"] = Value::Object(out_models);
        }
        let body = serde_json::to_string_pretty(&example).unwrap_or_default();
        let mut resp = (StatusCode::OK, body).into_response();
        resp.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json; charset=utf-8"),
        );
        resp.headers_mut().insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
        resp.headers_mut().insert(
            header::CONTENT_DISPOSITION,
            HeaderValue::from_static("attachment; filename=\"opencode.json\""),
        );
        return resp;
    }
    json_ok(state.metrics.snapshot(&models, &verified_ids, degraded, &offline_ids))
}

async fn dashboard_model_test_get(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if !admin_authenticated(&state, &headers).await {
        return ApiError::new(401, "admin_required", "Ingresá como administrador.").into_response();
    }
    let mt = state.model_test.lock().await;
    match mt.as_ref() {
        Some(run) => json_ok(serde_json::to_value(run).unwrap_or(Value::Null)),
        None => json_ok(Value::Null),
    }
}

async fn dashboard_model_test_post(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if !admin_authenticated(&state, &headers).await {
        return ApiError::new(401, "admin_required", "Ingresá como administrador.").into_response();
    }
    start_model_test(state, false).await
}

// Tests run server-side without reserving or deducting Vértice account credits.
// The upstream inference calls may still be billed to the service operator.
pub(crate) async fn start_model_test(state: Arc<AppState>, public: bool) -> Response {
    let models: Vec<String> = unified_catalog(&state).await.keys().cloned().collect();
    let total = models.len();
    if total == 0 {
        return ApiError::new(503, "catalog_unavailable", "No hay modelos disponibles para probar.").into_response();
    }
    let run = ModelTestRun {
        started_at: now_ms(),
        finished_at: None,
        total,
        results: Vec::new(),
    };
    {
        let mut mt = state.model_test.lock().await;
        if let Some(previous) = mt.as_ref() {
            if previous.finished_at.is_none() {
                return json_status(StatusCode::ACCEPTED, serde_json::to_value(previous).unwrap_or(Value::Null));
            }
            let cooldown = if public { 3_600_000 } else { MODEL_TEST_COOLDOWN_MS };
            if now_ms().saturating_sub(previous.started_at) < cooldown {
                if public {
                    return json_ok(serde_json::to_value(previous).unwrap_or(Value::Null));
                }
                return ApiError::new(429, "test_cooldown", "Esperá antes de volver a probar todos los modelos.").into_response();
            }
        }
        *mt = Some(run.clone());
    }

    let state_bg = Arc::clone(&state);
    tokio::spawn(async move {
        let idx = Arc::new(Mutex::new(0usize));
        let models = Arc::new(models);
        let mut handles = Vec::new();
        for _ in 0..3.min(total) {
            let st = Arc::clone(&state_bg);
            let models = Arc::clone(&models);
            let idx = Arc::clone(&idx);
            handles.push(tokio::spawn(async move {
                loop {
                    let id = {
                        let mut g = idx.lock().await;
                        if *g >= models.len() {
                            break;
                        }
                        let m = models[*g].clone();
                        *g += 1;
                        m
                    };
                    let started = now_ms();
                    let (status, reason) = match resolve_model(&st, &id).await {
                        Ok(route) => {
                            let mut body = serde_json::json!({
                                "model": id,
                                "messages": [{ "role": "user", "content": "Reply with only the word PONG." }],
                                "stream": false,
                                "max_tokens": 256,
                            });
                            let route = match route {
                                RouteTarget::Unified { mut routes, .. } if !routes.is_empty() => routes.remove(0),
                                other => other,
                            };
                            if matches!(&route, RouteTarget::Free { primary, .. } if matches!(primary.provider.id.as_str(), "unorouter" | "freemodel")) {
                                body.as_object_mut().unwrap().remove("max_tokens");
                                body["max_completion_tokens"] = Value::from(512);
                            }
                            match call_chat_route(&st, route, &body, Duration::from_secs(32)).await {
                                Ok(ChatResult::Json(data)) => {
                                    let reply = data
                                        .pointer("/choices/0/message/content")
                                        .and_then(|v| v.as_str())
                                        .unwrap_or("");
                                    if reply.split(|c: char| !c.is_alphanumeric()).any(|w| w.eq_ignore_ascii_case("PONG")) {
                                        ("active".to_string(), None)
                                    } else {
                                        ("failed".to_string(), Some("invalid_reply".to_string()))
                                    }
                                }
                                Ok(_) => ("failed".to_string(), Some("invalid_reply".to_string())),
                                Err(e) => {
                                    let s = if e.code == "provider_rate_limit" { "limited" } else { "failed" };
                                    (s.to_string(), Some(e.code))
                                }
                            }
                        }
                        Err(e) => ("failed".to_string(), Some(e.code)),
                    };
                    let mut mt = st.model_test.lock().await;
                    if let Some(r) = mt.as_mut() {
                        r.results.push(ModelTestResult {
                            id,
                            status,
                            ms: now_ms().saturating_sub(started),
                            reason,
                        });
                    }
                }
            }));
        }
        for h in handles {
            let _ = h.await;
        }
        let mut mt = state_bg.model_test.lock().await;
        if let Some(r) = mt.as_mut() {
            r.finished_at = Some(now_ms());
        }
    });

    json_status(StatusCode::ACCEPTED, serde_json::to_value(run).unwrap_or(Value::Null))
}

async fn kado_status(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if !admin_authenticated(&state, &headers).await {
        return ApiError::new(401, "admin_required", "Kado está en prueba privada. Ingresá desde el Dashboard.").into_response();
    }
    let k = state.kado.lock().await;
    json_ok(serde_json::json!({
        "configured": k.configured,
        "ready": k.ready,
        "plain": k.plain,
        "stream": k.stream,
        "model": "kado",
    }))
}

async fn kado_chat(State(state): State<Arc<AppState>>, headers: HeaderMap, body: Bytes) -> Response {
    if !admin_authenticated(&state, &headers).await {
        return ApiError::new(401, "admin_required", "Kado está en prueba privada. Ingresá desde el Dashboard.").into_response();
    }
    let (key, user, _permit) = {
        let k = state.kado.lock().await;
        if !k.ready {
            return ApiError::new(503, "kado_unavailable", "Kado todavía no superó las pruebas de conexión.").into_response();
        }
        let Ok(permit) = k.slot.clone().try_acquire_owned() else {
            return ApiError::new(429, "kado_busy", "Ya hay una respuesta de Kado en curso.").into_response();
        };
        (k.key.clone(), k.user.clone(), permit)
    };
    let sfs = headers.get("sec-fetch-site").and_then(|v| v.to_str().ok());
    if !matches!(sfs, None | Some("same-origin") | Some("none")) {
        return ApiError::new(403, "invalid_origin", "Abrí el chat desde Vértice.").into_response();
    }
    let res = async {
        let body = read_json_body(&headers, body).await?;
        let msgs = body.get("messages").and_then(|v| v.as_array());
        let total_len: usize = msgs
            .map(|a| a.iter().filter_map(|m| m.get("content").and_then(|c| c.as_str())).map(str::len).sum())
            .unwrap_or(0);
        if body.get("model").and_then(|v| v.as_str()) != Some("kado")
            || msgs.is_none_or(|a| a.is_empty() || a.len() > 100 || a.iter().any(|m| {
                let r = m.get("role").and_then(|v| v.as_str());
                let c = m.get("content").and_then(|v| v.as_str());
                !matches!(r, Some("user") | Some("assistant")) || c.is_none_or(|s| s.trim().is_empty())
            }))
            || total_len > 96_000
            || !body.get("stream").is_none_or(|v| v.is_boolean())
        {
            return Err(ApiError::new(400, "invalid_request", "Kado admite conversaciones de texto en Chat."));
        }
        let stream = body.get("stream").and_then(|v| v.as_bool()).unwrap_or(false);
        let clean_msgs: Vec<Value> = msgs
            .unwrap()
            .iter()
            .map(|m| serde_json::json!({ "role": m["role"], "content": m["content"] }))
            .collect();
        let resp = state
            .client
            .post("https://api.kado.so/v1/chat/completions")
            .bearer_auth(&key)
            .header("accept", if stream { "text/event-stream" } else { "application/json" })
            .timeout(Duration::from_secs(90))
            .json(&serde_json::json!({
                "model": "kado",
                "messages": clean_msgs,
                "stream": stream,
                "safety_identifier": user,
                "max_tokens": 1024,
            }))
            .send()
            .await
            .map_err(|_| ApiError::new(502, "kado_connection_error", "Falló la conexión con Kado."))?;
        if !resp.status().is_success() {
            let st = resp.status().as_u16();
            let code = if st == 429 { 429 } else if st == 403 { 403 } else { 502 };
            return Err(ApiError::new(code, "kado_provider_error", format!("Kado devolvió HTTP {st}.")));
        }
        if stream {
            let s = resp.bytes_stream().map(|r| r.map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e)));
            let mut r = Response::new(Body::from_stream(s));
            r.headers_mut().insert(header::CONTENT_TYPE, HeaderValue::from_static("text/event-stream; charset=utf-8"));
            r.headers_mut().insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache, no-transform"));
            Ok(r)
        } else {
            let data: Value = resp.json().await.map_err(|_| ApiError::new(502, "kado_empty", "Kado devolvió una respuesta vacía."))?;
            if data.pointer("/choices/0/message/content").and_then(|v| v.as_str()).is_none_or(|s| s.trim().is_empty()) {
                return Err(ApiError::new(502, "kado_empty", "Kado devolvió una respuesta vacía."));
            }
            Ok(json_ok(data))
        }
    }
    .await;
    match res {
        Ok(r) => r,
        Err(e) => e.into_response(),
    }
}

async fn freepi_status(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if !admin_authenticated(&state, &headers).await {
        return ApiError::new(401, "admin_required", "Freepi está en prueba privada. Ingresá desde el Dashboard.").into_response();
    }
    let f = state.freepi.lock().await;
    json_ok(serde_json::json!({
        "configured": f.configured,
        "ready": f.ready,
        "plain": f.plain,
        "stream": f.stream,
        "model": "freepi/deepseek-v4.1-flash",
    }))
}

async fn freepi_chat(State(state): State<Arc<AppState>>, headers: HeaderMap, body: Bytes) -> Response {
    if !admin_authenticated(&state, &headers).await {
        return ApiError::new(401, "admin_required", "Freepi está en prueba privada. Ingresá desde el Dashboard.").into_response();
    }
    let (key, _permit) = {
        let f = state.freepi.lock().await;
        if !f.ready {
            return ApiError::new(503, "freepi_unavailable", "Freepi todavía no superó las pruebas de conexión.").into_response();
        }
        let Ok(permit) = f.slot.clone().try_acquire_owned() else {
            return ApiError::new(429, "freepi_busy", "Ya hay una respuesta de Freepi en curso.").into_response();
        };
        (f.key.clone(), permit)
    };
    let res = async {
        let body = read_json_body(&headers, body).await?;
        let msgs = body.get("messages").and_then(|v| v.as_array());
        let total_len: usize = msgs
            .map(|a| a.iter().filter_map(|m| m.get("content").and_then(|c| c.as_str())).map(str::len).sum())
            .unwrap_or(0);
        if body.get("model").and_then(|v| v.as_str()) != Some("freepi/deepseek-v4.1-flash")
            || msgs.is_none_or(|a| a.is_empty() || a.len() > 100 || a.iter().any(|m| {
                let r = m.get("role").and_then(|v| v.as_str());
                let c = m.get("content").and_then(|v| v.as_str());
                !matches!(r, Some("user") | Some("assistant")) || c.is_none_or(|s| s.trim().is_empty())
            }))
            || total_len > 96_000
            || !body.get("stream").is_none_or(|v| v.is_boolean())
        {
            return Err(ApiError::new(400, "invalid_request", "Freepi admite conversaciones de texto en Chat."));
        }
        if body.get("consent").and_then(|v| v.as_bool()) != Some(true) {
            return Err(ApiError::new(400, "freepi_consent_required", "Confirmá las condiciones de Freepi antes de enviar mensajes."));
        }
        let stream = body.get("stream").and_then(|v| v.as_bool()).unwrap_or(false);
        let clean_msgs: Vec<Value> = msgs
            .unwrap()
            .iter()
            .map(|m| serde_json::json!({ "role": m["role"], "content": m["content"] }))
            .collect();
        let resp = state
            .client
            .post("https://inference.freepi.ai/v1/chat/completions")
            .bearer_auth(&key)
            .header("accept", if stream { "text/event-stream" } else { "application/json" })
            .timeout(Duration::from_secs(90))
            .json(&serde_json::json!({
                "model": "deepseek-v4.1-flash",
                "messages": clean_msgs,
                "stream": stream,
                "max_tokens": 1024,
            }))
            .send()
            .await
            .map_err(|_| ApiError::new(502, "freepi_connection_error", "Falló la conexión con Freepi."))?;
        if !resp.status().is_success() {
            let st = resp.status().as_u16();
            let code = if st == 429 { 429 } else if st == 403 { 403 } else { 502 };
            return Err(ApiError::new(code, "freepi_provider_error", format!("Freepi devolvió HTTP {st}.")));
        }
        if stream {
            let s = resp.bytes_stream().map(|r| r.map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e)));
            let mut r = Response::new(Body::from_stream(s));
            r.headers_mut().insert(header::CONTENT_TYPE, HeaderValue::from_static("text/event-stream; charset=utf-8"));
            r.headers_mut().insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache, no-transform"));
            Ok(r)
        } else {
            let data: Value = resp.json().await.map_err(|_| ApiError::new(502, "freepi_empty", "Freepi devolvió una respuesta vacía."))?;
            if data.pointer("/choices/0/message/content").and_then(|v| v.as_str()).is_none_or(|s| s.trim().is_empty()) {
                return Err(ApiError::new(502, "freepi_empty", "Freepi devolvió una respuesta vacía."));
            }
            Ok(json_ok(data))
        }
    }
    .await;
    match res {
        Ok(r) => r,
        Err(e) => e.into_response(),
    }
}

async fn venice_status(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if !admin_authenticated(&state, &headers).await {
        return ApiError::new(401, "admin_required", "Ingresá como administrador.").into_response();
    }
    let v = state.venice.lock().await;
    json_ok(serde_json::json!({
        "status": v.status,
        "http": v.http,
        "detail": v.detail,
    }))
}

async fn puter_call(helper: &PuterHelper, prompt: &str) -> Result<String, String> {
    let id = {
        let mut g = helper.next_id.lock().await;
        *g += 1;
        *g
    };
    let (tx, rx) = oneshot::channel();
    helper.pending.lock().await.insert(id, tx);
    let line = serde_json::json!({ "id": id, "prompt": prompt, "model": PUTER_MODEL }).to_string() + "\n";
    let write_res = {
        let mut stdin = helper.stdin.lock().await;
        match stdin.write_all(line.as_bytes()).await {
            Ok(()) => stdin.flush().await,
            Err(e) => Err(e),
        }
    };
    if write_res.is_err() {
        helper.pending.lock().await.remove(&id);
        return Err("helper_write_error".to_string());
    }
    match tokio::time::timeout(Duration::from_secs(46), rx).await {
        Ok(Ok(res)) => res,
        _ => {
            helper.pending.lock().await.remove(&id);
            Err("timeout".to_string())
        }
    }
}

async fn init_puter(state: Arc<AppState>) {
    let token = match std::env::var("PUTER_AUTH_TOKEN") {
        Ok(v) if !v.trim().is_empty() => v.trim().to_string(),
        _ => {
            state.puter.lock().await.status = "not_configured".to_string();
            return;
        }
    };
    let mut child = match Command::new("node")
        .arg("puter-helper.mjs")
        .env("PUTER_AUTH_TOKEN", token)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::inherit())
        .kill_on_drop(true)
        .spawn()
    {
        Ok(c) => c,
        Err(_) => {
            state.puter.lock().await.status = "connection_or_auth_error".to_string();
            return;
        }
    };
    let (Some(stdin), Some(stdout)) = (child.stdin.take(), child.stdout.take()) else {
        state.puter.lock().await.status = "connection_or_auth_error".to_string();
        return;
    };
    let pending: Arc<Mutex<HashMap<u64, oneshot::Sender<Result<String, String>>>>> =
        Arc::new(Mutex::new(HashMap::new()));
    let pending_reader = Arc::clone(&pending);
    let state_reader = Arc::clone(&state);
    tokio::spawn(async move {
        let _child = child;
        let mut lines = BufReader::new(stdout).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            if let Ok(val) = serde_json::from_str::<Value>(&line) {
                if let Some(id) = val.get("id").and_then(|v| v.as_u64()) {
                    if let Some(tx) = pending_reader.lock().await.remove(&id) {
                        if val.get("ok").and_then(|v| v.as_bool()) == Some(true) {
                            let content = val
                                .get("content")
                                .and_then(|v| v.as_str())
                                .unwrap_or("")
                                .to_string();
                            let _ = tx.send(Ok(content));
                        } else {
                            let err = val
                                .get("error")
                                .and_then(|v| v.as_str())
                                .unwrap_or("puter_error")
                                .to_string();
                            let _ = tx.send(Err(err));
                        }
                    }
                }
            }
        }
        let mut p = state_reader.puter.lock().await;
        p.ready = false;
        p.helper = None;
        if p.status == "ok" {
            p.status = "connection_or_auth_error".to_string();
        }
    });

    let helper = Arc::new(PuterHelper {
        stdin: Mutex::new(stdin),
        pending,
        next_id: Mutex::new(0),
    });
    match puter_call(&helper, "Reply only PONG.").await {
        Ok(reply) if reply.to_ascii_uppercase().contains("PONG") => {
            let mut p = state.puter.lock().await;
            p.ready = true;
            p.status = "ok".to_string();
            p.helper = Some(helper);
            println!("[puter] helper ready");
        }
        Ok(_) => {
            let mut p = state.puter.lock().await;
            p.status = "invalid_response".to_string();
            println!("[puter] helper invalid_response");
        }
        Err(_) => {
            let mut p = state.puter.lock().await;
            p.status = "connection_or_auth_error".to_string();
            println!("[puter] helper connection_or_auth_error");
        }
    }
}

async fn puter_status(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if !admin_authenticated(&state, &headers).await {
        return ApiError::new(401, "admin_required", "Puter requiere acceso privado.").into_response();
    }
    let p = state.puter.lock().await;
    json_ok(serde_json::json!({ "ready": p.ready, "status": p.status, "model": PUTER_MODEL }))
}

async fn puter_chat_endpoint(State(state): State<Arc<AppState>>, headers: HeaderMap, body: Bytes) -> Response {
    if !admin_authenticated(&state, &headers).await {
        return ApiError::new(401, "admin_required", "Puter requiere acceso privado.").into_response();
    }
    let helper = {
        let p = state.puter.lock().await;
        if !p.ready {
            return ApiError::new(503, "puter_unavailable", "Puter no está disponible.").into_response();
        }
        p.helper.clone()
    };
    let body = match read_json_body(&headers, body).await {
        Ok(b) => b,
        Err(e) => return e.into_response(),
    };
    let prompt = body.get("prompt").and_then(|v| v.as_str()).unwrap_or("");
    if prompt.is_empty() || prompt.len() > 12_000 {
        return ApiError::new(400, "invalid_prompt", "Prompt inválido.").into_response();
    }
    let Some(helper) = helper else {
        return ApiError::new(503, "puter_unavailable", "Puter no está disponible.").into_response();
    };
    match puter_call(&helper, prompt).await {
        Ok(text) => json_ok(serde_json::json!({ "text": text })),
        Err(_) => ApiError::new(502, "puter_error", "Puter no pudo responder.").into_response(),
    }
}

async fn puter_public_chat(state: &AppState, body: Value) -> Response {
    let public_model = canonical_model(body.get("model").and_then(Value::as_str).unwrap_or(PUTER_PUBLIC_ID));
    let msgs = body.get("messages").and_then(|v| v.as_array()).unwrap();
    if msgs.iter().any(|m| {
        let r = m.get("role").and_then(|v| v.as_str());
        !matches!(r, Some("system") | Some("user") | Some("assistant"))
            || m.get("content").and_then(|v| v.as_str()).is_none()
    }) || body.get("tools").and_then(|v| v.as_array()).is_some_and(|a| !a.is_empty())
    {
        return ApiError::new(400, "unsupported_input", "Puter admite mensajes de texto en esta ruta.").into_response();
    }
    let prompt: String = msgs
        .iter()
        .map(|m| format!("{}: {}", m["role"].as_str().unwrap_or(""), m["content"].as_str().unwrap_or("")))
        .collect::<Vec<_>>()
        .join("\n");
    if prompt.len() > 12_000 {
        return ApiError::new(413, "prompt_too_large", "El mensaje es demasiado largo.").into_response();
    }

    let (helper, permit) = {
        let mut p = state.puter.lock().await;
        if !p.ready {
            return ApiError::new(503, "puter_unavailable", "Puter no está disponible.").into_response();
        }
        let today = format!("{}", now_ms() / 86_400_000);
        if p.day != today {
            p.day = today;
            p.count = 0;
        }
        let permit = p.slots.clone().try_acquire_owned();
        let (true, Ok(permit)) = (p.count < 300, permit) else {
            return ApiError::new(429, "puter_limit", "Puter alcanzó el límite de uso público.").into_response();
        };
        p.count += 1;
        (p.helper.clone(), permit)
    };

    let res = if let Some(h) = helper {
        puter_call(&h, &prompt).await
    } else {
        Err("unavailable".to_string())
    };
    drop(permit);

    match res {
        Ok(content) if !content.is_empty() => {
            let mut rnd = [0u8; 8];
            rand::thread_rng().fill_bytes(&mut rnd);
            let id = format!("chatcmpl-{}", hex::encode(rnd));
            let created = now_ms() / 1000;
            if body.get("stream").and_then(|v| v.as_bool()).unwrap_or(false) {
                let c1 = serde_json::json!({
                    "id": id, "created": created, "model": public_model,
                    "object": "chat.completion.chunk",
                    "choices": [{ "index": 0, "delta": { "role": "assistant", "content": content }, "finish_reason": null }]
                });
                let c2 = serde_json::json!({
                    "id": id, "created": created, "model": public_model,
                    "object": "chat.completion.chunk",
                    "choices": [{ "index": 0, "delta": {}, "finish_reason": "stop" }]
                });
                let sse = format!("data: {c1}\n\ndata: {c2}\n\ndata: [DONE]\n\n");
                let mut r = (StatusCode::OK, sse).into_response();
                r.headers_mut().insert(header::CONTENT_TYPE, HeaderValue::from_static("text/event-stream; charset=utf-8"));
                r.headers_mut().insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
                r
            } else {
                json_ok(serde_json::json!({
                    "id": id, "created": created, "model": public_model,
                    "object": "chat.completion",
                    "choices": [{ "index": 0, "message": { "role": "assistant", "content": content }, "finish_reason": "stop" }]
                }))
            }
        }
        _ => ApiError::new(502, "puter_error", "Puter no pudo responder.").into_response(),
    }
}

async fn selftest_endpoint(
    State(state): State<Arc<AppState>>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    let token = std::env::var("DUCK_SELFTEST_TOKEN").unwrap_or_default();
    if token.is_empty() || q.get("token").map(String::as_str) != Some(token.as_str()) {
        return ApiError::new(404, "not_found", "Ruta inexistente.").into_response();
    }
    let st = state.selftest.lock().await;
    json_ok(serde_json::json!({ "running": st.running, "results": st.results }))
}

fn work_err(e: WorkError) -> Response {
    ApiError::new(e.status, e.code, e.message).into_response()
}

async fn work_list_or_create(
    State(state): State<Arc<AppState>>,
    method: Method,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let owner = match extract_work_owner(headers.get(header::AUTHORIZATION).and_then(|v| v.to_str().ok())) {
        Ok(o) => o,
        Err(e) => return work_err(e),
    };
    if method == Method::GET {
        return match state.work.list_spaces(&owner) {
            Ok(v) => json_ok(v),
            Err(e) => work_err(e),
        };
    }
    if method == Method::POST {
        let json = match read_json_body(&headers, body).await {
            Ok(j) => j,
            Err(e) => return e.into_response(),
        };
        return match state.work.create_space(&owner, json).await {
            Ok(v) => json_status(StatusCode::ACCEPTED, v),
            Err(e) => work_err(e),
        };
    }
    ApiError::new(405, "work_method", "Método no permitido.").into_response()
}

async fn work_item_handler(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    method: Method,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let owner = match extract_work_owner(headers.get(header::AUTHORIZATION).and_then(|v| v.to_str().ok())) {
        Ok(o) => o,
        Err(e) => return work_err(e),
    };
    if method == Method::GET {
        return match state.work.get_space(&owner, &id) {
            Ok(item) => json_ok(work::describe(&item, true)),
            Err(e) => work_err(e),
        };
    }
    if method == Method::POST {
        let item = match state.work.get_space(&owner, &id) {
            Ok(i) => i,
            Err(e) => return work_err(e),
        };
        let json = match read_json_body(&headers, body).await {
            Ok(j) => j,
            Err(e) => return e.into_response(),
        };
        return match state.work.start_space(&owner, item, json).await {
            Ok(v) => json_status(StatusCode::ACCEPTED, v),
            Err(e) => work_err(e),
        };
    }
    if method == Method::DELETE {
        return match state.work.delete_space(&owner, &id) {
            Ok(v) => json_ok(v),
            Err(e) => work_err(e),
        };
    }
    ApiError::new(405, "work_method", "Método no permitido.").into_response()
}

async fn work_archive_handler(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Response {
    let owner = match extract_work_owner(headers.get(header::AUTHORIZATION).and_then(|v| v.to_str().ok())) {
        Ok(o) => o,
        Err(e) => return work_err(e),
    };
    match state.work.archive_zip(&owner, &id) {
        Ok(bytes) => {
            let mut resp = (StatusCode::OK, bytes).into_response();
            resp.headers_mut().insert(header::CONTENT_TYPE, HeaderValue::from_static("application/zip"));
            resp.headers_mut().insert(header::CONTENT_DISPOSITION, HeaderValue::from_static("attachment; filename=\"vertice-work.zip\""));
            resp.headers_mut().insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
            resp
        }
        Err(e) => work_err(e),
    }
}

async fn work_file_handler(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Query(q): Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> Response {
    let owner = match extract_work_owner(headers.get(header::AUTHORIZATION).and_then(|v| v.to_str().ok())) {
        Ok(o) => o,
        Err(e) => return work_err(e),
    };
    let item = match state.work.get_space(&owner, &id) {
        Ok(i) => i,
        Err(e) => return work_err(e),
    };
    let target = q.get("path").map(String::as_str).unwrap_or("");
    let Some(file) = item.files.iter().find(|f| f.path == target) else {
        return ApiError::new(404, "work_file_not_found", "No encontramos ese archivo.").into_response();
    };
    let filename = file.path.rsplit('/').next().unwrap_or("file");
    let mut resp = (StatusCode::OK, file.text.clone()).into_response();
    resp.headers_mut().insert(header::CONTENT_TYPE, HeaderValue::from_static("application/octet-stream"));
    if let Ok(hv) = HeaderValue::from_str(&format!("attachment; filename=\"{filename}\"")) {
        resp.headers_mut().insert(header::CONTENT_DISPOSITION, hv);
    }
    resp.headers_mut().insert(header::X_CONTENT_TYPE_OPTIONS, HeaderValue::from_static("nosniff"));
    resp.headers_mut().insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    resp
}

#[tokio::main]
async fn main() {
    let config = read_config().expect("Configuración inválida");
    let (assets, opencode_config) = load_assets().expect("No se pudieron cargar los assets");
    let free_providers = create_free_providers();
    let metrics = DashboardMetrics::new();

    let client = Client::builder()
        .pool_max_idle_per_host(32)
        .tcp_nodelay(true)
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .expect("No se pudo inicializar cliente HTTP");

    let kado_key = std::env::var("KADO_API_KEY").unwrap_or_default().trim().to_string();
    let kado_user = std::env::var("KADO_ADMIN_SAFETY_ID").unwrap_or_default().trim().to_string();
    let kado_configured = !kado_key.is_empty() && kado_user.starts_with("usr_") && kado_user.len() == 36;

    let freepi_key = std::env::var("FREEPI_API_KEY").unwrap_or_default().trim().to_string();
    let freepi_configured = !freepi_key.is_empty();

    // Deferred circular reference for WorkService
    let state_holder: Arc<Mutex<Option<Arc<AppState>>>> = Arc::new(Mutex::new(None));
    let holder_has = Arc::clone(&state_holder);
    let holder_comp = Arc::clone(&state_holder);

    let db_path = std::env::var("WORK_DB_PATH")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "./data/work.sqlite".to_string());

    let work = WorkService::new(
        &db_path,
        Arc::new(move |model_id: &str| {
            let holder = Arc::clone(&holder_has);
            let m = model_id.to_string();
            Box::pin(async move {
                let st = holder.lock().await.clone();
                match st {
                    Some(s) => resolve_model(&s, &m).await.is_ok(),
                    None => false,
                }
            })
        }),
        Arc::new(move |model_id: String, messages: Vec<Value>| {
            let holder = Arc::clone(&holder_comp);
            Box::pin(async move {
                let st = holder
                    .lock()
                    .await
                    .clone()
                    .ok_or_else(|| WorkError::new(500, "internal_error", "Estado no listo."))?;
                let route = resolve_model(&st, &model_id)
                    .await
                    .map_err(|e| WorkError::new(e.status, e.code, e.message))?;
                let mut tracker = st.metrics.track_request(&model_id, None);
                let body = serde_json::json!({
                    "model": model_id,
                    "messages": messages,
                    "stream": false,
                });
                match call_chat_route(&st, route, &body, Duration::from_secs(80)).await {
                    Ok(ChatResult::Json(data)) => {
                        let text = data
                            .pointer("/choices/0/message/content")
                            .and_then(|v| v.as_str())
                            .unwrap_or("")
                            .to_string();
                        if !text.trim().is_empty() {
                            tracker.finish("ok", None);
                            Ok(text)
                        } else {
                            tracker.finish("error", None);
                            Err(WorkError::new(
                                502,
                                "work_model_empty",
                                "El modelo devolvió una respuesta vacía.",
                            ))
                        }
                    }
                    Ok(_) => {
                        tracker.finish("error", None);
                        Err(WorkError::new(502, "work_model_empty", "El modelo devolvió una respuesta vacía."))
                    }
                    Err(e) => {
                        tracker.finish("error", None);
                        Err(WorkError::new(e.status, e.code, e.message))
                    }
                }
            })
        }),
    )
    .expect("No se pudo inicializar WorkService");

    let addr = format!("{}:{}", config.host, config.port);
    let state = Arc::new(AppState {
        client,
        config,
        free_providers,
        unified: Mutex::new((0, UnifiedCatalog::default())),
        metrics,
        work,
        assets,
        opencode_config,
        admin_sessions: Mutex::new(HashMap::new()),
        admin_attempts: Mutex::new(HashMap::new()),
        dashboard_regular: Mutex::new(HashMap::new()),
        dashboard_refreshed: Mutex::new(0),
        model_test: Mutex::new(None),
        kado: Mutex::new(KadoState {
            configured: kado_configured,
            key: kado_key,
            user: kado_user,
            ready: false,
            plain: "pending".to_string(),
            stream: "pending".to_string(),
            slot: Arc::new(Semaphore::new(1)),
        }),
        freepi: Mutex::new(FreepiState {
            configured: freepi_configured,
            key: freepi_key,
            ready: false,
            plain: "pending".to_string(),
            stream: "pending".to_string(),
            slot: Arc::new(Semaphore::new(1)),
        }),
        venice: Mutex::new(VeniceGuestState {
            status: "pending".to_string(),
            http: None,
            detail: None,
        }),
        puter: Mutex::new(PuterState {
            ready: false,
            status: if std::env::var("PUTER_AUTH_TOKEN").ok().filter(|s| !s.trim().is_empty()).is_some() {
                "pending".to_string()
            } else {
                "not_configured".to_string()
            },
            day: String::new(),
            count: 0,
            slots: Arc::new(Semaphore::new(2)),
            helper: None,
        }),
        selftest: Mutex::new(SelftestState {
            running: false,
            results: Vec::new(),
        }),
    });
    *state_holder.lock().await = Some(Arc::clone(&state));

    // Spawn background verifiers for free providers
    for fp in &state.free_providers {
        let client = state.client.clone();
        let fp = Arc::clone(fp);
        tokio::spawn(async move {
            // A failed catalog takes every model of the provider offline, so retry
            // sooner (1, 2, 4… minutes) instead of waiting for the regular cycle.
            const CYCLE_SECS: u64 = 15 * 60;
            let mut retry = 60;
            loop {
                verify_free_provider(&client, Arc::clone(&fp)).await;
                let wait = if fp.state.lock().await.error.is_some() { retry } else { CYCLE_SECS };
                retry = if wait == CYCLE_SECS { 60 } else { (retry * 2).min(CYCLE_SECS) };
                tokio::time::sleep(Duration::from_secs(wait)).await;
            }
        });
    }

    // Spawn Kado / Freepi / Venice probes
    let state_kado = Arc::clone(&state);
    tokio::spawn(async move {
        let (configured, key, user) = {
            let k = state_kado.kado.lock().await;
            (k.configured, k.key.clone(), k.user.clone())
        };
        if !configured {
            return;
        }
        let mut plain = "provider_error".to_string();
        let mut stream_st = "provider_error".to_string();
        for is_stream in [false, true] {
            let resp = state_kado
                .client
                .post("https://api.kado.so/v1/chat/completions")
                .bearer_auth(&key)
                .header("accept", if is_stream { "text/event-stream" } else { "application/json" })
                .timeout(Duration::from_secs(45))
                .json(&serde_json::json!({
                    "model": "kado",
                    "messages": [{ "role": "user", "content": "Reply with only the word PONG." }],
                    "stream": is_stream,
                    "safety_identifier": user,
                    "max_tokens": 1024,
                }))
                .send()
                .await;
            let res = match resp {
                Ok(r) if !r.status().is_success() => format!("http_{}", r.status().as_u16()),
                Ok(r) if !is_stream => {
                    let ok = r.json::<Value>().await.ok().is_some_and(|d| {
                        d.pointer("/choices/0/message/content")
                            .and_then(|v| v.as_str())
                            .is_some_and(|s| s.to_ascii_uppercase().contains("PONG"))
                    });
                    if ok { "ok".to_string() } else { "invalid_response".to_string() }
                }
                Ok(r) => {
                    let is_sse = r.headers().get(header::CONTENT_TYPE).and_then(|v| v.to_str().ok()).is_some_and(|ct| ct.starts_with("text/event-stream"));
                    let raw = r.text().await.unwrap_or_default();
                    let mut ans = String::new();
                    let mut fin = false;
                    for line in raw.lines() {
                        if let Some(rest) = line.strip_prefix("data:") {
                            let item = rest.trim();
                            if item == "[DONE]" {
                                fin = true;
                            } else if let Ok(ev) = serde_json::from_str::<Value>(item) {
                                if let Some(d) = ev.pointer("/choices/0/delta/content").and_then(|v| v.as_str()) {
                                    ans.push_str(d);
                                }
                            }
                        }
                    }
                    if is_sse && fin && ans.to_ascii_uppercase().contains("PONG") {
                        "ok".to_string()
                    } else {
                        "invalid_stream".to_string()
                    }
                }
                Err(_) => "provider_error".to_string(),
            };
            if is_stream { stream_st = res; } else { plain = res; }
        }
        let mut k = state_kado.kado.lock().await;
        k.plain = plain.clone();
        k.stream = stream_st.clone();
        k.ready = plain == "ok" && stream_st == "ok";
        println!("[kado] private chat QA {} {}", plain, stream_st);
    });

    // Freepi QA probe
    let state_freepi = Arc::clone(&state);
    tokio::spawn(async move {
        let (configured, key) = {
            let f = state_freepi.freepi.lock().await;
            (f.configured, f.key.clone())
        };
        if !configured {
            return;
        }
        let cat_ok = match state_freepi
            .client
            .get("https://inference.freepi.ai/v1/models")
            .bearer_auth(&key)
            .timeout(Duration::from_secs(15))
            .send()
            .await
        {
            Ok(r) if r.status().is_success() => r
                .json::<Value>()
                .await
                .ok()
                .and_then(|d| d.get("data")?.as_array().cloned())
                .is_some_and(|arr| {
                    arr.iter()
                        .any(|m| m.get("id").and_then(|v| v.as_str()) == Some("deepseek-v4.1-flash"))
                }),
            _ => false,
        };
        if !cat_ok {
            let mut f = state_freepi.freepi.lock().await;
            f.plain = "catalog_unavailable".to_string();
            f.stream = "catalog_unavailable".to_string();
            return;
        }
        let mut plain = "provider_error".to_string();
        let mut stream_st = "provider_error".to_string();
        for is_stream in [false, true] {
            let resp = state_freepi
                .client
                .post("https://inference.freepi.ai/v1/chat/completions")
                .bearer_auth(&key)
                .header("accept", if is_stream { "text/event-stream" } else { "application/json" })
                .timeout(Duration::from_secs(45))
                .json(&serde_json::json!({
                    "model": "deepseek-v4.1-flash",
                    "messages": [{ "role": "user", "content": "Reply with only the word PONG." }],
                    "stream": is_stream,
                    "max_tokens": 1024,
                }))
                .send()
                .await;
            let res = match resp {
                Ok(r) if !r.status().is_success() => format!("http_{}", r.status().as_u16()),
                Ok(r) if !is_stream => {
                    let ok = r.json::<Value>().await.ok().is_some_and(|d| {
                        d.pointer("/choices/0/message/content")
                            .and_then(|v| v.as_str())
                            .is_some_and(|s| s.to_ascii_uppercase().contains("PONG"))
                    });
                    if ok { "ok".to_string() } else { "invalid_response".to_string() }
                }
                Ok(r) => {
                    let is_sse = r.headers().get(header::CONTENT_TYPE).and_then(|v| v.to_str().ok()).is_some_and(|ct| ct.starts_with("text/event-stream"));
                    let raw = r.text().await.unwrap_or_default();
                    let mut ans = String::new();
                    let mut fin = false;
                    for line in raw.lines() {
                        if let Some(rest) = line.strip_prefix("data:") {
                            let item = rest.trim();
                            if item == "[DONE]" {
                                fin = true;
                            } else if let Ok(ev) = serde_json::from_str::<Value>(item) {
                                if let Some(d) = ev.pointer("/choices/0/delta/content").and_then(|v| v.as_str()) {
                                    ans.push_str(d);
                                }
                            }
                        }
                    }
                    if is_sse && fin && ans.to_ascii_uppercase().contains("PONG") {
                        "ok".to_string()
                    } else {
                        "invalid_stream".to_string()
                    }
                }
                Err(_) => "provider_error".to_string(),
            };
            if is_stream { stream_st = res; } else { plain = res; }
        }
        let mut f = state_freepi.freepi.lock().await;
        f.plain = plain.clone();
        f.stream = stream_st.clone();
        f.ready = plain == "ok" && stream_st == "ok";
        println!("[freepi] private chat QA {} {}", plain, stream_st);
    });

    // Venice guest probe
    let state_venice = Arc::clone(&state);
    tokio::spawn(async move {
        let version = match state_venice
            .client
            .get("https://venice.ai/api/venice/version")
            .timeout(Duration::from_secs(8))
            .send()
            .await
        {
            Ok(r) if r.status().is_success() => r
                .text()
                .await
                .unwrap_or_default()
                .trim()
                .chars()
                .take(120)
                .collect::<String>(),
            _ => String::new(),
        };
        let mut rnd_req = [0u8; 4];
        let mut rnd_dist = [0u8; 16];
        let mut rnd_user = [0u8; 8];
        rand::thread_rng().fill_bytes(&mut rnd_req);
        rand::thread_rng().fill_bytes(&mut rnd_dist);
        rand::thread_rng().fill_bytes(&mut rnd_user);
        let mut req = state_venice
            .client
            .post("https://outerface.venice.ai/api/inference/chat")
            .timeout(Duration::from_secs(25))
            .header("content-type", "application/json")
            .header("accept", "text/event-stream")
            .header("origin", "https://venice.ai")
            .header("referer", "https://venice.ai/")
            .header("x-venice-distinct-id", hex::encode(rnd_dist))
            .header("x-venice-request-timestamp-ms", now_ms().to_string())
            .header("x-venice-locale", "en");
        if !version.is_empty() && !version.starts_with('{') {
            if let Ok(hv) = HeaderValue::from_str(&version) {
                req = req.header("x-venice-version", hv);
            }
        }
        let body = serde_json::json!({
            "clientProcessingTime": 1,
            "conversationType": "text",
            "includeVeniceSystemPrompt": true,
            "isCharacter": false,
            "modelId": "deepseek-v4-flash",
            "prompt": [{ "role": "user", "content": "Reply with the single word PONG." }],
            "reasoning": false,
            "requestId": hex::encode(rnd_req),
            "simpleMode": false,
            "systemPrompt": "",
            "temperature": 0,
            "topP": 0.9,
            "userId": format!("user_anon_{}", hex::encode(rnd_user)),
            "webEnabled": false,
            "webScrapeEnabled": false,
            "xSearchEnabled": false
        });
        match req.json(&body).send().await {
            Ok(r) => {
                let code = r.status().as_u16();
                let status = if !r.status().is_success() {
                    format!("http_{code}")
                } else {
                    let mut text = String::new();
                    let mut s = r.bytes_stream();
                    while let Some(Ok(chunk)) = s.next().await {
                        text.push_str(&String::from_utf8_lossy(&chunk));
                        if text.len() > 65536 {
                            break;
                        }
                    }
                    if text.contains("\"kind\"") && text.contains("\"content\"") && text.to_ascii_lowercase().contains("pong") {
                        "ok".to_string()
                    } else {
                        "invalid_response".to_string()
                    }
                };
                let mut v = state_venice.venice.lock().await;
                v.http = Some(code);
                v.status = status;
                println!("[venice-guest-probe] http={} status={}", code, v.status);
            }
            Err(e) => {
                let mut v = state_venice.venice.lock().await;
                v.status = if e.is_timeout() { "timeout" } else { "connection_error" }.to_string();
                v.detail = Some(if e.is_timeout() { "timeout" } else { "connect" }.to_string());
                println!("[venice-guest-probe] {}", v.status);
            }
        }
    });

    // Puter JS sidecar initialization (only runs when PUTER_AUTH_TOKEN is set)
    tokio::spawn(init_puter(Arc::clone(&state)));

    let cors = CorsLayer::new()
        .allow_origin(Any)
        .allow_methods([Method::GET, Method::POST, Method::OPTIONS])
        .allow_headers([header::CONTENT_TYPE, header::AUTHORIZATION]);

    let app = if std::env::var("VERTICE_V2").as_deref() == Ok("1") {
        let platform = platform::Platform::connect().await.expect("Vértice 2.0: configuración PostgreSQL inválida");
        platform::router(platform).route("/health", get(health_endpoint))
    } else {
        let mut legacy = Router::new()
        .route("/", get(health_or_home))
        .route("/health", get(health_endpoint))
        .route("/v1/models", get(models_endpoint))
        .route("/v1/providers", get(providers_endpoint))
        .route("/v1/chat/completions", post(chat_completions_endpoint))
        .route("/v1/admin/login", post(admin_login))
        .route("/v1/admin/logout", post(admin_logout))
        .route("/v1/dashboard", get(dashboard_endpoint))
        .route("/dashboard/opencode.json", get(dashboard_endpoint))
        .route("/v1/dashboard/model-test", get(dashboard_model_test_get).post(dashboard_model_test_post))
        .route("/v1/kado/status", get(kado_status))
        .route("/v1/kado/chat", post(kado_chat))
        .route("/v1/freepi/status", get(freepi_status))
        .route("/v1/freepi/chat", post(freepi_chat))
        .route("/v1/venice-guest/status", get(venice_status))
        .route("/v1/puter/status", get(puter_status))
        .route("/v1/puter/chat", post(puter_chat_endpoint))
        .route("/v1/selftest", get(selftest_endpoint))
        .route("/v1/work", get(work_list_or_create).post(work_list_or_create))
        .route("/v1/work/{id}", get(work_item_handler).post(work_item_handler).delete(work_item_handler))
        .route("/v1/work/{id}/archive", get(work_archive_handler))
        .route("/v1/work/{id}/file", get(work_file_handler));

    for route in state.assets.keys() {
        legacy = legacy.route(route, get(static_asset).head(static_asset));
    }
        legacy
    };

    let app = app
        .layer(DefaultBodyLimit::max(MAX_REQUEST_BYTES + 1024))
        .layer(cors)
        .with_state(state);

    let listener = tokio::net::TcpListener::bind(&addr)
        .await
        .expect("No se pudo abrir el puerto");
    println!("Vértice API (Rust/Axum) · http://{addr}");
    axum::serve(listener, app.into_make_service_with_connect_info::<SocketAddr>())
        .with_graceful_shutdown(async {
            let ctrl_c = async {
                let _ = tokio::signal::ctrl_c().await;
            };
            #[cfg(unix)]
            let terminate = async {
                if let Ok(mut sig) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
                    sig.recv().await;
                }
            };
            #[cfg(not(unix))]
            let terminate = std::future::pending::<()>();
            tokio::select! {
                _ = ctrl_c => {},
                _ = terminate => {},
            }
        })
        .await
        .expect("Error en servidor Axum");
}

#[cfg(test)]
mod unified_model_tests {
    use super::canonical_model;
    #[test]
    fn merges_routes_and_keeps_variants() {
        assert_eq!(canonical_model("inferaft/deepseek-v4.1-flash"), "deepseek-v4.1-flash");
        assert_eq!(canonical_model("deepseek/deepseek-v4.1-flash-1017:free"), "deepseek-v4.1-flash");
        assert_eq!(canonical_model("ryna/deepseek-v4.1-flash-1214-uncensored"), "deepseek-v4.1-flash-uncensored");
        assert_eq!(canonical_model("officina-deepseek-v4-1-flash-1214-uncensored"), "deepseek-v4.1-flash-uncensored");
        assert_eq!(canonical_model("deepseek-v4.1-flash-latest"), "deepseek-v4.1-flash");
        assert_eq!(canonical_model("gpt-4o-mini-2024-07-18"), "gpt-4o-mini");
        assert_ne!(canonical_model("deepseek-v4.1-pro"), canonical_model("deepseek-v4.1-flash"));
        assert_ne!(canonical_model("deepseek-v4.1-flash"), canonical_model("deepseek-v4.1-flash-uncensored"));
        assert_eq!(canonical_model("ryna/deepseek-v4-1-flash"), "deepseek-v4.1-flash");
    }

    // Hides upstream names in every event, however the bytes are split and even without a final newline.
    #[tokio::test]
    async fn sse_never_leaks_the_upstream_model() {
        use futures_util::StreamExt;
        let raw = "data: {\"model\":\"secret/up\",\"provider\":\"p\",\"choices\":[{\"delta\":{\"content\":\"ñ\"}}]}\n\ndata: [DONE]\n\ndata: {\"model\":\"secret/up\"}";
        for size in [1, 7, 4096] {
            let chunks: Vec<_> = raw.as_bytes().chunks(size).map(|c| Ok(bytes::Bytes::copy_from_slice(c))).collect();
            let out: Vec<_> = super::public_sse(Box::pin(futures_util::stream::iter(chunks)), "public".into()).collect().await;
            let text = String::from_utf8(out.into_iter().flat_map(|c| c.unwrap().to_vec()).collect()).unwrap();
            assert!(!text.contains("secret") && !text.contains("provider"), "{text}");
            assert_eq!(text.matches("\"public\"").count(), 2);
            assert!(text.contains("ñ") && text.contains("\n\ndata: [DONE]\n\n"));
        }
    }

    // Clients rely on JSON Schema property order for structured outputs.
    #[test]
    fn json_key_order_is_preserved() {
        let raw = r#"{"zeta":1,"alpha":2}"#;
        assert_eq!(serde_json::from_str::<serde_json::Value>(raw).unwrap().to_string(), raw);
    }
}
