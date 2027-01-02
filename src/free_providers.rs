use crate::dashboard::{now_ms, ModelMeta};
use futures_util::StreamExt;
use reqwest::Client;
use serde::Serialize;
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;
use url::Url;

const CATALOG_TTL_MS: u64 = 60_000;

const FREE_MODEL_PLAN: &[&str] = &[
    "claude-haiku-5.5",
    "gpt-6.2-astra",
    "gpt-6-luna",
    "grok-4.7",
    "glm-5.3-flash",
    "deepseek-v4.1-flash-1017",
];

const FINAL_FREE_PLAN: &[&str] = &["openai/gpt-6-luna", "deepseek/deepseek-v4-flash"];

const NEW_SOURCES: &[&str] = &[
    "meganova",
    "beizhi",
    "origincoder",
    "freemodel",
    "finalrouter",
    "unorouter",
    "literouter",
    "groq",
    "sambanova",
    "requesty",
    "openrouter",
    "silvrai",
];

const DAHL_MODELS: &[&str] = &[
    "MiniMaxAI/MiniMax-M2.7",
    "deepseek-ai/DeepSeek-V4-Flash-0731",
    "zai-org/GLM-5.3-Flash",
];

const RYNA_MODELS: &[&str] = &[
    "ryna/deepseek-v4.1-flash-1017",
    "ryna/deepseek-v4.1-flash-1017-uncensored",
    "ryna/deepseek-v4.1-flash-1214",
    "ryna/deepseek-v4.1-flash-1214-uncensored",
    "ryna/glm-5.3-flash",
    "ryna/glm-5.3-flash-uncensored",
    "ryna/gpt-6-luna",
    "ryna/mistral-5-flash",
    "ryna/mistral-5-nano",
    "ryna/mistral-large-4",
    "ryna/muse-ember-1.1",
    "ryna/muse-spark-open",
    "ryna/particle-1",
    "ryna/subq-savant-1.4",
    "ryna/subq-savant-1.4-uncensored",
    "ryna/subq-savant-1.5",
];

const SOURCES: &[(&str, &str, &str)] = &[
    ("fastrouter", "https://api.fastrouter.ai/api/v1/", "FASTROUTER_API_KEY"),
    ("zen", "https://opencode.ai/inference/openai/v1/", "ZEN_API_KEY"),
    ("meganova", "https://api.meganova.ai/v1/", "MEGANOVA_API_KEY"),
    ("beizhi", "https://beizhi.dedyn.io/v1/", "BEIZHI_API_KEY"),
    ("origincoder", "https://origincoder.com/v1/", "ORIGINCODER_API_KEY"),
    ("inferaft", "https://inferaft.com/v1/", "INFERAFT_API_KEY"),
    ("apinex", "https://api.apinex.bond/v1/", "APINEX_API_KEY"),
    ("ryna", "https://router.rynaqrtz.my.id/v1/", "RYNA_API_KEY"),
    ("openrouter", "https://openrouter.ai/api/v1/", "OPENROUTER_API_KEY"),
    ("requesty", "https://router.requesty.ai/v1/", "REQUESTY_API_KEY"),
    ("groq", "https://api.groq.com/openai/v1/", "GROQ_API_KEY"),
    ("xkiro", "https://api.xkiro.com/v1/", "XKIRO_API_KEY"),
    ("tokenharbor", "https://tokenharbor.ai/v1/", "TOKENHARBOR_API_KEY"),
    ("freeai", "https://api.free.ai/v1/", "FREE_AI_API_KEY"),
    ("pirouter", "https://api.pirouter.ai/v1/", "PIROUTER_API_KEY"),
    ("rerouter", "https://api.rerouter.dev/v1/", "REROUTER_API_KEY"),
    ("experiential", "https://api.experientiallabs.ai/v1/", "EXPLABS_API_KEY"),
    ("literouter", "https://api.literouter.com/v1/", "LITEROUTER_API_KEY"),
    ("unorouter", "https://api.unorouter.com/v1/", "UNOROUTER_API_KEY"),
    ("uncensoredlabs", "https://uncensoredlabs.dev/v1/", "UNCENSOREDLABS_API_KEY"),
    ("silvrai", "https://api.silvrai.net/v1/", "SILVRAI_API_KEY"),
];

pub fn is_qwen_model(id: &str) -> bool {
    let bytes = id.as_bytes();
    for i in 0..bytes.len() {
        let boundary = i == 0 || matches!(bytes[i - 1], b'/' | b'_' | b'.' | b':' | b'-');
        if boundary && bytes[i..].len() >= 4 && bytes[i..i + 4].eq_ignore_ascii_case(b"qwen") {
            return true;
        }
    }
    false
}

fn valid_model_id(id: &str, max_len: usize) -> bool {
    !id.is_empty()
        && id.len() <= max_len
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'/' | b':' | b'-'))
}

fn contains_ci_any(haystack: &str, needles: &[&str]) -> bool {
    let lower = haystack.to_ascii_lowercase();
    needles.iter().any(|n| lower.contains(n))
}

fn is_zero_val(v: Option<&Value>) -> bool {
    match v {
        Some(Value::Number(n)) => n.as_f64() == Some(0.0),
        Some(Value::String(s)) => s.trim().parse::<f64>().ok() == Some(0.0),
        _ => false,
    }
}

fn is_null_or_zero(v: &Value) -> bool {
    v.is_null() || v.as_f64() == Some(0.0)
}

fn is_free(source: &str, entry: &Value) -> bool {
    let Some(id) = entry.get("id").and_then(|v| v.as_str()) else {
        return false;
    };
    if source == "zen" {
        let zero = |path: &str| entry.pointer(path).and_then(Value::as_f64) == Some(0.0);
        let optional_zero = |path: &str| entry.pointer(path).is_none_or(|v| v.as_f64() == Some(0.0));
        return valid_model_id(id, 180)
            && entry.get("type").and_then(Value::as_str) == Some("chat")
            && zero("/cost/text/input/price")
            && zero("/cost/text/output/price")
            && optional_zero("/cost/text/input/cache/read")
            && optional_zero("/cost/text/input/cache/write")
            && entry.pointer("/modalities/output").and_then(Value::as_array)
                .is_some_and(|a| a.iter().any(|v| v.as_str() == Some("text")));
    }
    if source == "inferaft" {
        return id == "deepseek-v4.1-flash";
    }
    if source == "apinex" {
        return id.starts_with("free/")
            && valid_model_id(&id[5..], 150)
            && !contains_ci_any(id, &["embed", "rerank", "audio", "image", "speech", "decision", "jev"]);
    }
    if !valid_model_id(id, 180) || is_qwen_model(id) {
        return false;
    }
    if source == "meganova" {
        let chat = entry.pointer("/capabilities/chat_completions").and_then(Value::as_bool) == Some(true);
        let text = entry.pointer("/architecture/output_modalities").and_then(Value::as_array)
            .is_some_and(|a| a.iter().any(|v| v.as_str() == Some("text")));
        let free_tag = entry.get("tags").and_then(Value::as_array)
            .is_some_and(|a| a.iter().any(|v| v.as_str() == Some("free")));
        let rates = entry.get("pricing").and_then(Value::as_object);
        return chat && text && free_tag && !is_qwen_model(id)
            && rates.is_some_and(|r| is_zero_val(r.get("prompt"))
                && is_zero_val(r.get("completion"))
                && r.values().all(|v| v.is_null() || is_zero_val(Some(v))))
            && !contains_ci_any(id, &["embed", "rerank", "web-search", "audio", "speech", "image"]);
    }
    if matches!(source, "beizhi" | "origincoder") {
        // Do not assume that signup credits or a zero model_price mean free inference.
        // Only accept an explicitly free endpoint with zero published token rates.
        return id.ends_with(":free")
            && is_zero_val(entry.pointer("/pricing/prompt"))
            && is_zero_val(entry.pointer("/pricing/completion"))
            && entry.get("pricing").and_then(Value::as_object)
                .is_some_and(|r| r.values().all(|v| v.is_null() || is_zero_val(Some(v))))
            && !contains_ci_any(id, &["embed", "rerank", "audio", "speech", "image"]);
    }
    if source == "pollinations" {
        return !contains_ci_any(id, &["embed", "rerank", "audio", "image", "speech", "video"]);
    }
    if source == "uncensoredlabs" {
        let avail = entry.get("status").and_then(|v| v.as_str()) == Some("available");
        let free_tier = entry.get("free_tier").is_some_and(|v| !v.is_null());
        let zero_price = is_zero_val(entry.pointer("/pricing/input_nano_per_million"))
            && is_zero_val(entry.pointer("/pricing/output_nano_per_million"));
        return avail && (free_tier || zero_price);
    }
    if source == "requesty" {
        return is_zero_val(entry.get("input_price"))
            && is_zero_val(entry.get("output_price"))
            && !contains_ci_any(id, &["embed", "rerank", "audio", "image", "speech"]);
    }
    if source == "fastrouter" {
        let out_text = entry.pointer("/architecture/output_modalities")
            .and_then(Value::as_array)
            .is_some_and(|a| a.iter().any(|v| v.as_str() == Some("text")));
        let no_extra_charge = entry.get("pricing").and_then(Value::as_object).is_some_and(|p| {
            p.iter().filter(|(k, _)| k.as_str() != "priceToShow").all(|(_, v)| {
                v.is_null() || v.as_str() == Some("") || is_zero_val(Some(v))
                    || v.as_object().is_some_and(|o| o.is_empty())
            })
        });
        return id.ends_with(":free") && out_text
            && is_zero_val(entry.pointer("/pricing/prompt"))
            && is_zero_val(entry.pointer("/pricing/completion"))
            && no_extra_charge;
    }
    if source == "openrouter" {
        let out_text = entry
            .pointer("/architecture/output_modalities")
            .and_then(|v| v.as_array())
            .is_some_and(|arr| arr.iter().any(|x| x.as_str() == Some("text")));
        return id.ends_with(":free")
            && is_zero_val(entry.pointer("/pricing/prompt"))
            && is_zero_val(entry.pointer("/pricing/completion"))
            && out_text;
    }
    if source == "dahl" {
        return DAHL_MODELS.contains(&id);
    }
    if source == "groq" {
        return matches!(id, "openai/gpt-oss-120b" | "openai/gpt-oss-20b");
    }
    if source == "sambanova" {
        return matches!(id, "gpt-oss-120b" | "gemma-4-31B-it");
    }
    if source == "literouter" {
        return id.ends_with(":free")
            && entry.get("free").and_then(|v| v.as_bool()) == Some(true)
            && entry.get("type").and_then(|v| v.as_str()) == Some("chat");
    }
    if source == "silvrai" {
        // Chat models only, and every published rate must be zero.
        return entry.get("kind").and_then(|v| v.as_str()) == Some("chat")
            && entry.get("pricing").and_then(|v| v.as_object()).is_some_and(|rates| {
                rates.contains_key("input_per_million_usd")
                    && rates.contains_key("output_per_million_usd")
                    && rates.values().all(|v| v.as_f64() == Some(0.0))
            });
    }
    if source == "tokenharbor" {
        return id.ends_with(":free");
    }
    if source == "freemodel" {
        return entry.get("type").and_then(|v| v.as_str()) == Some("chat")
            && FREE_MODEL_PLAN.contains(&id);
    }
    if source == "finalrouter" {
        return FINAL_FREE_PLAN.contains(&id);
    }
    if source == "unorouter" {
        let types = entry.get("supported_endpoint_types").and_then(|v| v.as_array());
        let has_openai = types.is_some_and(|a| a.iter().any(|x| x.as_str() == Some("openai")));
        let has_embed = types.is_some_and(|a| a.iter().any(|x| x.as_str() == Some("embedding")));
        return id.ends_with(":free") && has_openai && !has_embed;
    }
    let price = entry.get("pricing");
    if source == "pirouter" {
        let out_text = entry
            .pointer("/architecture/output_modalities")
            .and_then(|v| v.as_array())
            .is_some_and(|arr| arr.iter().any(|x| x.as_str() == Some("text")));
        let lower = id.to_ascii_lowercase();
        let valid_pi = lower.starts_with("openai/gpt-")
            && lower.ends_with("-free")
            && lower.len() > "openai/gpt--free".len();
        let not_expired = entry
            .get("expiration_date")
            .and_then(|v| v.as_str())
            .is_some_and(|s| !s.is_empty());
        return valid_pi && not_expired && out_text;
    }
    if source == "rerouter" {
        return id.ends_with(":free") && entry.get("image_params").is_none_or(|v| v.is_null() || v.as_bool() == Some(false));
    }
    if source == "experiential" {
        if entry.get("supports_completions").and_then(|v| v.as_bool()) != Some(true)
            || entry.get("emits_images").and_then(|v| v.as_bool()) == Some(true)
        {
            return false;
        }
        if id.ends_with(":free") {
            return true;
        }
        let in_zero = entry.get("input_cost_per_million_tokens_usd").and_then(|v| v.as_f64()) == Some(0.0);
        let out_zero = entry.get("output_cost_per_million_tokens_usd").and_then(|v| v.as_f64()) == Some(0.0);
        let nano_in = price.and_then(|p| p.get("input_nano_usd_per_million_tokens")).and_then(|v| v.as_f64()) == Some(0.0);
        let nano_out = price.and_then(|p| p.get("output_nano_usd_per_million_tokens")).and_then(|v| v.as_f64()) == Some(0.0);
        let all_zero = price.and_then(|p| p.as_object()).is_some_and(|obj| {
            obj.iter().all(|(field, rate)| {
                if field == "long_context" && rate.get("input_threshold_tokens").is_some_and(|v| !v.is_null() && v.as_f64() != Some(0.0)) {
                    rate.as_object().is_some_and(|r| {
                        r.iter().all(|(k, v)| k == "input_threshold_tokens" || is_null_or_zero(v))
                    })
                } else {
                    is_null_or_zero(rate)
                }
            })
        });
        return in_zero && out_zero && nano_in && nano_out && all_zero;
    }
    if source == "freeai" {
        return entry.get("owned_by").and_then(|v| v.as_str()) == Some("free.ai")
            && is_zero_val(price.and_then(|p| p.get("prompt")))
            && is_zero_val(price.and_then(|p| p.get("completion")));
    }
    entry.get("modality").and_then(|v| v.as_str()) == Some("chat")
        && entry.get("access_tier").and_then(|v| v.as_str()) == Some("free")
        && entry.get("long_context_threshold_tokens").is_none_or(|v| v.is_null() || v.as_f64() == Some(0.0))
        && price.and_then(|p| p.get("input")).and_then(|v| v.as_f64()) == Some(0.0)
        && price.and_then(|p| p.get("output")).and_then(|v| v.as_f64()) == Some(0.0)
        && price.and_then(|p| p.get("cache_read")).map(is_null_or_zero).unwrap_or(true)
        && price.and_then(|p| p.get("cache_write")).map(is_null_or_zero).unwrap_or(true)
}

#[derive(Clone, Debug, Serialize)]
pub struct ProbeResult {
    pub plain: String,
    pub stream: String,
    #[serde(rename = "checkedAt")]
    pub checked_at: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub served_model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub runtime_error: Option<String>,
    #[serde(rename = "retryAt", skip_serializing_if = "Option::is_none")]
    pub retry_at: Option<u64>,
}

#[derive(Clone, Debug, Serialize)]
pub struct CatalogInfo {
    pub total: usize,
    pub eligible: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

pub struct FreeProviderState {
    pub testing: bool,
    pub error: Option<String>,
    pub catalog_models: HashSet<String>,
    pub catalog_expires_at: u64,
    pub catalog_info: Option<CatalogInfo>,
    pub results: HashMap<String, ProbeResult>,
}

pub struct FreeProvider {
    pub id: String,
    pub url: Url,
    pub key: String,
    pub slot: String,
    pub state: Mutex<FreeProviderState>,
    pub catalog_lock: Mutex<()>,
}

pub fn create_free_providers() -> Vec<Arc<FreeProvider>> {
    let mut list = Vec::new();
    for &(id, base, variable) in SOURCES {
        let keys: Vec<Option<String>> = [
            std::env::var(variable).ok(),
            std::env::var(format!("{variable}_BACKUP")).ok(),
            std::env::var(format!("{variable}_BACKUP_2")).ok(),
        ]
        .into_iter()
        .map(|opt| opt.map(|s| s.trim().to_string()).filter(|s| !s.is_empty()))
        .collect();

        for (index, key_opt) in keys.iter().enumerate() {
            let Some(key) = key_opt else { continue };
            if keys[..index].iter().any(|prev| prev.as_ref() == Some(key)) {
                continue;
            }
            let slot = match index {
                0 => "primary",
                1 => "backup",
                _ => "backup_2",
            };
            if let Ok(url) = Url::parse(base) {
                list.push(Arc::new(FreeProvider {
                    id: id.to_string(),
                    url,
                    key: key.clone(),
                    slot: slot.to_string(),
                    state: Mutex::new(FreeProviderState {
                        testing: true,
                        error: None,
                        catalog_models: HashSet::new(),
                        catalog_expires_at: 0,
                        catalog_info: None,
                        results: HashMap::new(),
                    }),
                    catalog_lock: Mutex::new(()),
                }));
            }
        }
    }

    let enabled = std::env::var("POLLINATIONS_ENABLED").ok().as_deref() != Some("false");
    let pol_url = match std::env::var("POLLINATIONS_BASE_URL") {
        Ok(val) => val.trim().to_string(),
        Err(_) => "https://text.pollinations.ai/openai/".to_string(),
    };
    if enabled && !pol_url.is_empty() {
        let normalized = if pol_url.ends_with('/') { pol_url } else { format!("{pol_url}/") };
        if let Ok(url) = Url::parse(&normalized) {
            list.push(Arc::new(FreeProvider {
                id: "pollinations".to_string(),
                url,
                key: std::env::var("POLLINATIONS_API_KEY").unwrap_or_default().trim().to_string(),
                slot: "primary".to_string(),
                state: Mutex::new(FreeProviderState {
                    testing: true,
                    error: None,
                    catalog_models: HashSet::new(),
                    catalog_expires_at: 0,
                    catalog_info: None,
                    results: HashMap::new(),
                }),
                catalog_lock: Mutex::new(()),
            }));
        }
    }

    list
}

fn clean_id(id: &str) -> String {
    let mut s = id;
    if let Some(rest) = s.strip_prefix("freeai/").or_else(|| s.strip_prefix("FREEAI/")) {
        s = rest;
    } else if let Some(rest) = s.strip_prefix("free/").or_else(|| s.strip_prefix("FREE/")) {
        s = rest;
    }
    let lower = s.to_ascii_lowercase();
    if lower.ends_with(":free") {
        s = &s[..s.len() - 5];
    } else if lower.ends_with("-free") {
        s = &s[..s.len() - 5];
    }
    s.to_string()
}

pub fn upstream_id(provider_id: &str, model: &str) -> String {
    if provider_id == "pirouter" {
        let cleaned = clean_id(model);
        let rest = cleaned.strip_prefix("openai/").unwrap_or(&cleaned);
        format!("{rest}:free")
    } else {
        model.to_string()
    }
}

fn model_identity(provider_id: &str, model: &str) -> String {
    let id = clean_id(model).to_ascii_lowercase();
    if matches!(provider_id, "rerouter" | "experiential") || NEW_SOURCES.contains(&provider_id) {
        if id == "claude-haiku-5-5" || id == "claude-haiku-5.5" {
            return "anthropic/claude-haiku-5.5".to_string();
        }
        if id.starts_with("gpt-6") && (id.ends_with("-luna") || id.ends_with("-sol") || id.ends_with("-astra") || id.ends_with("-terra")) {
            return format!("openai/{id}");
        }
        if id == "gpt-oss-120b" {
            return "openai/gpt-oss-120b".to_string();
        }
        if id == "gemma-4-31b-it" {
            return format!("google/{id}");
        }
        if id == "grok-4.7" {
            return format!("xai/{id}");
        }
        if id == "glm-5.3-flash" {
            return format!("z-ai/{id}");
        }
        if id == "deepseek-v4.1-flash-1017" || id == "deepseek-v4.1-flash-latest" {
            return format!("deepseek/{id}");
        }
        if !id.contains('/') {
            return format!("{provider_id}/{id}");
        }
    }
    id
}

fn same_model(provider_id: &str, id: &str, value: &str) -> bool {
    if provider_id == "fastrouter" {
        let requested = clean_id(id);
        let served = clean_id(value);
        if requested.rsplit('/').next() == Some(served.as_str())
            || matches!((requested.as_str(), served.as_str()),
                ("openai/gpt-oss-120b", "gpt-oss:120b") |
                ("openai/gpt-oss-20b", "gpt-oss:20b")) {
            return true;
        }
    }
    if provider_id == "ryna" {
        let lhs = value.replace('.', "-");
        let rhs = id.strip_prefix("ryna/").unwrap_or(id).replace('.', "-");
        if lhs == rhs {
            return true;
        }
    }
    if value == id || value == upstream_id(provider_id, id) || clean_id(value) == clean_id(id) {
        return true;
    }
    if matches!(provider_id, "pirouter" | "rerouter" | "experiential") || NEW_SOURCES.contains(&provider_id) {
        if model_identity(provider_id, value) == model_identity(provider_id, id) {
            return true;
        }
        if provider_id == "pirouter" {
            let c = clean_id(id);
            if clean_id(value) == c.strip_prefix("openai/").unwrap_or(&c) {
                return true;
            }
        }
    }
    false
}

fn reply_is_valid(reply: &str) -> bool {
    reply
        .split(|c: char| !c.is_alphanumeric())
        .any(|word| word.eq_ignore_ascii_case("PONG"))
}

pub fn public_id(provider_id: &str, model: &str) -> String {
    if provider_id == "zen" {
        model.to_string()
    } else if matches!(provider_id, "inferaft" | "apinex" | "uncensoredlabs" | "pollinations") {
        format!("{provider_id}/{}", clean_id(model))
    } else if provider_id == "dahl" || provider_id == "freeai" {
        format!("{provider_id}/{model}")
    } else if matches!(provider_id, "pirouter" | "rerouter" | "experiential") || NEW_SOURCES.contains(&provider_id) {
        model_identity(provider_id, model)
    } else {
        model.to_string()
    }
}

fn is_verified_inner(state: &FreeProviderState, model: &str) -> bool {
    if state.error.is_some() || !state.catalog_models.contains(model) {
        return false;
    }
    state
        .results
        .get(model)
        .is_some_and(|r| r.plain == "ok" && r.stream == "ok")
}

pub async fn free_catalog(client: &Client, provider: &FreeProvider) -> Result<HashSet<String>, String> {
    {
        let state = provider.state.lock().await;
        if state.catalog_expires_at > now_ms() {
            return Ok(state.catalog_models.clone());
        }
    }
    let _guard = provider.catalog_lock.lock().await;
    {
        let state = provider.state.lock().await;
        if state.catalog_expires_at > now_ms() {
            return Ok(state.catalog_models.clone());
        }
    }

    let res: Result<HashSet<String>, String> = async {
        if provider.id == "ryna" {
            let models: HashSet<String> = RYNA_MODELS.iter().map(|s| s.to_string()).collect();
            let total = models.len();
            let mut state = provider.state.lock().await;
            state.catalog_info = Some(CatalogInfo {
                total,
                eligible: total,
                reason: None,
            });
            state.catalog_models = models.clone();
            state.catalog_expires_at = now_ms() + CATALOG_TTL_MS;
            state.error = None;
            return Ok(models);
        }

        let models_url = if provider.id == "zen" {
            Url::parse("https://opencode.ai/inference/v1/models")
        } else {
            provider.url.join("models")
        }.map_err(|_| "catalog_unavailable".to_string())?;
        let mut req = client.get(models_url).timeout(Duration::from_secs(15));
        if !provider.key.is_empty() && provider.id != "zen" {
            req = req.bearer_auth(&provider.key);
        }
        let resp = req.send().await.map_err(|_| "catalog_unavailable".to_string())?;
        if !resp.status().is_success() {
            return Err(format!("http_{}", resp.status().as_u16()));
        }
        let value: Value = resp.json().await.map_err(|_| "invalid_catalog".to_string())?;
        let Some(data) = value.get("data").and_then(|d| d.as_array()) else {
            return Err("invalid_catalog".to_string());
        };
        let total = data.len();
        let restricted: Option<&[&str]> = match provider.id.as_str() {
            "freemodel" => Some(FREE_MODEL_PLAN),
            "finalrouter" => Some(FINAL_FREE_PLAN),
            _ => None,
        };
        let restricted_plan = restricted.is_some_and(|plan| {
            data.iter()
                .any(|entry| entry.get("id").and_then(|v| v.as_str()).is_some_and(|id| !plan.contains(&id)))
        });

        let mut models = HashSet::new();
        if !restricted_plan {
            for entry in data {
                let avail = entry.pointer("/access/available").and_then(|v| v.as_bool()) != Some(false);
                let maint = entry.get("maintenance_until").is_some_and(|v| !v.is_null());
                if avail && !maint && is_free(&provider.id, entry) {
                    if let Some(id) = entry.get("id").and_then(|v| v.as_str()) {
                        models.insert(id.to_string());
                    }
                }
            }
        }

        let mut state = provider.state.lock().await;
        state.results.retain(|k, _| models.contains(k));
        let eligible = models.len();
        state.catalog_info = Some(CatalogInfo {
            total,
            eligible,
            reason: if restricted_plan {
                Some("free_plan_not_confirmed".to_string())
            } else if eligible == 0 {
                Some("no_eligible_free_models".to_string())
            } else {
                None
            },
        });
        state.error = None;
        state.catalog_models = models.clone();
        state.catalog_expires_at = now_ms() + CATALOG_TTL_MS;
        Ok(models)
    }
    .await;

    if let Err(ref err) = res {
        let mut state = provider.state.lock().await;
        state.error = Some(err.clone());
        state.catalog_models.clear();
        state.catalog_expires_at = 0;
    }
    res
}

pub async fn still_free(client: &Client, provider: &FreeProvider, model: &str) -> bool {
    free_catalog(client, provider)
        .await
        .map(|m| m.contains(model))
        .unwrap_or(false)
}

async fn probe(
    client: &Client,
    provider: &FreeProvider,
    upstream_model: &str,
    stream: bool,
    matches_model: &mut (dyn FnMut(&str) -> bool + Send),
) -> String {
    let Ok(chat_url) = provider.url.join("chat/completions") else {
        return "provider_error".to_string();
    };
    let mut body = serde_json::json!({
        "model": upstream_model,
        "stream": stream,
        "messages": [{ "role": "user", "content": "Reply with only the word PONG." }],
    });
    if matches!(provider.id.as_str(), "freemodel" | "unorouter") {
        body["max_completion_tokens"] = Value::from(1024);
    } else {
        body["max_tokens"] = Value::from(1024);
    }

    let mut req = client
        .post(chat_url)
        .timeout(Duration::from_secs(35))
        .header("content-type", "application/json")
        .header("accept", if stream { "text/event-stream" } else { "application/json" })
        .json(&body);

    if !provider.key.is_empty() {
        req = req.bearer_auth(&provider.key);
    }
    if provider.id == "ryna" && !provider.key.is_empty() {
        req = req.header("x-bf-vk", &provider.key);
    }

    let resp = match req.send().await {
        Ok(r) => r,
        Err(e) => {
            return if e.is_timeout() { "timeout" } else { "provider_error" }.to_string();
        }
    };

    if !resp.status().is_success() {
        let code = resp.status().as_u16();
        if provider.id == "unorouter" && code == 403 {
            if let Ok(details) = resp.json::<Value>().await {
                if details.pointer("/error/code").and_then(|v| v.as_str()) == Some("consent_required") {
                    return "consent_required".to_string();
                }
            }
        }
        return format!("http_{code}");
    }

    if !stream {
        let Ok(data) = resp.json::<Value>().await else {
            return "invalid_response".to_string();
        };
        if data.get("error").is_some_and(|v| !v.is_null()) {
            return "provider_response_error".to_string();
        }
        let Some(model_str) = data.get("model").and_then(|v| v.as_str()) else {
            return "unexpected_model".to_string();
        };
        if !matches_model(model_str) {
            return "unexpected_model".to_string();
        }
        let choice = data.pointer("/choices/0");
        let content = choice
            .and_then(|c| c.pointer("/message/content"))
            .and_then(|v| v.as_str())
            .unwrap_or("");
        if choice.and_then(|c| c.get("finish_reason")).and_then(|v| v.as_str()) == Some("length")
            && !reply_is_valid(content)
        {
            return "output_limit".to_string();
        }
        return if reply_is_valid(content) { "ok" } else { "invalid_response" }.to_string();
    }

    let is_sse = resp
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|ct| ct.starts_with("text/event-stream"));
    if !is_sse {
        return "invalid_stream".to_string();
    }

    let mut reply = String::new();
    let mut pending = String::new();
    let mut identified = false;
    let mut finished = false;
    let mut stream_body = resp.bytes_stream();

    while let Some(chunk_res) = stream_body.next().await {
        let Ok(chunk) = chunk_res else {
            return "invalid_stream".to_string();
        };
        pending.push_str(&String::from_utf8_lossy(&chunk));
        if pending.len() > 256_000 || reply.len() > 16_000 {
            return "invalid_stream".to_string();
        }
        let mut lines: Vec<&str> = pending.split('\n').collect();
        let tail = lines.pop().unwrap_or("").to_string();
        for line in lines {
            let Some(rest) = line.strip_prefix("data:") else {
                continue;
            };
            let payload = rest.trim();
            if payload == "[DONE]" {
                finished = true;
                break;
            }
            let Ok(event) = serde_json::from_str::<Value>(payload) else {
                return "invalid_stream".to_string();
            };
            if event.get("error").is_some_and(|v| !v.is_null()) {
                return "invalid_stream".to_string();
            }
            if let Some(m) = event.get("model").and_then(|v| v.as_str()) {
                if !matches_model(m) {
                    return "invalid_stream".to_string();
                }
                identified = true;
            }
            if let Some(choice) = event.pointer("/choices/0") {
                if let Some(delta) = choice.pointer("/delta/content").and_then(|v| v.as_str()) {
                    reply.push_str(delta);
                }
                if choice.get("finish_reason").and_then(|v| v.as_str()) == Some("stop") {
                    finished = true;
                }
            }
        }
        pending = tail;
        if finished {
            break;
        }
    }

    if identified && finished && reply_is_valid(&reply) {
        "ok".to_string()
    } else {
        "invalid_stream".to_string()
    }
}

pub async fn verify_free_provider(client: &Client, provider: Arc<FreeProvider>) {
    {
        let mut state = provider.state.lock().await;
        state.error = None;
        state.testing = true;
    }

    let catalog_res = free_catalog(client, &provider).await;
    let Ok(catalog) = catalog_res else {
        let mut state = provider.state.lock().await;
        state.testing = false;
        return;
    };

    let mut models: Vec<String> = {
        let state = provider.state.lock().await;
        let now = now_ms();
        catalog
            .iter()
            .filter(|model| {
                let Some(result) = state.results.get(*model) else {
                    return true;
                };
                if result.runtime_error.is_some() {
                    return result.retry_at.unwrap_or(0) <= now;
                }
                if is_verified_inner(&state, model) {
                    return false;
                }
                let permanent = ["http_401", "http_402", "http_403", "consent_required"];
                if (provider.id == "zen" && (result.plain == "http_429" || result.stream == "http_429"))
                    || permanent.contains(&result.plain.as_str()) || permanent.contains(&result.stream.as_str()) {
                    return now.saturating_sub(result.checked_at) >= 60 * 60_000;
                }
                true
            })
            .cloned()
            .collect()
    };

    if provider.id == "unorouter" {
        let priority = ["claude-haiku-5-5:free", "gpt-6-luna:free"];
        models.sort_by_key(|m| if priority.contains(&m.as_str()) { 0 } else { 1 });
    }

    let concurrency = if matches!(
        provider.id.as_str(),
        "apinex" | "rerouter" | "literouter" | "openrouter" | "pollinations"
    ) {
        1
    } else {
        2
    }
    .min(models.len());

    let idx = Arc::new(Mutex::new(0_usize));
    let mut handles = Vec::new();
    for _ in 0..concurrency {
        let client = client.clone();
        let provider = Arc::clone(&provider);
        let models = models.clone();
        let idx = Arc::clone(&idx);
        handles.push(tokio::spawn(async move {
            loop {
                let model = {
                    let mut guard = idx.lock().await;
                    if *guard >= models.len() {
                        break;
                    }
                    let m = models[*guard].clone();
                    *guard += 1;
                    m
                };

                let served_model = Arc::new(std::sync::Mutex::new(None::<String>));
                let served_cb = Arc::clone(&served_model);
                let provider_id = provider.id.clone();
                let model_clone = model.clone();
                let mut matches_model = |value: &str| -> bool {
                    if provider_id != "apinex" && is_qwen_model(value) {
                        return false;
                    }
                    if provider_id == "rerouter" && model_clone == "rerouter-auto:free" {
                        return valid_model_id(value, 180);
                    }
                    if provider_id != "freeai" && provider_id != "pollinations" {
                        return same_model(&provider_id, &model_clone, value);
                    }
                    if !valid_model_id(value, 180) {
                        return false;
                    }
                    let mut guard = served_cb.lock().unwrap_or_else(|e| e.into_inner());
                    if guard.is_none() {
                        *guard = Some(value.to_string());
                    }
                    guard.as_deref() == Some(value)
                };

                let upstream = upstream_id(&provider.id, &model);
                let cached_plain = {
                    let state = provider.state.lock().await;
                    state
                        .results
                        .get(&model)
                        .and_then(|r| if r.runtime_error.is_some() { None } else { Some(r.plain.clone()) })
                };

                let plain = if cached_plain.as_deref() == Some("ok") {
                    "ok".to_string()
                } else {
                    let p = probe(&client, &provider, &upstream, false, &mut matches_model).await;
                    let sm = served_model.lock().unwrap_or_else(|e| e.into_inner()).clone();
                    {
                        let mut state = provider.state.lock().await;
                        state.results.insert(
                            model.clone(),
                            ProbeResult {
                                plain: p.clone(),
                                stream: "not_tested".to_string(),
                                checked_at: now_ms(),
                                served_model: sm,
                                runtime_error: None,
                                retry_at: None,
                            },
                        );
                    }
                    if p == "ok" && matches!(provider.id.as_str(), "unorouter" | "literouter" | "pollinations") {
                        let wait_ms = match provider.id.as_str() {
                            "pollinations" => 6_000,
                            "literouter" => 8_000,
                            _ => 63_000,
                        };
                        tokio::time::sleep(Duration::from_millis(wait_ms)).await;
                    }
                    p
                };

                let stream = if plain == "ok" {
                    probe(&client, &provider, &upstream, true, &mut matches_model).await
                } else {
                    "not_tested".to_string()
                };

                let sm = served_model.lock().unwrap_or_else(|e| e.into_inner()).clone();
                {
                    let mut state = provider.state.lock().await;
                    state.results.insert(
                        model.clone(),
                        ProbeResult {
                            plain: plain.clone(),
                            stream: stream.clone(),
                            checked_at: now_ms(),
                            served_model: sm,
                            runtime_error: None,
                            retry_at: None,
                        },
                    );
                }

                println!("[free-model] {} {} {} {} {}", provider.id, provider.slot, model, plain, stream);
                if matches!(provider.id.as_str(), "literouter" | "apinex") {
                    tokio::time::sleep(Duration::from_millis(25_000)).await;
                }
            }
        }));
    }

    for h in handles {
        let _ = h.await;
    }

    let mut state = provider.state.lock().await;
    state.testing = false;
}

pub async fn record_route_outcome(
    provider: &FreeProvider,
    model: &str,
    error: Option<(u16, &str, Option<u64>)>,
) {
    let mut state = provider.state.lock().await;
    let Some(result) = state.results.get_mut(model) else {
        return;
    };
    let Some((status, code, retry_after_sec)) = error else {
        result.runtime_error = None;
        result.retry_at = None;
        return;
    };
    if matches!(status, 400 | 404 | 413 | 422) {
        return;
    }
    result.runtime_error = Some(if code.is_empty() { "provider_error" } else { code }.to_string());
    let wait_ms = retry_after_sec.unwrap_or(0).saturating_mul(1000).max(60_000);
    result.retry_at = Some(now_ms() + wait_ms);
}

#[derive(Clone)]
pub struct FreeCandidate {
    pub provider: Arc<FreeProvider>,
    pub model: String,
    pub catalog_model: String,
}

pub struct FreeRoute {
    pub primary: FreeCandidate,
    pub fallbacks: Vec<FreeCandidate>,
}

pub async fn free_model_route(providers: &[Arc<FreeProvider>], id: &str) -> Option<FreeRoute> {
    let mut routes: Vec<(FreeCandidate, u64)> = Vec::new();
    let mut known: Option<(String, String)> = None;
    let now = now_ms();

    for p in providers {
        let state = p.state.lock().await;
        for (model, res) in &state.results {
            if public_id(&p.id, model) == id && known.is_none() {
                known = Some((p.id.clone(), model.clone()));
            }
            if is_verified_inner(&state, model) {
                routes.push((
                    FreeCandidate {
                        provider: Arc::clone(p),
                        model: upstream_id(&p.id, model),
                        catalog_model: model.clone(),
                    },
                    res.retry_at.unwrap_or(0),
                ));
            }
        }
    }

    let direct_match = routes
        .iter()
        .find(|(c, _)| public_id(&c.provider.id, &c.catalog_model) == id)
        .map(|(c, _)| (c.provider.id.clone(), c.catalog_model.clone()));

    let (pref_provider_id, pref_catalog_model) = direct_match.or(known)?;
    let identity = model_identity(&pref_provider_id, &pref_catalog_model);

    let mut candidates: Vec<(FreeCandidate, bool, bool)> = routes
        .into_iter()
        .filter(|(c, _)| {
            let is_direct = public_id(&c.provider.id, &c.catalog_model) == id;
            let same_prov = c.provider.id == pref_provider_id && c.catalog_model == pref_catalog_model;
            let alias = c.provider.id != pref_provider_id
                && !matches!(c.provider.id.as_str(), "freeai" | "dahl")
                && !matches!(pref_provider_id.as_str(), "freeai" | "dahl")
                && model_identity(&c.provider.id, &c.catalog_model) == identity;
            same_prov || alias || is_direct
        })
        .map(|(c, retry_at)| {
            let cooling = retry_at > now;
            let is_pref = c.provider.id == pref_provider_id;
            (c, cooling, is_pref)
        })
        .collect();

    candidates.sort_by_key(|(_, cooling, is_pref)| (*cooling, !*is_pref));
    let mut iter = candidates.into_iter().map(|(c, _, _)| c);
    let primary = iter.next()?;
    Some(FreeRoute {
        primary,
        fallbacks: iter.collect(),
    })
}

pub async fn verified_free_models(provider: &FreeProvider) -> Vec<ModelMeta> {
    let state = provider.state.lock().await;
    state
        .results
        .keys()
        .filter(|m| is_verified_inner(&state, m))
        .map(|m| ModelMeta {
            id: public_id(&provider.id, m),
            object: "model",
            created: 0,
            owned_by: if provider.id == "zen" { "vertice".to_string() } else { provider.id.clone() },
        })
        .collect()
}

#[cfg(test)]
mod silvrai_tests {
    use super::is_free;
    use serde_json::json;
    #[test]
    fn meganova_requires_free_text_chat_and_zero_rates() {
        let model = json!({"id":"meganova-ai/manta-mini-1.0","tags":["free"],
            "capabilities":{"chat_completions":true},
            "architecture":{"output_modalities":["text"]},
            "pricing":{"prompt":"0.0000","completion":"0","request":"0.00"}});
        assert!(is_free("meganova", &model));
        let mut paid = model.clone();
        paid["pricing"]["request"] = json!("0.01");
        assert!(!is_free("meganova", &paid));
        let mut untagged = model.clone();
        untagged["tags"] = json!([]);
        assert!(!is_free("meganova", &untagged));
        assert!(!is_free("beizhi", &model));
        assert!(!is_free("origincoder", &model));
    }

    #[test]
    fn only_zero_priced_chat_models_are_free() {
        let zero = json!({"input_per_million_usd":0.0,"output_per_million_usd":0.0});
        assert!(is_free("silvrai", &json!({"id":"flint-latest","kind":"chat","pricing":zero})));
        assert!(!is_free("silvrai", &json!({"id":"flux","kind":"image","pricing":zero})));
        assert!(!is_free("silvrai", &json!({"id":"paid","kind":"chat","pricing":{"input_per_million_usd":0.1,"output_per_million_usd":0.0}})));
        assert!(!is_free("silvrai", &json!({"id":"live","kind":"chat","pricing":{"input_per_million_usd":0.0,"output_per_million_usd":0.0,"input_audio_per_million_usd":1.0}})));
        assert!(!is_free("silvrai", &json!({"id":"unpriced","kind":"chat"})));
    }
}

#[cfg(test)]
mod zen_tests {
    use super::{is_free, public_id};
    use serde_json::json;
    #[test]
    fn only_zero_cost_text_chat_is_eligible() {
        let mut m = json!({"id":"example-free","type":"chat","modalities":{"output":["text"]},
            "cost":{"text":{"input":{"price":0,"cache":{"read":0}},"output":{"price":0}}}});
        assert!(is_free("zen", &m));
        m["cost"]["text"]["output"]["price"] = json!(1);
        assert!(!is_free("zen", &m));
        m["cost"]["text"]["output"]["price"] = json!(0);
        m["type"] = json!("decision");
        assert!(!is_free("zen", &m));
        assert_eq!(public_id("zen", "example-free"), "example-free");
    }
}

#[cfg(test)]
mod fastrouter_tests {
    use super::is_free;
    use serde_json::json;
    #[test]
    fn only_explicit_zero_cost_text_models_are_eligible() {
        let mut m = json!({"id":"openai/gpt-oss-120b:free","architecture":{"output_modalities":["text"]},
            "pricing":{"prompt":"0","completion":"0","request":"","input_cache_read":"0","batchPrice":{},"imageCost":null,"priceToShow":{}}});
        assert!(is_free("fastrouter", &m));
        m["pricing"]["request"] = json!("0.01");
        assert!(!is_free("fastrouter", &m));
        m["pricing"]["request"] = json!("0");
        m["id"] = json!("fastrouter/auto");
        assert!(!is_free("fastrouter", &m));
    }
}
