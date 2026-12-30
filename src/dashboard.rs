use serde::Serialize;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

const FIVE_MINUTES_MS: u64 = 300_000;
const DAY_MS: u64 = 86_400_000;
const TTFT_SAMPLES: usize = 64;
const RECENT_SECONDS: usize = 900;
const MAX_MODELS: usize = 512;

pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

#[derive(Clone, Default)]
struct RecentBucket {
    second: u64,
    requests: u64,
    completed: u64,
    success: u64,
}

struct Bucket {
    requests: u64,
    success: u64,
    failures: u64,
    models: HashMap<String, u64>,
    countries: HashMap<String, u64>,
    unknown: u64,
    first_tokens: [f64; TTFT_SAMPLES],
    token_count: usize,
}

impl Default for Bucket {
    fn default() -> Self {
        Self {
            requests: 0,
            success: 0,
            failures: 0,
            models: HashMap::new(),
            countries: HashMap::new(),
            unknown: 0,
            first_tokens: [0.0; TTFT_SAMPLES],
            token_count: 0,
        }
    }
}

struct Observation {
    at: u64,
    success: bool,
    latency_ms: u64,
}

struct Inner {
    started_at_ms: u64,
    started_instant: Instant,
    buckets: HashMap<u64, Bucket>,
    recent_buckets: Vec<Option<RecentBucket>>,
    observations: HashMap<String, Observation>,
    observation_order: VecDeque<String>,
    cpu_percent: Option<f64>,
}

pub struct DashboardMetrics {
    inner: Mutex<Inner>,
}

impl DashboardMetrics {
    pub fn new() -> Arc<Self> {
        let metrics = Arc::new(Self {
            inner: Mutex::new(Inner {
                started_at_ms: now_ms(),
                started_instant: Instant::now(),
                buckets: HashMap::new(),
                recent_buckets: vec![None; RECENT_SECONDS],
                observations: HashMap::new(),
                observation_order: VecDeque::new(),
                cpu_percent: None,
            }),
        });
        let bg = Arc::clone(&metrics);
        tokio::spawn(async move {
            let mut prev_cpu = read_proc_cpu_ticks();
            let mut prev_time = Instant::now();
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(5));
            interval.tick().await;
            loop {
                interval.tick().await;
                let now_cpu = read_proc_cpu_ticks();
                let now_time = Instant::now();
                let dt = now_time.duration_since(prev_time).as_secs_f64();
                if let (Some(c1), Some(c2)) = (prev_cpu, now_cpu) {
                    if dt > 0.0 && c2 >= c1 {
                        let ticks_per_sec = 100.0_f64;
                        let cpu_secs = (c2 - c1) as f64 / ticks_per_sec;
                        let pct = ((cpu_secs / dt) * 1000.0).round() / 10.0;
                        if let Ok(mut guard) = bg.inner.lock() {
                            guard.cpu_percent = Some(pct);
                        }
                    }
                }
                prev_cpu = now_cpu;
                prev_time = now_time;
            }
        });
        metrics
    }

    fn discard_expired(inner: &mut Inner, now: u64) {
        let cutoff = now.saturating_sub(DAY_MS);
        inner.buckets.retain(|&time, _| time + FIVE_MINUTES_MS > cutoff);
        inner.observations.retain(|_, obs| obs.at >= cutoff);
        inner.observation_order.retain(|k| inner.observations.contains_key(k));
    }

    pub fn track_request(self: &Arc<Self>, model: &str, country: Option<&str>) -> RequestTracker {
        let now = now_ms();
        let key = (now / FIVE_MINUTES_MS) * FIVE_MINUTES_MS;
        let second = now / 1000;
        let slot = (second as usize) % RECENT_SECONDS;

        if let Ok(mut inner) = self.inner.lock() {
            Self::discard_expired(&mut inner, now);
            let bucket = inner.buckets.entry(key).or_default();
            bucket.requests += 1;
            if bucket.models.contains_key(model) || bucket.models.len() < MAX_MODELS {
                *bucket.models.entry(model.to_string()).or_insert(0) += 1;
            }
            if let Some(code) = country {
                *bucket.countries.entry(code.to_string()).or_insert(0) += 1;
            } else {
                bucket.unknown += 1;
            }
            let recent = &mut inner.recent_buckets[slot];
            if recent.as_ref().map(|b| b.second) != Some(second) {
                *recent = Some(RecentBucket {
                    second,
                    requests: 1,
                    completed: 0,
                    success: 0,
                });
            } else if let Some(b) = recent.as_mut() {
                b.requests += 1;
            }
        }

        RequestTracker {
            metrics: Arc::clone(self),
            model: model.to_string(),
            started_ms: now,
            started_instant: Instant::now(),
            key,
            slot,
            second,
            finished: false,
        }
    }

    pub fn snapshot(
        &self,
        models: &[ModelMeta],
        verified: &HashSet<String>,
        degraded: bool,
        offline: &HashSet<String>,
    ) -> serde_json::Value {
        let now = now_ms();
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        Self::discard_expired(&mut inner, now);

        let first = now.saturating_sub(DAY_MS);
        let interval = 3_600_000_u64;
        let mut timeline = vec![0_u64; 24];
        let mut avail_success = vec![0_u64; 48];
        let mut avail_failed = vec![0_u64; 48];
        let mut samples = Vec::new();
        let mut total_requests = 0_u64;
        let mut total_success = 0_u64;
        let mut total_completed = 0_u64;
        let mut total_unknown = 0_u64;
        let mut model_counts: HashMap<String, u64> = HashMap::new();
        let mut country_counts: HashMap<String, u64> = HashMap::new();

        for (&key, bucket) in &inner.buckets {
            let idx = ((key.saturating_sub(first)) / interval).min(23) as usize;
            timeline[idx] += bucket.requests;
            let seg = ((key.saturating_sub(first)) / 1_800_000).min(47) as usize;
            avail_success[seg] += bucket.success;
            avail_failed[seg] += bucket.failures;
            let n = bucket.token_count.min(TTFT_SAMPLES);
            samples.extend_from_slice(&bucket.first_tokens[..n]);
            total_requests += bucket.requests;
            total_success += bucket.success;
            total_completed += bucket.success + bucket.failures;
            total_unknown += bucket.unknown;
            for (m, &c) in &bucket.models {
                *model_counts.entry(m.clone()).or_insert(0) += c;
            }
            for (code, &c) in &bucket.countries {
                *country_counts.entry(code.clone()).or_insert(0) += c;
            }
        }

        let mut countries: Vec<_> = country_counts
            .into_iter()
            .map(|(code, count)| serde_json::json!({ "code": code, "count": count }))
            .collect();
        countries.sort_by(|a, b| b["count"].as_u64().cmp(&a["count"].as_u64()));

        let rows: Vec<_> = models
            .iter()
            .map(|m| {
                let last = inner.observations.get(&m.id);
                let state = if offline.contains(&m.id) {
                    "offline"
                } else if let Some(obs) = last {
                    if obs.success { "ok" } else { "degraded" }
                } else if verified.contains(&m.id) {
                    "verified"
                } else {
                    "no_data"
                };
                serde_json::json!({
                    "id": m.id,
                    "provider": m.owned_by,
                    "requests": model_counts.get(&m.id).copied().unwrap_or(0),
                    "state": state,
                    "latency_ms": last.map(|o| o.latency_ms),
                })
            })
            .collect();

        let cutoff_sec = (now / 1000).saturating_sub(RECENT_SECONDS as u64);
        let mut recent_requests = 0_u64;
        let mut recent_success = 0_u64;
        let mut recent_completed = 0_u64;
        for b in inner.recent_buckets.iter().flatten() {
            if b.second > cutoff_sec {
                recent_requests += b.requests;
                recent_success += b.success;
                recent_completed += b.completed;
            }
        }

        let mut observed_segments = 0_usize;
        let mut ok_segments = 0_usize;
        let mut availability = Vec::with_capacity(48);
        for i in 0..48 {
            let s = avail_success[i];
            let f = avail_failed[i];
            if s > 0 || f > 0 {
                observed_segments += 1;
                if s > 0 {
                    ok_segments += 1;
                }
            }
            let state = if s > 0 {
                if f > 0 { "degraded" } else { "ok" }
            } else if f > 0 {
                "offline"
            } else {
                "no_data"
            };
            let from = first + (i as u64) * 1_800_000;
            availability.push(serde_json::json!({
                "from": from,
                "until": from + 1_800_000,
                "success": s,
                "failed": f,
                "state": state,
            }));
        }

        samples.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
        let median = if samples.is_empty() {
            None
        } else {
            let mid = samples.len() / 2;
            let val = (samples[mid] + samples[(samples.len() - 1) / 2]) / 2.0;
            Some(val.round() as u64)
        };

        let avail_pct = if observed_segments > 0 {
            Some(100.0 * (ok_segments as f64) / (observed_segments as f64))
        } else {
            None
        };

        let mut top: Vec<_> = model_counts.into_iter().collect();
        top.sort_by(|a, b| b.1.cmp(&a.1));
        let top_json: Vec<_> = top
            .into_iter()
            .take(7)
            .map(|(id, requests)| serde_json::json!({ "id": id, "requests": requests }))
            .collect();

        let status = if degraded || rows.is_empty() { "degraded" } else { "ok" };
        let uptime_seconds = inner.started_instant.elapsed().as_secs_f64();

        serde_json::json!({
            "monitoring": {
                "recent": {
                    "requests": recent_requests,
                    "success": recent_success,
                    "completed": recent_completed,
                },
                "first_token_ms": median,
                "first_token_samples": samples.len(),
                "availability_percent": avail_pct,
                "availability": availability,
            },
            "status": status,
            "uptime_seconds": uptime_seconds,
            "started_at": inner.started_at_ms,
            "updated_at": now,
            "resources": {
                "rss": read_proc_rss_bytes(),
                "memory_limit": read_cgroup_memory_limit(),
                "cpu_percent": inner.cpu_percent,
            },
            "traffic": {
                "requests": total_requests,
                "success": total_success,
                "completed": total_completed,
                "unknown": total_unknown,
                "countries": countries,
                "timeline": timeline,
            },
            "models": rows,
            "top": top_json,
        })
    }
}

#[derive(Clone, Serialize)]
pub struct ModelMeta {
    pub id: String,
    pub object: &'static str,
    pub created: u64,
    pub owned_by: String,
}

pub struct RequestTracker {
    metrics: Arc<DashboardMetrics>,
    model: String,
    started_ms: u64,
    started_instant: Instant,
    key: u64,
    slot: usize,
    second: u64,
    finished: bool,
}

impl RequestTracker {
    pub fn elapsed_ms(&self) -> f64 {
        self.started_instant.elapsed().as_secs_f64() * 1000.0
    }

    pub fn finish(&mut self, outcome: &str, first_token_ms: Option<f64>) {
        if self.finished {
            return;
        }
        self.finished = true;
        if outcome == "cancelled" {
            return;
        }
        let success = outcome == "ok";
        if let Ok(mut inner) = self.metrics.inner.lock() {
            if let Some(bucket) = inner.buckets.get_mut(&self.key) {
                if success {
                    bucket.success += 1;
                } else {
                    bucket.failures += 1;
                }
                if success {
                    if let Some(ft) = first_token_ms.filter(|v| v.is_finite()) {
                        let idx = bucket.token_count % TTFT_SAMPLES;
                        bucket.first_tokens[idx] = ft;
                        bucket.token_count += 1;
                    }
                }
            }
            if let Some(recent) = inner.recent_buckets[self.slot].as_mut() {
                if recent.second == self.second {
                    recent.completed += 1;
                    if success {
                        recent.success += 1;
                    }
                }
            }
            if !inner.observations.contains_key(&self.model) && inner.observations.len() >= MAX_MODELS {
                if let Some(oldest) = inner.observation_order.pop_front() {
                    inner.observations.remove(&oldest);
                }
            }
            if !inner.observations.contains_key(&self.model) {
                inner.observation_order.push_back(self.model.clone());
            }
            inner.observations.insert(
                self.model.clone(),
                Observation {
                    at: now_ms(),
                    success,
                    latency_ms: now_ms().saturating_sub(self.started_ms),
                },
            );
        }
    }
}

impl Drop for RequestTracker {
    fn drop(&mut self) {
        if !self.finished {
            self.finish("cancelled", None);
        }
    }
}

pub struct SseObserver {
    line: String,
    pub complete: bool,
    pub failed: bool,
    pub first_text: bool,
    /// Last `usage` object reported by the provider, if any.
    pub usage: Option<serde_json::Value>,
    /// Generated characters, used to estimate tokens when usage is missing.
    pub output_chars: usize,
}

impl SseObserver {
    pub fn new() -> Self {
        Self {
            line: String::new(),
            complete: false,
            failed: false,
            first_text: false,
            usage: None,
            output_chars: 0,
        }
    }

    pub fn feed<F: FnOnce()>(&mut self, bytes: &[u8], on_first_text: F) {
        let text = String::from_utf8_lossy(bytes);
        let mut combined = String::with_capacity(self.line.len() + text.len());
        combined.push_str(&self.line);
        combined.push_str(&text);
        let mut lines: Vec<&str> = combined.split('\n').collect();
        let tail = lines.pop().unwrap_or("");
        let mut cb = Some(on_first_text);
        let mut call_once = || {
            if let Some(f) = cb.take() {
                f();
            }
        };
        for l in lines {
            self.process_line(l, &mut call_once);
        }
        let mut tail_start = tail.len().saturating_sub(262_144);
        while tail_start < tail.len() && !tail.is_char_boundary(tail_start) {
            tail_start += 1;
        }
        self.line = tail[tail_start..].to_string();
    }

    pub fn finish(&mut self) {
        if !self.line.is_empty() {
            let line = std::mem::take(&mut self.line);
            self.process_line(&line, &mut || {});
        }
    }

    fn process_line<F: FnMut()>(&mut self, line: &str, on_first_text: &mut F) {
        let Some(rest) = line.strip_prefix("data:") else {
            return;
        };
        let data = rest.trim();
        if data == "[DONE]" {
            self.complete = true;
            return;
        }
        if let Ok(value) = serde_json::from_str::<serde_json::Value>(data) {
            if value.get("error").is_some_and(|v| !v.is_null()) {
                self.failed = true;
            }
            // Usage usually arrives in a final event whose choices are empty.
            if let Some(usage) = value.get("usage").filter(|u| u.is_object()) {
                self.usage = Some(usage.clone());
            }
            let Some(choices) = value.get("choices").and_then(|c| c.as_array()) else {
                return;
            };
            for delta in choices.iter().filter_map(|c| c.get("delta")) {
                for field in ["content", "reasoning_content", "reasoning"] {
                    if let Some(text) = delta.get(field).and_then(|t| t.as_str()) {
                        self.output_chars += text.chars().count();
                    }
                }
            }
            if !self.first_text
                && choices.iter().any(|c| {
                    c.get("delta")
                        .and_then(|d| d.get("content"))
                        .and_then(|t| t.as_str())
                        .is_some_and(|s| !s.is_empty())
                })
            {
                self.first_text = true;
                on_first_text();
            }
            if choices
                .iter()
                .any(|c| c.get("finish_reason").is_some_and(|f| !f.is_null()))
            {
                self.complete = true;
            }
        }
    }

    pub fn outcome(&self) -> &'static str {
        if self.complete && !self.failed {
            "ok"
        } else {
            "error"
        }
    }
}

fn read_proc_rss_bytes() -> u64 {
    if let Ok(statm) = std::fs::read_to_string("/proc/self/statm") {
        if let Some(rss_pages) = statm.split_whitespace().nth(1).and_then(|s| s.parse::<u64>().ok()) {
            return rss_pages * 4096;
        }
    }
    0
}

fn read_proc_cpu_ticks() -> Option<u64> {
    let stat = std::fs::read_to_string("/proc/self/stat").ok()?;
    let rparen = stat.rfind(')')?;
    let fields: Vec<&str> = stat[rparen + 2..].split_whitespace().collect();
    let utime: u64 = fields.get(11)?.parse().ok()?;
    let stime: u64 = fields.get(12)?.parse().ok()?;
    Some(utime + stime)
}

fn read_cgroup_memory_limit() -> Option<u64> {
    if let Ok(val) = std::fs::read_to_string("/sys/fs/cgroup/memory.max") {
        if let Ok(n) = val.trim().parse::<u64>() {
            return Some(n);
        }
    }
    if let Ok(val) = std::fs::read_to_string("/sys/fs/cgroup/memory/memory.limit_in_bytes") {
        if let Ok(n) = val.trim().parse::<u64>() {
            if n < (1_u64 << 60) {
                return Some(n);
            }
        }
    }
    None
}
