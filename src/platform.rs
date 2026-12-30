#[path = "tools_public.rs"]
mod tools_public;
#[path = "media_public.rs"]
mod media_public;
use super::{ApiError, AppState};
use axum::{body::Body, extract::{State, Path, Query, Request}, http::{header, HeaderMap, HeaderValue, StatusCode}, middleware::{self, Next}, response::{IntoResponse, Redirect, Response}, routing::{get, post, delete}, Json, Router};
use argon2::{Argon2, PasswordHasher, PasswordVerifier, password_hash::{PasswordHash, SaltString, rand_core::OsRng}};
use base64::{Engine, engine::general_purpose::STANDARD};
use futures_util::StreamExt;
use rand::RngCore;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sqlx::{PgPool, Postgres, Row, Transaction, postgres::PgPoolOptions};
use std::{collections::HashMap, sync::Arc, time::{Duration, SystemTime, UNIX_EPOCH}};
use tokio::sync::Semaphore;
use subtle::ConstantTimeEq;

type Result<T> = std::result::Result<T, ApiError>;
const DAY: i64 = 86400;
const CATEGORIES: &[&str] = &["ai","download","alight-motion","search","canvas","tools","media","random","dev"];

#[derive(Clone)]
pub struct Platform {
 db: PgPool, queue: Arc<Semaphore>, auth_queue: Arc<Semaphore>, tools_queue: Arc<Semaphore>, http: reqwest::Client,
 origin: String, owner: String,
}
fn now() -> i64 { SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs() as i64 }
fn token() -> String { let mut v=[0u8;32]; rand::thread_rng().fill_bytes(&mut v); hex::encode(v) }
fn id() -> String { uuid::Uuid::new_v4().to_string() }
fn hash(v: &str) -> String { hex::encode(Sha256::digest(v.as_bytes())) }
fn err(status:u16, code:&str, message:&str)->ApiError { ApiError::new(status,code,message) }
fn db_err(e:sqlx::Error)->ApiError { eprintln!("[vertice-db] {}", match &e { sqlx::Error::Database(d)=>format!("code={} message={}",d.code().unwrap_or_default(),d.message()), _=>e.to_string() }); err(503,"database_unavailable","Database temporarily unavailable.") }
fn bad(s:&str)->ApiError {err(400,"invalid_request",s)}
fn unauthorized()->ApiError {err(401,"unauthorized","Valid credentials required.")}
fn forbidden()->ApiError {err(403,"forbidden","Permission denied.")}
fn unavailable()->ApiError {err(503,"not_configured","Provider is not configured or verified.")}
impl IntoResponse for ApiError { fn into_response(self)->Response { ApiError::into_response(self) } }

impl Platform {
 pub async fn connect()->std::result::Result<Arc<Self>,Box<dyn std::error::Error>> {
  let url=std::env::var("VERTICE_DATABASE_URL")?;
  let db=PgPoolOptions::new().max_connections(6).acquire_timeout(Duration::from_secs(45)).connect(&url).await?;
  sqlx::raw_sql(include_str!("platform.sql")).execute(&db).await?;
  let origin=std::env::var("VERTICE_PUBLIC_ORIGIN").unwrap_or_else(|_|"https://vertice-api-u7tm.onrender.com".into()).trim_end_matches('/').to_string();
  let owner=std::env::var("VERTICE_ADMIN_EMAIL").unwrap_or_default().to_lowercase();
  let p=Arc::new(Self{db,queue:Arc::new(Semaphore::new(8)),auth_queue:Arc::new(Semaphore::new(2)),tools_queue:Arc::new(Semaphore::new(1)),http:reqwest::Client::builder().timeout(Duration::from_secs(25)).redirect(reqwest::redirect::Policy::none()).build()?,origin,owner});
  let worker=p.clone(); tokio::spawn(async move {loop{
   tokio::time::sleep(Duration::from_secs(60)).await;
   if let Ok(rows)=sqlx::query("SELECT id FROM vertice_v2.reservations WHERE expires_at < $1 LIMIT 100").bind(now()).fetch_all(&worker.db).await {
    for r in rows {let _=settle(&worker,&r.get::<String,_>("id"),false,503,None,None).await;}
   }
   let _=sqlx::query("DELETE FROM vertice_v2.sessions WHERE expires_at < $1").bind(now()).execute(&worker.db).await;
   let _=sqlx::query("DELETE FROM vertice_v2.email_tokens WHERE expires_at < $1").bind(now()).execute(&worker.db).await;
   let _=sqlx::query("DELETE FROM vertice_v2.mail_outbox WHERE created_at < $1 OR attempts >= 5").bind(now()-7*DAY).execute(&worker.db).await;
   if mail_configured(&worker).await{let _=deliver_outbox(&worker).await;}
   let _=sqlx::query("DELETE FROM vertice_v2.login_attempts WHERE reset_at < $1").bind(now()).execute(&worker.db).await;
   let _=sqlx::query("DELETE FROM vertice_v2.usage_daily WHERE day < $1").bind(now()-30*DAY).execute(&worker.db).await;
   let _=sqlx::query("DELETE FROM vertice_v2.usage_models WHERE day < $1").bind(now()-30*DAY).execute(&worker.db).await;
   let _=sqlx::query("DELETE FROM vertice_v2.account_access WHERE last_seen < $1").bind(now()-30*DAY).execute(&worker.db).await;
   let _=sqlx::query("DELETE FROM vertice_v2.errors WHERE occurred_at < $1").bind(now()-30*DAY).execute(&worker.db).await;
  }});
  Ok(p)
 }
}
#[derive(Clone)]
struct Endpoint {method:&'static str,path:&'static str,category:&'static str,cost:i64,title:&'static str,example:Value,provider:Option<&'static str>}
fn endpoints()->Vec<Endpoint> {
 let mut v=vec![];
 macro_rules! add {($m:literal,$p:literal,$c:literal,$cost:literal,$t:literal,$example:expr,$env:expr)=>{v.push(Endpoint{method:$m,path:$p,category:$c,cost:$cost,title:$t,example:$example,provider:$env});}}
 add!("GET","/v1/quotum/models","ai",0,"Quotum model catalog",json!({}),Some("QUOTUM_API_KEY"));
 for (path,title) in [("/v1/quotum/images/generations","Quotum images"),("/v1/quotum/image/edit","Quotum inpaint"),("/v1/quotum/video/generate","Quotum video"),("/v1/quotum/audio/music","Quotum music"),("/v1/quotum/audio/speech","Quotum speech"),("/v1/quotum/audio/transcriptions","Quotum transcription"),("/v1/quotum/embeddings","Quotum embeddings"),("/v1/quotum/upscale","Quotum upscale")] {
 v.push(Endpoint{method:"POST",path,category:"ai",cost:10,title,example:json!({"model":"","input":""}),provider:Some("QUOTUM_API_KEY")});}
 add!("GET","/v1/models","ai",0,"Models",json!({}),None);
 add!("POST","/v1/chat/completions","ai",1,"Chat completions",json!({"model":"","messages":[{"role":"user","content":"Hola"}],"stream":false}),None);
 add!("POST","/v1/images/generations","ai",10,"Image generator v1",json!({"prompt":"Landscape"}),Some("VERTICE_IMAGE_URL"));
 add!("POST","/v2/images/generations","ai",10,"Image generator v2",json!({"prompt":"Landscape"}),None);
 add!("POST","/v1/audio/speech","ai",4,"Speech",json!({"input":"Hola"}),Some("VERTICE_SPEECH_URL"));
 add!("POST","/v1/responses","ai",1,"Responses",json!({"model":"","input":"Hola"}),Some("VERTICE_RESPONSES_URL"));
 add!("POST","/v1/embeddings","ai",1,"Embeddings",json!({"model":"","input":"Hola"}),Some("VERTICE_EMBEDDINGS_URL"));
 add!("POST","/v1/images/edits","ai",10,"Image edits",json!({"image_base64":"","prompt":""}),Some("VERTICE_IMAGE_URL"));
 add!("POST","/v1/audio/transcriptions","ai",4,"Audio transcription",json!({"audio_base64":"","language":"es","filename":"audio.mp3"}),Some("VERTICE_SPEECH_URL"));
 for (path,title) in [("/v1/download/youtube","YouTube"),("/v1/download/tiktok","TikTok"),("/v1/download/instagram","Instagram"),("/v1/download/facebook","Facebook"),("/v1/download/twitter","X"),("/v1/download/pinterest","Pinterest"),("/v1/download/soundcloud","SoundCloud"),("/v1/download/reddit","Reddit")]{
 v.push(Endpoint{method:"GET",path,category:"download",cost:if title=="YouTube"{3}else{2},title,example:json!({"url":"","authorized":"true"}),provider:Some("VERTICE_DOWNLOAD_URL")});}
 for (path,title) in [("/v1/download/resolve","Supported media URL"),("/v1/download/reels","Instagram Reels"),("/v1/download/vimeo","Vimeo"),("/v1/download/twitch","Twitch"),("/v1/download/bluesky","Bluesky"),("/v1/download/threads","Threads"),("/v1/download/tumblr","Tumblr"),("/v1/download/dailymotion","Dailymotion")]{
 v.push(Endpoint{method:"GET",path,category:"download",cost:2,title,example:json!({"url":"","authorized":"true"}),provider:Some("VERTICE_DOWNLOAD_URL")});}
 add!("GET","/v1/download/drive","download",2,"Google Drive",json!({"url":"","authorized":"true"}),Some("VERTICE_DOWNLOAD_URL"));
 add!("POST","/v1/alight-motion/validate","alight-motion",1,"Validate exported XML",json!({"xml":"<scene title=\"Example\"/>"}),None);
 add!("POST","/v1/alight-motion/metadata","alight-motion",1,"Exported project metadata",json!({"xml":"<scene title=\"Example\"/>"}),None);
 add!("POST","/v1/alight-motion/process","alight-motion",5,"Process authorized export",json!({"xml":"<scene/>"}),Some("VERTICE_ALIGHT_URL"));
 add!("GET","/v1/search/github","search",1,"GitHub repositories",json!({"q":"rust axum"}),None);
 for (path,title) in [("/v1/search/web","Web"),("/v1/search/images","Images"),("/v1/search/youtube","Videos"),("/v1/search/music","Music"),("/v1/search/news","News"),("/v1/search/anime","Anime"),("/v1/search/movies","Movies")]{v.push(Endpoint{method:"GET",path,category:"search",cost:1,title,example:json!({"q":"Argentina","limit":10}),provider:Some("VERTICE_SEARCH_URL")});}
 add!("POST","/v1/canvas/banner","canvas",2,"Text banner",json!({"text":"Vértice"}),None);
 add!("POST","/v1/canvas/quote","canvas",1,"Quote card",json!({"text":"Build more."}),None);
 for (path,title) in [("/v1/canvas/welcome","Welcome card"),("/v1/canvas/profile","Profile card"),("/v1/canvas/thumbnail","Text thumbnail"),("/v1/canvas/meme","Text meme"),("/v1/canvas/rankcard","Rank card")]{
 v.push(Endpoint{method:"POST",path,category:"canvas",cost:2,title,example:json!({"text":"Byte"}),provider:None});}
 add!("POST","/v1/canvas/gradient","canvas",1,"Gradient",json!({"first":"#101112","second":"#c9cacb"}),None);
 add!("POST","/v1/tools/qrcode","tools",1,"QR code",json!({"text":"https://example.com"}),None);
 add!("POST","/v1/tools/translate","tools",2,"Translate",json!({"text":"Hola","target":"en"}),Some("VERTICE_TRANSLATE_URL"));
 for (path,title,cost) in [("/v1/tools/ocr","OCR",3),("/v1/tools/removebg","Remove background",5),("/v1/tools/resize","Resize image",1),("/v1/tools/compress","Compress file",2),("/v1/tools/convert","Convert file",2)]{
 v.push(Endpoint{method:"POST",path,category:"tools",cost,title,example:json!({"base64":""}),provider:Some("VERTICE_TOOLS_URL")});}
 add!("POST","/v1/media/audio/info","media",1,"WAV metadata",json!({"base64":""}),None);
 add!("POST","/v1/media/video/compress","media",10,"Video compression",json!({"base64":""}),Some("VERTICE_MEDIA_URL"));
 for (path,title,cost) in [("/v1/media/audio/extract","Extract audio",3),("/v1/media/audio/convert","Audio conversion",3),("/v1/media/video/trim","Trim video",5),("/v1/media/video/gif","Video to GIF",5),("/v1/media/audio/normalize","Normalize audio",3)]{
 v.push(Endpoint{method:"POST",path,category:"media",cost,title,example:json!({"base64":""}),provider:Some("VERTICE_MEDIA_URL")});}
 add!("GET","/v1/random/uuid","random",1,"Random UUID",json!({}),None);
 add!("GET","/v1/random/number","random",1,"Random number",json!({"max":"100"}),None);
 add!("GET","/v1/random/joke","random",1,"Developer joke",json!({}),None);
 add!("GET","/v1/random/fact","random",1,"Developer fact",json!({}),None);
 add!("GET","/v1/random/quote","random",1,"Original developer quote",json!({}),None);
 add!("POST","/v1/dev/json/format","dev",1,"Format JSON",json!({"text":"{\"name\":\"Byte\"}"}),None);
 add!("POST","/v1/dev/json/validate","dev",1,"Validate JSON",json!({"text":"{}"}),None);
 add!("POST","/v1/dev/base64/encode","dev",1,"Base64 encode",json!({"text":"Byte"}),None);
 add!("POST","/v1/dev/base64/decode","dev",1,"Base64 decode",json!({"text":"Qnl0ZQ=="}),None);
 add!("POST","/v1/dev/hash","dev",1,"SHA-256",json!({"text":"Byte"}),None);
 add!("POST","/v1/dev/regex/test","dev",1,"Regex test",json!({"pattern":"^Byte$","text":"Byte"}),None);
 add!("GET","/v1/dev/github/repository","dev",1,"Repository details",json!({"owner":"tokio-rs","repo":"axum"}),None);
 add!("GET","/v1/dev/npm/package","dev",1,"NPM package",json!({"name":"react"}),None);
 v
}
fn configured(e:&Endpoint)->bool {tools_public::enabled(e.path)||media_public::builtin(e.path)||e.provider.is_none_or(|k|std::env::var(k).ok().is_some_and(|v| !v.is_empty()))||e.path=="/v1/download/drive"||e.path=="/v1/download/tiktok"||e.path=="/v1/download/reddit"}
async fn catalog(State(p):State<Arc<Platform>>)->Result<Json<Value>> {
 let rows=sqlx::query("SELECT * FROM vertice_v2.endpoint_settings").fetch_all(&p.db).await.map_err(db_err)?;
 Ok(Json(json!({"google_configured":google_configured(),"categories":CATEGORIES,"endpoints":endpoints().iter().map(|e|{
 let r=rows.iter().find(|r|r.get::<String,_>("endpoint")==e.path);
 json!({"method":e.method,"path":e.path,"category":e.category,"cost":r.map(|r|r.get::<i64,_>("cost")).unwrap_or(e.cost),"title":e.title,"example":e.example,"configured":configured(e)&&r.is_none_or(|r|r.get::<bool,_>("enabled"))})
 }).collect::<Vec<_>>() })))
}

// Public discovery only; all actual /v1 calls still pass through the API-key gate.
// Session-authenticated diagnostics bypass the account credit reservation used by /v1.
async fn model_test_access(p:Arc<Platform>,state:Arc<AppState>,h:HeaderMap,start:bool)->Result<Response>{
 if start { csrf(&p,&h)?; }
 let _uid=user(&p,&h).await?;
 if start { return Ok(super::start_model_test(state,true).await); }
 let run=state.model_test.lock().await;
 Ok(Json(serde_json::to_value(run.as_ref()).unwrap_or(Value::Null)).into_response())
}

async fn public_models(State(state):State<Arc<AppState>>)->Response{
 let aliases=super::unified_catalog(&state).await;
 let models:Vec<_>=aliases.keys().map(|id|super::dashboard::ModelMeta{
  id:id.clone(),object:"model",created:0,owned_by:"vertice".to_string()
 }).collect();
 let snapshot=state.metrics.snapshot(&models,&std::collections::HashSet::new(),false,&std::collections::HashSet::new());
 let observed=snapshot["models"].as_array();
 let recent_tests:std::collections::HashMap<String,(String,u64)>={
  let guard=state.model_test.lock().await;
  guard.as_ref().filter(|r|super::now_ms().saturating_sub(r.started_at)<86_400_000)
   .map(|r|r.results.iter().map(|v|(v.id.clone(),(v.status.clone(),v.ms))).collect()).unwrap_or_default()
 };
 let data:Vec<_>=models.iter().map(|m|{
  let row=observed.and_then(|a|a.iter().find(|x|x["id"].as_str()==Some(m.id.as_str())));
  let test=recent_tests.get(&m.id);
  let status=match test.map(|v|v.0.as_str()) {
   Some("active")=>"verified",Some("limited")=>"limited",Some("failed")=>"failed",
   _=>row.and_then(|x|x["state"].as_str()).unwrap_or("no_data"),
  };
  let latency=test.map(|v|v.1).or_else(||row.and_then(|x|x["latency_ms"].as_u64()));
  json!({"id":m.id,"provider":"vertice","status":status,"latency_ms":latency})
 }).collect();
 let verified_count=data.iter().filter(|m|m["status"]=="ok"||m["status"]=="verified").count();
 let mut response=Json(json!({"data":data,"verified_count":verified_count})).into_response();
 response.headers_mut().insert(header::CACHE_CONTROL,HeaderValue::from_static("no-cache"));response
}
async fn usage(State(p):State<Arc<Platform>>,h:HeaderMap)->Result<Json<Value>>{
 let uid=user(&p,&h).await?;
 let day=now()/DAY*DAY;let from=day-6*DAY;
 let rows=sqlx::query("SELECT day,ok,failed,credits,latency_sum_ms,latency_samples FROM vertice_v2.usage_daily WHERE user_id=$1 AND day >= $2 ORDER BY day").bind(&uid).bind(from).fetch_all(&p.db).await.map_err(db_err)?;
 let started:Option<i64>=sqlx::query_scalar("SELECT MIN(day) FROM vertice_v2.usage_daily WHERE user_id=$1").bind(&uid).fetch_one(&p.db).await.map_err(db_err)?;
 let used=sqlx::query("SELECT day,model,requests,input_tokens,output_tokens,estimated FROM vertice_v2.usage_models WHERE user_id=$1 AND day >= $2 ORDER BY requests DESC,input_tokens+output_tokens DESC,model").bind(&uid).bind(from).fetch_all(&p.db).await.map_err(db_err)?;
 let mut totals:HashMap<String,(i64,i64,i64,bool)>=HashMap::new();
 for r in &used{let t=totals.entry(r.get("model")).or_default();t.0+=r.get::<i64,_>("requests");t.1+=r.get::<i64,_>("input_tokens");t.2+=r.get::<i64,_>("output_tokens");t.3|=r.get::<bool,_>("estimated");}
 let mut totals:Vec<_>=totals.into_iter().collect();
 totals.sort_by(|(an,a),(bn,b)|b.0.cmp(&a.0).then((b.1+b.2).cmp(&(a.1+a.2))).then(an.cmp(bn)));
 let models:Vec<_>=totals.into_iter().map(|(model,(requests,input,output,estimated))|model_json(&model,requests,input,output,estimated)).collect();
 let history:Vec<_>=(0..7).map(|i|{let d=from+i*DAY;let r=rows.iter().find(|r|r.get::<i64,_>("day")==d);
 json!({"day":d,"ok":r.map(|r|r.get::<i64,_>("ok")).unwrap_or(0),"failed":r.map(|r|r.get::<i64,_>("failed")).unwrap_or(0),"credits":r.map(|r|r.get::<i64,_>("credits")).unwrap_or(0),"latency_sum_ms":r.map(|r|r.get::<i64,_>("latency_sum_ms")).unwrap_or(0),"latency_samples":r.map(|r|r.get::<i64,_>("latency_samples")).unwrap_or(0),
 // Rows are sorted by requests, so the first one of each day is its most used model.
 "top_model":used.iter().find(|r|r.get::<i64,_>("day")==d).map(|r|model_json(&r.get::<String,_>("model"),r.get("requests"),r.get("input_tokens"),r.get("output_tokens"),r.get("estimated")))})}).collect();
 Ok(Json(json!({"days":history,"models":models,"first_recorded":started})))
}
fn model_json(model:&str,requests:i64,input:i64,output:i64,estimated:bool)->Value{
 json!({"model":model,"requests":requests,"input_tokens":input,"output_tokens":output,"tokens":input+output,"estimated":estimated})
}

// Model and token totals of one successful request. Message contents are only measured, never stored.
struct ModelUse{model:String,input:i64,output:i64,estimated:bool}
impl ModelUse{
 fn from_request(path:&str,body:&[u8])->Option<Self>{
  let data:Value=serde_json::from_slice(body).ok()?;
  let model=super::canonical_model(data["model"].as_str()?.trim());
  if model.is_empty()||model.len()>200||model.contains('\0'){return None}
  // Quotum media models are not billed by text tokens, so nothing is estimated for them.
  let text=!path.starts_with("/v1/quotum/");
  let chars=if text{text_chars(&data["messages"])+text_chars(&data["input"])+text_chars(&data["instructions"])}else{0};
  Some(Self{model,input:estimate_tokens(chars),output:0,estimated:text})
 }
 fn measure(&mut self,usage:Option<&Value>,output_chars:usize){
  if let Some((input,output))=usage.and_then(reported_tokens){self.input=input;self.output=output;self.estimated=false;}
  else if self.estimated{self.output=estimate_tokens(output_chars);}
 }
}
fn tracks_model(path:&str)->bool{["/v1/chat/completions","/v1/responses","/v1/embeddings"].contains(&path)||path.starts_with("/v1/quotum/")}
// Approximation used only when a provider omits usage: about four characters per token.
fn estimate_tokens(chars:usize)->i64{chars.div_ceil(4) as i64}
fn text_chars(v:&Value)->usize{match v{
 Value::String(s)=>s.chars().count(),
 Value::Array(a)=>a.iter().map(text_chars).sum(),
 Value::Object(o)=>["content","text","reasoning_content","reasoning"].iter().filter_map(|k|o.get(*k)).map(text_chars).sum(),
 _=>0}}
fn reported_tokens(usage:&Value)->Option<(i64,i64)>{
 let read=|names:[&str;2]|names.iter().find_map(|k|usage[*k].as_i64()).unwrap_or(0).clamp(0,100_000_000);
 let input=read(["prompt_tokens","input_tokens"]);let output=read(["completion_tokens","output_tokens"]);
 // Some providers count reasoning only in the total.
 let output=output.max(read(["total_tokens","total_tokens"])-input);
 (input+output>0).then_some((input,output))
}

// Holiday rewards use fixed UTC-3 dates and an atomic per-account claim.
const HOLIDAY_START:i64=1798254000; // 26 Dec 2026 00:00 Argentina
const HOLIDAY_END:i64=1798858800; // 2 Jan 2027 00:00 Argentina
const HOLIDAY_PREMIUM_DAYS:i64=3;
async fn holiday(State(p):State<Arc<Platform>>,h:HeaderMap)->Result<Json<Value>>{
 let uid=user(&p,&h).await?; let claims:Vec<i64>=sqlx::query_scalar("SELECT day FROM vertice_v2.holiday_claims WHERE user_id=$1").bind(uid).fetch_all(&p.db).await.map_err(db_err)?;
 Ok(Json(json!({"now":now(),"start":HOLIDAY_START,"end":HOLIDAY_END,"claims":claims})))
}
async fn holiday_claim(State(p):State<Arc<Platform>>,h:HeaderMap,Path(day):Path<i64>)->Result<Json<Value>>{
 let uid=user(&p,&h).await?;Ok(Json(claim_holiday(&p.db,&uid,day,now()).await?))
}
async fn claim_holiday(db:&PgPool,uid:&str,day:i64,t:i64)->Result<Value>{
 if !(1..=7).contains(&day)||t<HOLIDAY_START+(day-1)*DAY||t>=HOLIDAY_END{return Err(err(400,"unavailable","Reward is not available."))}
 let mut tx=db.begin().await.map_err(db_err)?;
 let inserted=sqlx::query("INSERT INTO vertice_v2.holiday_claims(user_id,day) VALUES($1,$2) ON CONFLICT DO NOTHING").bind(uid).bind(day).execute(&mut *tx).await.map_err(db_err)?.rows_affected();
 if inserted==0{return Err(err(409,"claimed","Reward already claimed."))}
 let reward=if day==7{let until=grant_premium(&mut tx,uid,HOLIDAY_PREMIUM_DAYS*DAY,t).await?;json!({"premium_days":HOLIDAY_PREMIUM_DAYS,"premium_until":until})}
 else{let amount=day*25;sqlx::query("INSERT INTO vertice_v2.bonus VALUES($1,$2,$3,$4,'holiday')").bind(id()).bind(uid).bind(amount).bind(t+30*DAY).execute(&mut *tx).await.map_err(db_err)?;json!({"credits":amount})};
 tx.commit().await.map_err(db_err)?;Ok(reward)
}
// Adds free time after the current expiry, or from now when Premium is inactive.
// Balances and the credit cycle restart only when Premium was inactive.
async fn grant_premium(tx:&mut Transaction<'_,Postgres>,uid:&str,seconds:i64,t:i64)->Result<i64>{
 sqlx::query_scalar("UPDATE vertice_v2.users SET daily=CASE WHEN premium_until<=$2 THEN 10000 ELSE daily END,bank=CASE WHEN premium_until<=$2 THEN 0 ELSE bank END,cycle_at=CASE WHEN premium_until<=$2 AND cycle_at>0 THEN $2 ELSE cycle_at END,premium_until=GREATEST(premium_until,$2)+$3 WHERE id=$1 RETURNING premium_until").bind(uid).bind(t).bind(seconds).fetch_one(&mut **tx).await.map_err(db_err)
}
// Adds only the newly paid time, so free days already granted survive each renewal.
// paid_until makes repeated events for one billing period add nothing; the one-month
// floor keeps a gap between subscriptions from counting as paid time.
async fn apply_payment(tx:&mut Transaction<'_,Postgres>,uid:&str,paid:i64,t:i64)->Result<()>{
 sqlx::query("UPDATE vertice_v2.users SET daily=CASE WHEN premium_until<=$3 THEN 10000 ELSE daily END,bank=CASE WHEN premium_until<=$3 THEN 0 ELSE bank END,cycle_at=CASE WHEN premium_until<=$3 AND cycle_at>0 THEN $3 ELSE cycle_at END,premium_until=GREATEST($2,premium_until+GREATEST(0,$2-GREATEST(paid_until,extract(epoch FROM (to_timestamp($2) AT TIME ZONE 'UTC')-interval '1 month')::bigint))),paid_until=GREATEST(paid_until,$2) WHERE id=$1").bind(uid).bind(paid).bind(t).execute(&mut **tx).await.map_err(db_err)?;Ok(())
}

fn cookie(headers:&HeaderMap, key:&str)->Option<String>{
 headers.get(header::COOKIE)?.to_str().ok()?.split(';').find_map(|x|{let (k,v)=x.trim().split_once('=')?;(k==key).then(||v.to_string())})
}
fn secure(p:&Platform)->&str {if p.origin.starts_with("https://"){ "; Secure" }else{""}}
fn session_cookie(p:&Platform,t:&str,age:i64)->String{format!("vrt_session={t}; Path=/; HttpOnly; SameSite=Lax; Max-Age={age}{}",secure(p))}
fn csrf(p:&Platform,h:&HeaderMap)->Result<()> {
 if h.get("x-vertice-request").and_then(|v|v.to_str().ok())!=Some("1"){return Err(forbidden())}
 if let Some(o)=h.get(header::ORIGIN){if o.to_str().ok()!=Some(p.origin.as_str()){return Err(forbidden())}}
 Ok(())
}
async fn user(p:&Platform,h:&HeaderMap)->Result<String>{
 let t=cookie(h,"vrt_session").ok_or_else(unauthorized)?;
 sqlx::query_scalar::<_,String>("SELECT u.id FROM vertice_v2.sessions s JOIN vertice_v2.users u ON u.id=s.user_id WHERE s.hash=$1 AND s.expires_at>$2 AND NOT u.blocked")
 .bind(hash(&t)).bind(now()).fetch_optional(&p.db).await.map_err(db_err)?.ok_or_else(unauthorized)
}
// Accept proxy metadata only when the deployment explicitly trusts its ingress.
fn access_location(h:&HeaderMap)->(String,String,String){
 if std::env::var("VERTICE_TRUST_PROXY_HEADERS").ok().as_deref()!=Some("true"){return (String::new(),String::new(),String::new())}
 let ip=h.get("x-forwarded-for").and_then(|v|v.to_str().ok()).and_then(|v|v.split(',').last()).and_then(|v|v.trim().parse::<std::net::IpAddr>().ok()).map(|v|v.to_string()).unwrap_or_default();
 let cf=h.contains_key("cf-ray");
 let code=|key:&str|->String{if !cf{return String::new()} h.get(key).and_then(|v|v.to_str().ok()).filter(|s|s.len()==2&&s.bytes().all(|c|c.is_ascii_uppercase())&&*s!="XX"&&*s!="ZZ").unwrap_or("").to_string()};
 (ip,code("cf-ipcountry"),code("cf-region-code"))
}
async fn session(p:&Platform,uid:&str,h:&HeaderMap)->Result<Response>{
 let t=token(); sqlx::query("INSERT INTO vertice_v2.sessions VALUES($1,$2,$3)").bind(hash(&t)).bind(uid).bind(now()+7*DAY).execute(&p.db).await.map_err(db_err)?;
 let (ip,country,region)=access_location(h);
 if !ip.is_empty()||!country.is_empty(){
  let _=sqlx::query("INSERT INTO vertice_v2.account_access(user_id,ip,country,region,last_seen) VALUES($1,$2,$3,$4,$5) ON CONFLICT(user_id,ip,country,region) DO UPDATE SET last_seen=EXCLUDED.last_seen,logins=vertice_v2.account_access.logins+1").bind(uid).bind(ip).bind(country).bind(region).bind(now()).execute(&p.db).await;
 }
 let mut r=Json(json!({"ok":true})).into_response();r.headers_mut().insert(header::SET_COOKIE,HeaderValue::from_str(&session_cookie(p,&t,7*DAY)).map_err(|_|bad("Invalid cookie"))?);Ok(r)
}
#[derive(Deserialize)] struct Auth {email:String,password:String,name:Option<String>,referral:Option<String>}
async fn register(State(p):State<Arc<Platform>>,h:HeaderMap,Json(b):Json<Auth>)->Result<Response>{
 csrf(&p,&h)?; let email=b.email.trim().to_lowercase(); let name=b.name.unwrap_or_default().trim().to_string();
 if !safe_mailbox(&email) || name.is_empty() || name.len()>100 || b.password.len()<10 || b.password.len()>256 {return Err(bad("Name, email and password (10–256 characters) required."))}
 let permit=p.auth_queue.clone().try_acquire_owned().map_err(|_|err(503,"busy","Try again shortly."))?;
 let password=tokio::task::spawn_blocking(move||{let _permit=permit;Argon2::default().hash_password(b.password.as_bytes(),&SaltString::generate(&mut OsRng)).map(|x|x.to_string()).map_err(|_|bad("Password hashing failed"))}).await.map_err(|_|unavailable())??;
 let uid=id();
 let result=sqlx::query("INSERT INTO vertice_v2.users(id,email,name,password_hash,referred_by,created_at) VALUES($1,$2,$3,$4,(SELECT id FROM vertice_v2.users WHERE id=$5 AND NOT blocked),$6) ON CONFLICT(email) DO NOTHING")
 .bind(&uid).bind(&email).bind(name).bind(password).bind(b.referral).bind(now()).execute(&p.db).await.map_err(db_err)?;
 if result.rows_affected()==0{return Err(err(409,"account_exists","Account already registered."))}
 // The account remains usable for requesting another link if delivery fails.
 if mail_configured(&p).await{let _=issue_email_token(&p,&uid,&email,"verify").await;}
 session(&p,&uid,&h).await
}
async fn login(State(p):State<Arc<Platform>>,h:HeaderMap,Json(b):Json<Auth>)->Result<Response>{
 csrf(&p,&h)?; if b.password.len()>256||b.email.len()>254{return Err(unauthorized())}
 let email=b.email.trim().to_lowercase();let email_hash=hash(&email);
 let attempts:i32=sqlx::query_scalar("INSERT INTO vertice_v2.login_attempts VALUES($1,1,$2) ON CONFLICT(identity_hash) DO UPDATE SET attempts=CASE WHEN vertice_v2.login_attempts.reset_at<=$3 THEN 1 ELSE LEAST(vertice_v2.login_attempts.attempts+1,100) END, reset_at=CASE WHEN vertice_v2.login_attempts.reset_at<=$3 THEN EXCLUDED.reset_at ELSE vertice_v2.login_attempts.reset_at END RETURNING attempts").bind(&email_hash).bind(now()+900).bind(now()).fetch_one(&p.db).await.map_err(db_err)?;
 if attempts>10{return Err(err(429,"login_protection","Too many login attempts. Try again later."))}
 let row=sqlx::query("SELECT id,password_hash FROM vertice_v2.users WHERE email=$1 AND NOT blocked").bind(b.email.trim().to_lowercase()).fetch_optional(&p.db).await.map_err(db_err)?.ok_or_else(unauthorized)?;
 let uid:String=row.get("id");let saved:Option<String>=row.get("password_hash");let permit=p.auth_queue.clone().try_acquire_owned().map_err(|_|err(503,"busy","Try again shortly."))?;
 let valid=tokio::task::spawn_blocking(move||{let _permit=permit;saved.and_then(|s|PasswordHash::new(&s).ok().map(|v|Argon2::default().verify_password(b.password.as_bytes(),&v).is_ok())).unwrap_or(false)}).await.unwrap_or(false);
 if !valid{return Err(unauthorized())} sqlx::query("DELETE FROM vertice_v2.login_attempts WHERE identity_hash=$1").bind(email_hash).execute(&p.db).await.map_err(db_err)?;session(&p,&uid,&h).await
}
#[derive(Deserialize)] struct ChangePassword {current_password:String,new_password:String}
async fn change_password(State(p):State<Arc<Platform>>,h:HeaderMap,Json(b):Json<ChangePassword>)->Result<Json<Value>>{
 csrf(&p,&h)?;let uid=user(&p,&h).await?;
 if b.current_password.len()>256||b.new_password.len()<10||b.new_password.len()>256{return Err(bad("Password must have 10–256 characters"))}
 let identity=hash(&format!("password-change:{uid}"));
 let attempts:i32=sqlx::query_scalar("INSERT INTO vertice_v2.login_attempts VALUES($1,1,$2) ON CONFLICT(identity_hash) DO UPDATE SET attempts=CASE WHEN vertice_v2.login_attempts.reset_at<=$3 THEN 1 ELSE LEAST(vertice_v2.login_attempts.attempts+1,100) END, reset_at=CASE WHEN vertice_v2.login_attempts.reset_at<=$3 THEN EXCLUDED.reset_at ELSE vertice_v2.login_attempts.reset_at END RETURNING attempts").bind(&identity).bind(now()+900).bind(now()).fetch_one(&p.db).await.map_err(db_err)?;
 if attempts>10{return Err(err(429,"login_protection","Try again later."))}
 let saved:Option<String>=sqlx::query_scalar("SELECT password_hash FROM vertice_v2.users WHERE id=$1").bind(&uid).fetch_one(&p.db).await.map_err(db_err)?;
 let saved=saved.ok_or_else(||bad("Use email recovery to set a password."))?;
 let permit=p.auth_queue.clone().try_acquire_owned().map_err(|_|err(503,"busy","Try again shortly."))?;
 let previous=saved.clone();
 let hashed=tokio::task::spawn_blocking(move||{
  let _permit=permit;
  let parsed=PasswordHash::new(&previous).map_err(|_|unauthorized())?;
  Argon2::default().verify_password(b.current_password.as_bytes(),&parsed).map_err(|_|unauthorized())?;
  Argon2::default().hash_password(b.new_password.as_bytes(),&SaltString::generate(&mut OsRng)).map(|v|v.to_string()).map_err(|_|unavailable())
 }).await.map_err(|_|unavailable())??;
 let mut tx=p.db.begin().await.map_err(db_err)?;
 let n=sqlx::query("UPDATE vertice_v2.users SET password_hash=$2 WHERE id=$1 AND password_hash=$3 AND NOT blocked").bind(&uid).bind(hashed).bind(saved).execute(&mut *tx).await.map_err(db_err)?.rows_affected();
 if n!=1{return Err(unauthorized())}
 let current=cookie(&h,"vrt_session").ok_or_else(unauthorized)?;
 sqlx::query("DELETE FROM vertice_v2.sessions WHERE user_id=$1 AND hash<>$2").bind(&uid).bind(hash(&current)).execute(&mut *tx).await.map_err(db_err)?;
 sqlx::query("DELETE FROM vertice_v2.email_tokens WHERE user_id=$1 AND purpose='reset'").bind(&uid).execute(&mut *tx).await.map_err(db_err)?;
 sqlx::query("DELETE FROM vertice_v2.login_attempts WHERE identity_hash=$1").bind(identity).execute(&mut *tx).await.map_err(db_err)?;
 tx.commit().await.map_err(db_err)?;Ok(Json(json!({"ok":true})))
}
async fn logout(State(p):State<Arc<Platform>>,h:HeaderMap)->Result<Response>{
 csrf(&p,&h)?;if let Some(t)=cookie(&h,"vrt_session"){sqlx::query("DELETE FROM vertice_v2.sessions WHERE hash=$1").bind(hash(&t)).execute(&p.db).await.map_err(db_err)?;}
 let mut r=Json(json!({"ok":true})).into_response();r.headers_mut().insert(header::SET_COOKIE,HeaderValue::from_str(&session_cookie(&p,"",0)).unwrap());Ok(r)
}
#[derive(Debug)] struct Balance {daily:i64,bank:i64,cycle:i64,premium:bool}
async fn refresh(tx:&mut Transaction<'_,Postgres>,uid:&str,start:bool)->Result<Balance>{
 let r=sqlx::query("SELECT daily,bank,cycle_at,premium_until,blocked FROM vertice_v2.users WHERE id=$1 FOR UPDATE").bind(uid).fetch_one(&mut **tx).await.map_err(db_err)?;
 let t=now();let expiry:i64=r.get("premium_until");let premium=expiry>t;let mut daily:i64=r.get("daily");let mut bank:i64=r.get("bank");let mut cycle:i64=r.get("cycle_at");
 let limit=if premium{10000}else{300};
 if !premium{bank=0;daily=daily.min(300);}
 if cycle==0 {daily=limit;if start {cycle=t;}}
 else if t>=cycle+DAY{let elapsed=(t-cycle)/DAY;if premium{bank=bank.saturating_add(daily).saturating_add((elapsed-1).saturating_mul(limit));} daily=limit;cycle+=elapsed*DAY;}
 sqlx::query("UPDATE vertice_v2.users SET daily=$2,bank=$3,cycle_at=$4 WHERE id=$1").bind(uid).bind(daily).bind(bank).bind(cycle).execute(&mut **tx).await.map_err(db_err)?;
 Ok(Balance{daily,bank,cycle,premium})
}
async fn me(State(p):State<Arc<Platform>>,h:HeaderMap)->Result<Json<Value>>{
 let uid=user(&p,&h).await?;let mut tx=p.db.begin().await.map_err(db_err)?;let b=refresh(&mut tx,&uid,false).await?;
 let r=sqlx::query("SELECT name,email,verified,premium_until,google_sub,password_hash,successes,EXISTS(SELECT 1 FROM vertice_v2.owner_activations a WHERE a.user_id=users.id AND a.email=users.email) AS owner_activated FROM vertice_v2.users WHERE id=$1").bind(&uid).fetch_one(&mut *tx).await.map_err(db_err)?;
 let bonus:i64=sqlx::query_scalar("SELECT COALESCE(SUM(balance),0)::bigint FROM vertice_v2.bonus WHERE user_id=$1 AND expires_at>$2").bind(&uid).bind(now()).fetch_one(&mut *tx).await.map_err(db_err)?;
 let count:i64=sqlx::query_scalar("SELECT COUNT(*) FROM vertice_v2.users WHERE referred_by=$1 AND rewarded").bind(&uid).fetch_one(&mut *tx).await.map_err(db_err)?;
 tx.commit().await.map_err(db_err)?;
 let email:String=r.get("email");let verified:bool=r.get("verified");let is_owner=!p.owner.is_empty()&&email==p.owner;let admin=is_owner&&(verified||r.get::<bool,_>("owner_activated"));
 Ok(Json(json!({"id":uid,"name":r.get::<String,_>("name"),"email":email,"verified":verified,"has_password":r.get::<Option<String>,_>("password_hash").is_some(),"admin":admin,"owner_pending":is_owner&&!admin,"premium":b.premium,"premium_until":r.get::<i64,_>("premium_until"),"daily":b.daily,"bank":b.bank,"bonus":bonus,"next_reset":if b.cycle==0{0}else{b.cycle+DAY},"referrals":count,"successes":r.get::<i64,_>("successes"),"paypal_configured":paypal_configured(),"google_configured":google_configured(),"mail_configured":mail_configured(&p).await,"ad_url":if b.premium{None}else{env("VERTICE_ADSTERRA_IFRAME_URL").filter(|u|u.starts_with("https://"))},"interstitial_url":if b.premium{None}else{env("VERTICE_ADSTERRA_INTERSTITIAL_URL").filter(|u|u.starts_with("https://"))}})))
}
#[derive(Deserialize)] struct NewKey {name:String,scopes:Vec<String>}
async fn keys(State(p):State<Arc<Platform>>,h:HeaderMap)->Result<Json<Value>>{
 let uid=user(&p,&h).await?;let rows=sqlx::query("SELECT id,name,suffix,scopes,created_at FROM vertice_v2.keys WHERE user_id=$1 ORDER BY created_at DESC").bind(uid).fetch_all(&p.db).await.map_err(db_err)?;
 Ok(Json(json!(rows.iter().map(|r|json!({"id":r.get::<String,_>("id"),"name":r.get::<String,_>("name"),"suffix":r.get::<String,_>("suffix"),"scopes":r.get::<Vec<String>,_>("scopes"),"created_at":r.get::<i64,_>("created_at")})).collect::<Vec<_>>())))
}
async fn create_key(State(p):State<Arc<Platform>>,h:HeaderMap,Json(b):Json<NewKey>)->Result<Json<Value>>{
 csrf(&p,&h)?;let uid=user(&p,&h).await?;if b.name.trim().is_empty() || b.name.len()>80||b.scopes.is_empty()||b.scopes.iter().any(|s|!CATEGORIES.contains(&s.as_str())){return Err(bad("Invalid key name or scopes"))}
 let mut tx=p.db.begin().await.map_err(db_err)?;let balance=refresh(&mut tx,&uid,false).await?;
 // Email verification is temporarily optional for API key creation.
 let n:i64=sqlx::query_scalar("SELECT COUNT(*) FROM vertice_v2.keys WHERE user_id=$1").bind(&uid).fetch_one(&mut *tx).await.map_err(db_err)?;
 if n>=if balance.premium{20}else{3}{return Err(err(409,"key_limit","API key limit reached."))}
 let key=format!("vrt_{}",token());let kid=id();let suffix=&key[key.len()-4..];
 sqlx::query("INSERT INTO vertice_v2.keys VALUES($1,$2,$3,$4,$5,$6,$7)").bind(&kid).bind(uid).bind(b.name).bind(hash(&key)).bind(suffix).bind(b.scopes).bind(now()).execute(&mut *tx).await.map_err(db_err)?;tx.commit().await.map_err(db_err)?;
 Ok(Json(json!({"id":kid,"key":key})))
}
async fn revoke_key(State(p):State<Arc<Platform>>,h:HeaderMap,Path(key):Path<String>)->Result<Json<Value>>{
 csrf(&p,&h)?;let uid=user(&p,&h).await?;let count=sqlx::query("DELETE FROM vertice_v2.keys WHERE id=$1 AND user_id=$2").bind(key).bind(uid).execute(&p.db).await.map_err(db_err)?.rows_affected();
 Ok(Json(json!({"revoked":count==1})))
}
#[derive(Serialize,Deserialize)] struct BonusSpend {id:String,amount:i64}
async fn reserve(p:&Platform,uid:&str,e:&Endpoint)->Result<String>{
 let mut tx=p.db.begin().await.map_err(db_err)?;let b=refresh(&mut tx,uid,e.cost>0).await?;
 let daily=b.daily.min(e.cost);let bank=b.bank.min(e.cost-daily);let mut remain=e.cost-daily-bank;let mut bonuses=vec![];
 if remain>0{
 let rows=sqlx::query("SELECT id,balance FROM vertice_v2.bonus WHERE user_id=$1 AND expires_at>$2 AND balance>0 ORDER BY expires_at FOR UPDATE").bind(uid).bind(now()).fetch_all(&mut *tx).await.map_err(db_err)?;
 for r in rows{let bid:String=r.get("id");let take=remain.min(r.get("balance"));sqlx::query("UPDATE vertice_v2.bonus SET balance=balance-$2 WHERE id=$1").bind(&bid).bind(take).execute(&mut *tx).await.map_err(db_err)?;bonuses.push(BonusSpend{id:bid,amount:take});remain-=take;if remain==0{break}}
 }
 if remain>0{return Err(err(429,"insufficient_credits","Not enough credits."))}
 sqlx::query("UPDATE vertice_v2.users SET daily=daily-$2,bank=bank-$3 WHERE id=$1").bind(uid).bind(daily).bind(bank).execute(&mut *tx).await.map_err(db_err)?;
 let rid=id();sqlx::query("INSERT INTO vertice_v2.reservations VALUES($1,$2,$3,$4,$5,$6,$7,$8)").bind(&rid).bind(uid).bind(e.path).bind(b.cycle).bind(daily).bind(bank).bind(json!(bonuses)).bind(now()+15*60).execute(&mut *tx).await.map_err(db_err)?;tx.commit().await.map_err(db_err)?;Ok(rid)
}
async fn settle(p:&Platform,rid:&str,success:bool,status:u16,elapsed_ms:Option<i64>,model:Option<&ModelUse>)->Result<()>{
 let mut tx=p.db.begin().await.map_err(db_err)?;
 // Lock user first in every balance transaction; reservation creation and settlement share ordering.
 let uid:Option<String>=sqlx::query_scalar("SELECT user_id FROM vertice_v2.reservations WHERE id=$1").bind(rid).fetch_optional(&mut *tx).await.map_err(db_err)?;
 let Some(uid)=uid else{return Ok(())};
 let b=refresh(&mut tx,&uid,false).await?;
 let Some(r)=sqlx::query("DELETE FROM vertice_v2.reservations WHERE id=$1 RETURNING *").bind(rid).fetch_optional(&mut *tx).await.map_err(db_err)? else{return Ok(())};
 let endpoint:String=r.get("endpoint");let day:i64=r.get("daily");let bank:i64=r.get("bank");let cycle:i64=r.get("cycle_at");
 if !success {
 let daily_refund=if b.cycle==cycle{day}else{0};let bank_refund=if b.premium{bank+if b.cycle!=cycle{day}else{0}}else{0};
 sqlx::query("UPDATE vertice_v2.users SET daily=LEAST(daily+$2,$4),bank=bank+$3 WHERE id=$1").bind(&uid).bind(daily_refund).bind(bank_refund).bind(if b.premium{10000i64}else{300i64}).execute(&mut *tx).await.map_err(db_err)?;
 let bonuses:Vec<BonusSpend>=serde_json::from_value(r.get("bonuses")).map_err(|_|unavailable())?;
 for x in bonuses{sqlx::query("UPDATE vertice_v2.bonus SET balance=balance+$2 WHERE id=$1 AND expires_at>$3").bind(x.id).bind(x.amount).bind(now()).execute(&mut *tx).await.map_err(db_err)?;}
 sqlx::query("INSERT INTO vertice_v2.errors(endpoint,status,occurred_at) VALUES($1,$2,$3)").bind(&endpoint).bind(status as i32).bind(now()).execute(&mut *tx).await.map_err(db_err)?;
 }else if day+bank>0 || r.get::<Value,_>("bonuses").as_array().is_some_and(|a|!a.is_empty()) {
 let updated=sqlx::query("UPDATE vertice_v2.users SET successes=successes+1 WHERE id=$1 RETURNING referred_by,verified,rewarded,successes").bind(&uid).fetch_one(&mut *tx).await.map_err(db_err)?;
 if updated.get::<bool,_>("verified")&&!updated.get::<bool,_>("rewarded")&&updated.get::<i64,_>("successes")>=3 {
 if let Some(referrer)=updated.get::<Option<String>,_>("referred_by"){
 for (who,amount) in [(&uid,100i64),(&referrer,50i64)] {sqlx::query("INSERT INTO vertice_v2.bonus VALUES($1,$2,$3,$4,'referral')").bind(id()).bind(who).bind(amount).bind(now()+30*DAY).execute(&mut *tx).await.map_err(db_err)?;sqlx::query("INSERT INTO vertice_v2.notifications VALUES($1,$2,$3,$4)").bind(id()).bind(who).bind(format!("Referral: +{amount} credits")).bind(now()).execute(&mut *tx).await.map_err(db_err)?;sqlx::query("INSERT INTO vertice_v2.mail_outbox(id,user_id,subject,body,created_at) VALUES($1,$2,$3,$4,$5)").bind(id()).bind(who).bind("Vértice API · Referral").bind(format!("You received {amount} referral credits, valid for 30 days.")).bind(now()).execute(&mut *tx).await.map_err(db_err)?;}
 sqlx::query("UPDATE vertice_v2.users SET rewarded=true WHERE id=$1").bind(&uid).execute(&mut *tx).await.map_err(db_err)?;
 }}
 }
 let bonus_spent:Vec<BonusSpend>=serde_json::from_value(r.get("bonuses")).map_err(|_|unavailable())?;
 let credits=if success{day+bank+bonus_spent.iter().map(|b|b.amount).sum::<i64>()}else{0};
 let measured=elapsed_ms.filter(|_|success);
 sqlx::query("INSERT INTO vertice_v2.usage_daily(user_id,day,ok,failed,credits,latency_sum_ms,latency_samples) VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT(user_id,day) DO UPDATE SET ok=vertice_v2.usage_daily.ok+EXCLUDED.ok,failed=vertice_v2.usage_daily.failed+EXCLUDED.failed,credits=vertice_v2.usage_daily.credits+EXCLUDED.credits,latency_sum_ms=vertice_v2.usage_daily.latency_sum_ms+EXCLUDED.latency_sum_ms,latency_samples=vertice_v2.usage_daily.latency_samples+EXCLUDED.latency_samples").bind(&uid).bind(now()/DAY*DAY).bind(if success{1i64}else{0}).bind(if success{0i64}else{1}).bind(credits).bind(measured.unwrap_or(0)).bind(if measured.is_some(){1i64}else{0}).execute(&mut *tx).await.map_err(db_err)?;
 if let Some(m)=model.filter(|_|success){
 sqlx::query("INSERT INTO vertice_v2.usage_models(user_id,day,model,requests,input_tokens,output_tokens,estimated) VALUES($1,$2,$3,1,$4,$5,$6) ON CONFLICT(user_id,day,model) DO UPDATE SET requests=vertice_v2.usage_models.requests+1,input_tokens=vertice_v2.usage_models.input_tokens+EXCLUDED.input_tokens,output_tokens=vertice_v2.usage_models.output_tokens+EXCLUDED.output_tokens,estimated=vertice_v2.usage_models.estimated OR EXCLUDED.estimated").bind(&uid).bind(now()/DAY*DAY).bind(&m.model).bind(m.input).bind(m.output).bind(m.estimated).execute(&mut *tx).await.map_err(db_err)?;}
 if success||status>=500 {sqlx::query("INSERT INTO vertice_v2.endpoint_stats VALUES($1,$2,$3,$4,$5) ON CONFLICT(endpoint) DO UPDATE SET ok=vertice_v2.endpoint_stats.ok+EXCLUDED.ok,failed=vertice_v2.endpoint_stats.failed+EXCLUDED.failed,last_status=EXCLUDED.last_status,last_at=EXCLUDED.last_at")
 .bind(endpoint).bind(if success{1i64}else{0}).bind(if success{0i64}else{1}).bind(status as i32).bind(now()).execute(&mut *tx).await.map_err(db_err)?;}
 tx.commit().await.map_err(db_err)?;Ok(())
}
async fn gate(State(p):State<Arc<Platform>>,req:Request,next:Next)->Response{
 async fn run(p:Arc<Platform>,req:Request,next:Next)->Result<Response>{
 let path=req.uri().path().to_string();let mut e=endpoints().into_iter().find(|e|e.path==path&&e.method==req.method().as_str()).ok_or_else(||err(404,"not_found","Endpoint not found."))?;
 let key=req.headers().get(header::AUTHORIZATION).and_then(|v|v.to_str().ok()).and_then(|v|v.strip_prefix("Bearer ")).filter(|v|v.starts_with("vrt_")&&v.len()==68).ok_or_else(unauthorized)?;
 let r=sqlx::query("SELECT k.user_id,k.scopes FROM vertice_v2.keys k JOIN vertice_v2.users u ON u.id=k.user_id WHERE k.hash=$1 AND NOT u.blocked AND (u.premium_until>$2 OR k.id IN (SELECT id FROM vertice_v2.keys WHERE user_id=u.id ORDER BY created_at,id LIMIT 3))").bind(hash(key)).bind(now()).fetch_optional(&p.db).await.map_err(db_err)?.ok_or_else(unauthorized)?;
 if !r.get::<Vec<String>,_>("scopes").iter().any(|x|x==e.category){return Err(forbidden())}
 if !configured(&e){return Err(unavailable())}
 if let Some(r)=sqlx::query("SELECT enabled,cost FROM vertice_v2.endpoint_settings WHERE endpoint=$1").bind(e.path).fetch_optional(&p.db).await.map_err(db_err)?{
 if !r.get::<bool,_>("enabled"){return Err(err(503,"maintenance","Endpoint is in maintenance."))}e.cost=r.get("cost");
 }
 let uid:String=r.get("user_id");
 let permit=tokio::time::timeout(Duration::from_secs(25),p.queue.clone().acquire_owned()).await.map_err(|_|err(503,"queue_busy","Processing queue is busy; retry later."))?.map_err(|_|unavailable())?;
 let (req,mut used)=if e.method=="POST"&&tracks_model(e.path){
 let limit=if e.path.starts_with("/v1/quotum/"){12*1024*1024}else{1024*1024+1024};
 let (parts,body)=req.into_parts();
 let bytes=tokio::time::timeout(Duration::from_secs(180),axum::body::to_bytes(body,limit)).await.map_err(|_|err(408,"timeout","Request timed out."))?.map_err(|_|err(413,"request_too_large","Request body is too large."))?;
 let used=ModelUse::from_request(e.path,&bytes);(Request::from_parts(parts,Body::from(bytes)),used)
 }else{(req,None)};
 let rid=reserve(&p,&uid,&e).await?;
 let started=std::time::Instant::now();
 let mut response=match tokio::time::timeout(Duration::from_secs(180),next.run(req)).await{Ok(r)=>r,Err(_)=>{settle(&p,&rid,false,504,None,None).await?;return Err(err(504,"timeout","Request timed out."))}};
 let status=response.status();let sse=response.headers().get(header::CONTENT_TYPE).and_then(|v|v.to_str().ok()).is_some_and(|v|v.starts_with("text/event-stream"));
 if status.is_success()&&sse{
 let mut stream=std::mem::replace(response.body_mut(),Body::empty()).into_data_stream();let (tx,rx)=tokio::sync::mpsc::channel::<std::result::Result<bytes::Bytes,std::io::Error>>(16);
 tokio::spawn(async move {let _permit=permit;let mut observer=super::dashboard::SseObserver::new();let result=tokio::time::timeout(Duration::from_secs(180),async{
 while let Some(item)=stream.next().await{let chunk=item.map_err(|_|())?;observer.feed(&chunk,||{});tx.send(Ok(chunk)).await.map_err(|_|())?;}Ok::<(),()>(())
 }).await;observer.finish();let ok=matches!(result,Ok(Ok(())))&&observer.outcome()=="ok";if let Some(u)=used.as_mut(){u.measure(observer.usage.as_ref(),observer.output_chars);}let _=settle(&p,&rid,ok,if ok{200}else{502},Some(started.elapsed().as_millis().min(i64::MAX as u128) as i64),used.as_ref()).await;});
 *response.body_mut()=Body::from_stream(tokio_stream::wrappers::ReceiverStream::new(rx));
 }else{
 let elapsed=started.elapsed().as_millis().min(i64::MAX as u128) as i64;
 let is_json=response.headers().get(header::CONTENT_TYPE).and_then(|v|v.to_str().ok()).is_some_and(|v|v.starts_with("application/json"));
 // Only bodies already held in memory have an exact size; proxied streams pass through untouched.
 let sized=axum::body::HttpBody::size_hint(response.body()).exact().is_some_and(|n|n<=8*1024*1024);
 if let Some(u)=used.as_mut().filter(|_|status.is_success()&&is_json&&sized){
 let bytes=axum::body::to_bytes(std::mem::replace(response.body_mut(),Body::empty()),8*1024*1024).await.map_err(|_|unavailable());
 match bytes{
 Ok(bytes)=>{let data:Value=serde_json::from_slice(&bytes).unwrap_or_default();
 let chars=data["choices"].as_array().map(|c|c.iter().map(|c|text_chars(&c["message"])).sum()).unwrap_or(0)+text_chars(&data["output"]);
 u.measure(data.get("usage"),chars);*response.body_mut()=Body::from(bytes);}
 Err(e)=>{settle(&p,&rid,false,502,None,None).await?;return Err(e)}
 }}
 settle(&p,&rid,status.is_success(),status.as_u16(),Some(elapsed),used.as_ref()).await?;drop(permit);}
 Ok(response)
 }
 match run(p,req,next).await{Ok(r)=>r,Err(e)=>e.into_response()}
}
fn env(name:&str)->Option<String>{std::env::var(name).ok().filter(|s|!s.is_empty())}
fn google_configured()->bool {env("GOOGLE_CLIENT_ID").is_some()&&env("GOOGLE_CLIENT_SECRET").is_some()}
async fn google_start(State(p):State<Arc<Platform>>,Query(q):Query<HashMap<String,String>>)->Result<Response>{
 let cid=env("GOOGLE_CLIENT_ID").ok_or_else(unavailable)?; if !google_configured(){return Err(unavailable())}
 let state=token();let verifier=token();let challenge=base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()));
 let mut u=url::Url::parse("https://accounts.google.com/o/oauth2/v2/auth").unwrap();
 u.query_pairs_mut().append_pair("client_id",&cid).append_pair("redirect_uri",&format!("{}/account/google/callback",p.origin)).append_pair("response_type","code").append_pair("scope","openid email profile").append_pair("state",&state).append_pair("code_challenge",&challenge).append_pair("code_challenge_method","S256");
 let referral=q.get("ref").filter(|s|s.len()==36&&uuid::Uuid::parse_str(s).is_ok()).map(String::as_str).unwrap_or("-");
 let mut r=Redirect::to(u.as_str()).into_response();r.headers_mut().append(header::SET_COOKIE,HeaderValue::from_str(&format!("vrt_oauth={state}.{verifier}.{referral}; Path=/account/google; HttpOnly; SameSite=Lax; Max-Age=600{}",secure(&p))).unwrap());Ok(r)
}
async fn google_callback(State(p):State<Arc<Platform>>,h:HeaderMap,Query(q):Query<HashMap<String,String>>)->Result<Response>{
 if q.get("state").is_some_and(|v|v.starts_with("mail_")){return mail_callback(&p,&h,&q).await}
 let c=cookie(&h,"vrt_oauth").ok_or_else(unauthorized)?;let parts:Vec<_>=c.split('.').collect();
 if parts.len()!=3||q.get("state").map(String::as_str)!=Some(parts[0]){return Err(unauthorized())}
 let code=q.get("code").ok_or_else(unauthorized)?;
 let cid=env("GOOGLE_CLIENT_ID").ok_or_else(unavailable)?;let secret=env("GOOGLE_CLIENT_SECRET").ok_or_else(unavailable)?;
 let t=p.http.post("https://oauth2.googleapis.com/token").form(&[("code",code.as_str()),("client_id",&cid),("client_secret",&secret),("redirect_uri",&format!("{}/account/google/callback",p.origin)),("grant_type","authorization_code"),("code_verifier",parts[1])]).send().await.map_err(|_|unavailable())?.error_for_status().map_err(|_|unauthorized())?.json::<Value>().await.map_err(|_|unauthorized())?;
 let access=t["access_token"].as_str().ok_or_else(unauthorized)?;
 let info=p.http.get("https://openidconnect.googleapis.com/v1/userinfo").bearer_auth(access).send().await.map_err(|_|unavailable())?.error_for_status().map_err(|_|unauthorized())?.json::<Value>().await.map_err(|_|unauthorized())?;
 if info["email_verified"]!=true{return Err(unauthorized())}
 let sub=info["sub"].as_str().ok_or_else(unauthorized)?;let email=info["email"].as_str().ok_or_else(unauthorized)?.to_lowercase();let name=info["name"].as_str().unwrap_or("Developer");
 let existing=sqlx::query("SELECT id,blocked FROM vertice_v2.users WHERE google_sub=$1").bind(sub).fetch_optional(&p.db).await.map_err(db_err)?;
 let uid=if let Some(r)=existing{if r.get::<bool,_>("blocked"){return Err(forbidden())}r.get::<String,_>("id")}else{
 let uid=id();let n=sqlx::query("INSERT INTO vertice_v2.users(id,email,name,google_sub,verified,referred_by,created_at) VALUES($1,$2,$3,$4,true,(SELECT id FROM vertice_v2.users WHERE id=$5 AND NOT blocked),$6) ON CONFLICT DO NOTHING").bind(&uid).bind(email).bind(name).bind(sub).bind(parts[2]).bind(now()).execute(&p.db).await.map_err(db_err)?.rows_affected();
 if n==0{return Err(err(409,"account_exists","Account already exists. Use the original sign-in method."))}uid};
 let mut r=session(&p,&uid,&h).await?;*r.status_mut()=StatusCode::SEE_OTHER;r.headers_mut().insert(header::LOCATION,HeaderValue::from_static("/dashboard"));r.headers_mut().append(header::SET_COOKIE,HeaderValue::from_str(&format!("vrt_oauth=; Path=/account/google; HttpOnly; SameSite=Lax; Max-Age=0{}",secure(&p))).unwrap());Ok(r)
}
fn gmail_configured()->bool {
 ["GMAIL_USER","GMAIL_OAUTH_CLIENT_ID","GMAIL_OAUTH_CLIENT_SECRET","GMAIL_OAUTH_REFRESH_TOKEN"]
 .iter().all(|k|env(k).is_some())
}
async fn stored_mail(p:&Platform)->Result<Option<(String,String)>> {
 let row=sqlx::query("SELECT sender,encrypted_refresh FROM vertice_v2.mail_credentials WHERE id=1").fetch_optional(&p.db).await.map_err(db_err)?;
 row.map(|r| {let encrypted:String=r.get("encrypted_refresh");Ok((r.get("sender"),mail_crypt(&encrypted,false)?))}).transpose()
}
fn mail_crypt(value:&str,encrypt:bool)->Result<String>{
 use ring::aead::{Aad,LessSafeKey,Nonce,UnboundKey,AES_256_GCM};
 let secret=env("GOOGLE_CLIENT_SECRET").ok_or_else(unavailable)?;
 let key=Sha256::digest(format!("vertice-mail-storage-v1:{secret}").as_bytes());
 let key=LessSafeKey::new(UnboundKey::new(&AES_256_GCM,&key).map_err(|_|unavailable())?);
 if encrypt {
  let mut nonce=[0u8;12];rand::thread_rng().fill_bytes(&mut nonce);
  let mut data=value.as_bytes().to_vec();
  key.seal_in_place_append_tag(Nonce::assume_unique_for_key(nonce),Aad::empty(),&mut data).map_err(|_|unavailable())?;
  let mut result=nonce.to_vec();result.extend(data);Ok(hex::encode(result))
 } else {
  let data=hex::decode(value).map_err(|_|unavailable())?;if data.len()<28{return Err(unavailable())}
  let nonce:[u8;12]=data[..12].try_into().map_err(|_|unavailable())?;let mut body=data[12..].to_vec();
  let plain=key.open_in_place(Nonce::assume_unique_for_key(nonce),Aad::empty(),&mut body).map_err(|_|unavailable())?;
  String::from_utf8(plain.to_vec()).map_err(|_|unavailable())
 }
}
async fn mail_configured(p:&Platform)->bool {gmail_configured()||stored_mail(p).await.ok().flatten().is_some()||(env("VERTICE_MAIL_URL").is_some()&&env("VERTICE_MAIL_TOKEN").is_some()&&env("VERTICE_MAIL_FROM").is_some())}
async fn mail_status(State(p):State<Arc<Platform>>,h:HeaderMap)->Result<Json<Value>>{
 require_admin(&p,&h).await?;
 let sender=stored_mail(&p).await?.map(|v|v.0).or_else(||if gmail_configured(){env("GMAIL_USER")}else{None});
 Ok(Json(json!({"configured":mail_configured(&p).await,"google_oauth_available":google_configured(),"sender":sender,"expected_sender":env("GMAIL_USER")})))
}
async fn mail_test(State(p):State<Arc<Platform>>,h:HeaderMap)->Result<Json<Value>>{
 csrf(&p,&h)?;let uid=require_admin(&p,&h).await?;
 let email:String=sqlx::query_scalar("SELECT email FROM vertice_v2.users WHERE id=$1").bind(uid).fetch_one(&p.db).await.map_err(db_err)?;
 if !mail_configured(&p).await{return Err(err(503,"mail_not_connected","Conectá Gmail desde Administración antes de probar."))}
 send_mail(&p,&email,"Prueba de Vértice","El envío de correo de Vértice está funcionando.").await?;
 Ok(Json(json!({"ok":true})))
}
async fn mail_connect(State(p):State<Arc<Platform>>,h:HeaderMap)->Result<Response>{
 csrf(&p,&h)?;require_admin(&p,&h).await?;
 let cid=env("GOOGLE_CLIENT_ID").ok_or_else(unavailable)?;if !google_configured(){return Err(unavailable())}
 let state=token();let verifier=token();let challenge=base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()));
 let mut u=url::Url::parse("https://accounts.google.com/o/oauth2/v2/auth").unwrap();
 u.query_pairs_mut().append_pair("client_id",&cid).append_pair("redirect_uri",&format!("{}/account/google/callback",p.origin)).append_pair("response_type","code").append_pair("scope","openid email https://www.googleapis.com/auth/gmail.send").append_pair("access_type","offline").append_pair("prompt","consent").append_pair("state",&format!("mail_{state}")).append_pair("code_challenge",&challenge).append_pair("code_challenge_method","S256");
 let mut r=Json(json!({"url":u.as_str()})).into_response();
 r.headers_mut().append(header::SET_COOKIE,HeaderValue::from_str(&format!("vrt_mail_oauth={state}.{verifier}; Path=/account/google; HttpOnly; SameSite=Lax; Max-Age=600{}",secure(&p))).map_err(|_|unavailable())?);Ok(r)
}
async fn mail_callback(p:&Platform,h:&HeaderMap,q:&HashMap<String,String>)->Result<Response>{
 require_admin(p,h).await?;
 let c=cookie(h,"vrt_mail_oauth").ok_or_else(unauthorized)?;let parts:Vec<_>=c.split('.').collect();
 let state=q.get("state").and_then(|v|v.strip_prefix("mail_")).ok_or_else(unauthorized)?;
 if parts.len()!=2||!bool::from(state.as_bytes().ct_eq(parts[0].as_bytes())){return Err(unauthorized())}
 let code=q.get("code").ok_or_else(unauthorized)?;let cid=env("GOOGLE_CLIENT_ID").ok_or_else(unavailable)?;let secret=env("GOOGLE_CLIENT_SECRET").ok_or_else(unavailable)?;
 let t=p.http.post("https://oauth2.googleapis.com/token").form(&[("code",code.as_str()),("client_id",&cid),("client_secret",&secret),("redirect_uri",&format!("{}/account/google/callback",p.origin)),("grant_type","authorization_code"),("code_verifier",parts[1])]).send().await.map_err(|_|unavailable())?.error_for_status().map_err(|_|unauthorized())?.json::<Value>().await.map_err(|_|unavailable())?;
 if !t["scope"].as_str().unwrap_or("").split_whitespace().any(|s|s=="https://www.googleapis.com/auth/gmail.send"){return Err(forbidden())}
 let access=t["access_token"].as_str().ok_or_else(unauthorized)?;let refresh=t["refresh_token"].as_str().ok_or_else(unavailable)?;
 let info=p.http.get("https://openidconnect.googleapis.com/v1/userinfo").bearer_auth(access).send().await.map_err(|_|unavailable())?.error_for_status().map_err(|_|unauthorized())?.json::<Value>().await.map_err(|_|unauthorized())?;
 if info["email_verified"]!=true{return Err(unauthorized())}
 let sender=info["email"].as_str().ok_or_else(unauthorized)?.to_lowercase();
 if !safe_mailbox(&sender)||env("GMAIL_USER").is_some_and(|v|v.to_lowercase()!=sender){return Err(forbidden())}
 let encrypted=mail_crypt(refresh,true)?;
 sqlx::query("INSERT INTO vertice_v2.mail_credentials VALUES(1,$1,$2,$3) ON CONFLICT(id) DO UPDATE SET sender=EXCLUDED.sender,encrypted_refresh=EXCLUDED.encrypted_refresh,updated_at=EXCLUDED.updated_at").bind(sender).bind(encrypted).bind(now()).execute(&p.db).await.map_err(db_err)?;
 let mut r=Redirect::to("/admin").into_response();
 r.headers_mut().append(header::SET_COOKIE,HeaderValue::from_str(&format!("vrt_mail_oauth=; Path=/account/google; HttpOnly; SameSite=Lax; Max-Age=0{}",secure(p))).map_err(|_|unavailable())?);Ok(r)
}
fn safe_mailbox(s:&str)->bool {
 s.len()<=254 && s.is_ascii() && !s.bytes().any(|b| b<=32 || b==127 || b==b'<' || b==b'>' || b==b',' || b==b';' || b==b':' || b==b'"')
 && s.split('@').count()==2 && s.split('@').all(|v|!v.is_empty()) && s.split('@').nth(1).is_some_and(|v|v.contains('.'))
}
fn gmail_message(from:&str,to:&str,subject:&str,body:&str)->Result<String>{
 use base64::engine::general_purpose::{STANDARD,URL_SAFE_NO_PAD};
 if !safe_mailbox(from)||!safe_mailbox(to)||subject.contains(['\r','\n']){return Err(bad("Invalid email address or subject"))}
 let encoded=STANDARD.encode(body.as_bytes());
 let wrapped=encoded.as_bytes().chunks(76).map(|x|std::str::from_utf8(x).unwrap_or_default()).collect::<Vec<_>>().join("\r\n");
 let subject=STANDARD.encode(subject.as_bytes());
 let raw=format!("From: Vertice API <{from}>\r\nTo: {to}\r\nSubject: =?UTF-8?B?{subject}?=\r\nMIME-Version: 1.0\r\nContent-Type: text/plain; charset=UTF-8\r\nContent-Transfer-Encoding: base64\r\n\r\n{wrapped}\r\n");
 // Header display names must also use ASCII on the wire.
 let raw=raw.replacen("Vértice API", "=?UTF-8?B?VsOp cnRpY2UgQVBJ?=".replace(' ',"").as_str(),1);
 Ok(URL_SAFE_NO_PAD.encode(raw.as_bytes()))
}
async fn gmail_send(p:&Platform,email:&str,subject:&str,body:&str)->Result<()>{
 let (from,client,secret,refresh)=if let Some((sender,refresh))=stored_mail(p).await? {
 (sender,env("GOOGLE_CLIENT_ID").ok_or_else(unavailable)?,env("GOOGLE_CLIENT_SECRET").ok_or_else(unavailable)?,refresh)
 } else {(env("GMAIL_USER").ok_or_else(unavailable)?,env("GMAIL_OAUTH_CLIENT_ID").ok_or_else(unavailable)?,env("GMAIL_OAUTH_CLIENT_SECRET").ok_or_else(unavailable)?,env("GMAIL_OAUTH_REFRESH_TOKEN").ok_or_else(unavailable)?)};
 let raw=gmail_message(&from,email,subject,body)?;
 let response=p.http.post("https://oauth2.googleapis.com/token")
 .form(&[("grant_type","refresh_token"),("client_id",client.as_str()),("client_secret",secret.as_str()),("refresh_token",refresh.as_str())])
 .send().await.map_err(|_|unavailable())?.error_for_status().map_err(|_|unavailable())?
 .json::<Value>().await.map_err(|_|unavailable())?;
 let access=response["access_token"].as_str().ok_or_else(unavailable)?;
 p.http.post("https://gmail.googleapis.com/gmail/v1/users/me/messages/send").bearer_auth(access)
 .json(&json!({"raw":raw})).send().await.map_err(|_|unavailable())?.error_for_status().map_err(|_|unavailable())?;
 Ok(())
}
async fn send_mail(p:&Platform,email:&str,subject:&str,body:&str)->Result<()>{
 if gmail_configured()||stored_mail(p).await?.is_some(){return gmail_send(p,email,subject,body).await}
 let url=env("VERTICE_MAIL_URL").ok_or_else(unavailable)?;let from=env("VERTICE_MAIL_FROM").ok_or_else(unavailable)?;let token=env("VERTICE_MAIL_TOKEN").ok_or_else(unavailable)?;
 p.http.post(url).bearer_auth(token).json(&json!({"from":from,"to":[email],"subject":subject,"text":body})).send().await.map_err(|_|unavailable())?.error_for_status().map_err(|_|unavailable())?;Ok(())
}
async fn deliver_outbox(p:&Platform)->Result<()>{
 let rows=sqlx::query("SELECT o.id,o.subject,o.body,u.email FROM vertice_v2.mail_outbox o JOIN vertice_v2.users u ON u.id=o.user_id WHERE u.verified AND NOT u.blocked AND o.attempts<5 ORDER BY o.created_at LIMIT 10").fetch_all(&p.db).await.map_err(db_err)?;
 for r in rows{let oid:String=r.get("id");if send_mail(p,&r.get::<String,_>("email"),&r.get::<String,_>("subject"),&r.get::<String,_>("body")).await.is_ok(){sqlx::query("DELETE FROM vertice_v2.mail_outbox WHERE id=$1").bind(oid).execute(&p.db).await.map_err(db_err)?;}else{sqlx::query("UPDATE vertice_v2.mail_outbox SET attempts=attempts+1 WHERE id=$1").bind(oid).execute(&p.db).await.map_err(db_err)?;}}
 Ok(())
}
async fn issue_email_token(p:&Platform,uid:&str,email:&str,purpose:&str)->Result<()>{
 if !mail_configured(p).await{return Err(unavailable())}
 let mut tx=p.db.begin().await.map_err(db_err)?;
 sqlx::query("SELECT id FROM vertice_v2.users WHERE id=$1 FOR UPDATE").bind(uid).fetch_one(&mut *tx).await.map_err(db_err)?;
 let recent:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM vertice_v2.email_tokens WHERE user_id=$1 AND purpose=$2 AND expires_at>$3)").bind(uid).bind(purpose).bind(now()+25*60).fetch_one(&mut *tx).await.map_err(db_err)?;
 if recent{return Err(err(429,"email_cooldown","Please wait 5 minutes before requesting another email."))}
 let t=token();sqlx::query("DELETE FROM vertice_v2.email_tokens WHERE user_id=$1 AND purpose=$2").bind(uid).bind(purpose).execute(&mut *tx).await.map_err(db_err)?;
 sqlx::query("INSERT INTO vertice_v2.email_tokens VALUES($1,$2,$3,$4)").bind(hash(&t)).bind(uid).bind(purpose).bind(now()+30*60).execute(&mut *tx).await.map_err(db_err)?;
 tx.commit().await.map_err(db_err)?;
 let page=if purpose=="reset"{"reset-password"}else{"verify-email"};
 let action=if purpose=="reset"{"Restablecé tu contraseña"}else{"Verificá tu correo"};
 let result=send_mail(p,email,"Vértice API", &format!("{action}\n\n{}/{page}#token={t}\n\nEl enlace vence en 30 minutos. Si no lo solicitaste, ignorá este mensaje.",p.origin)).await;
 if result.is_err(){let _=sqlx::query("DELETE FROM vertice_v2.email_tokens WHERE hash=$1").bind(hash(&t)).execute(&p.db).await;}result
}
#[derive(Deserialize)] struct EmailRequest {email:String}
async fn forgot(State(p):State<Arc<Platform>>,h:HeaderMap,Json(b):Json<EmailRequest>)->Result<Json<Value>>{
 csrf(&p,&h)?;if !mail_configured(&p).await{return Err(unavailable())}
 let email=b.email.trim().to_lowercase();if email.len()>254{return Ok(Json(json!({"ok":true})))}
 if let Some(uid)=sqlx::query_scalar::<_,String>("SELECT id FROM vertice_v2.users WHERE email=$1 AND (password_hash IS NOT NULL OR google_sub IS NOT NULL) AND NOT blocked").bind(&email).fetch_optional(&p.db).await.map_err(db_err)?{let _=issue_email_token(&p,&uid,&email,"reset").await;}
 Ok(Json(json!({"ok":true})))
}
async fn request_verify(State(p):State<Arc<Platform>>,h:HeaderMap)->Result<Json<Value>>{
 csrf(&p,&h)?;let uid=user(&p,&h).await?;let r=sqlx::query("SELECT email FROM vertice_v2.users WHERE id=$1").bind(&uid).fetch_one(&p.db).await.map_err(db_err)?;
 issue_email_token(&p,&uid,&r.get::<String,_>("email"),"verify").await?;
 Ok(Json(json!({"ok":true})))
}
#[derive(Deserialize)] struct EmailToken {token:String,password:Option<String>}
async fn confirm_email(State(p):State<Arc<Platform>>,h:HeaderMap,Json(b):Json<EmailToken>)->Result<Json<Value>> {
 csrf(&p,&h)?;if b.token.len()!=64{return Err(unauthorized())}
 let hd=hash(&b.token);let mut tx=p.db.begin().await.map_err(db_err)?;
 let row=sqlx::query("DELETE FROM vertice_v2.email_tokens WHERE hash=$1 AND expires_at>$2 RETURNING user_id,purpose").bind(&hd).bind(now()).fetch_optional(&mut *tx).await.map_err(db_err)?.ok_or_else(unauthorized)?;
 let uid:String=row.get("user_id");let purpose:String=row.get("purpose");
 if purpose=="reset"{
 let password=b.password.filter(|v|v.len()>=10&&v.len()<=256).ok_or_else(||bad("Password must have 10–256 characters"))?;
 let permit=p.auth_queue.clone().try_acquire_owned().map_err(|_|err(503,"busy","Try again shortly."))?;
 let hashed=tokio::task::spawn_blocking(move||{let _permit=permit;Argon2::default().hash_password(password.as_bytes(),&SaltString::generate(&mut OsRng)).map(|x|x.to_string()).map_err(|_|unavailable())}).await.map_err(|_|unavailable())??;
 sqlx::query("UPDATE vertice_v2.users SET password_hash=$2,verified=true WHERE id=$1 AND NOT blocked").bind(&uid).bind(hashed).execute(&mut *tx).await.map_err(db_err)?;
 sqlx::query("DELETE FROM vertice_v2.sessions WHERE user_id=$1").bind(&uid).execute(&mut *tx).await.map_err(db_err)?;
 }else if purpose=="verify"{sqlx::query("UPDATE vertice_v2.users SET verified=true WHERE id=$1 AND NOT blocked").bind(&uid).execute(&mut *tx).await.map_err(db_err)?;}else{return Err(unauthorized())}
 tx.commit().await.map_err(db_err)?;Ok(Json(json!({"ok":true})))
}
fn paypal_configured()->bool {["PAYPAL_CLIENT_ID","PAYPAL_CLIENT_SECRET","PAYPAL_PLAN_ID","PAYPAL_WEBHOOK_ID"].iter().all(|k|env(k).is_some())}
fn paypal_base()->&'static str {if std::env::var("PAYPAL_MODE").as_deref()==Ok("live"){"https://api-m.paypal.com"}else{"https://api-m.sandbox.paypal.com"}}
async fn paypal_token(p:&Platform)->Result<String>{
 let cid=env("PAYPAL_CLIENT_ID").ok_or_else(unavailable)?;let sec=env("PAYPAL_CLIENT_SECRET").ok_or_else(unavailable)?;
 let data=p.http.post(format!("{}/v1/oauth2/token",paypal_base())).basic_auth(cid,Some(sec)).form(&[("grant_type","client_credentials")]).send().await.map_err(|_|unavailable())?.error_for_status().map_err(|_|unavailable())?.json::<Value>().await.map_err(|_|unavailable())?;
 data["access_token"].as_str().map(str::to_string).ok_or_else(unavailable)
}
async fn subscribe(State(p):State<Arc<Platform>>,h:HeaderMap)->Result<Json<Value>>{
 csrf(&p,&h)?;let uid=user(&p,&h).await?;if !paypal_configured(){return Err(unavailable())}
 let pay_token=paypal_token(&p).await?;let plan=env("PAYPAL_PLAN_ID").ok_or_else(unavailable)?;
 // Validate the configured plan before offering checkout.
 let details=p.http.get(format!("{}/v1/billing/plans/{}",paypal_base(),plan)).bearer_auth(&pay_token).send().await.map_err(|_|unavailable())?.error_for_status().map_err(|_|unavailable())?.json::<Value>().await.map_err(|_|unavailable())?;
 let valid=details["billing_cycles"].as_array().is_some_and(|a|a.len()==1&&a[0]["frequency"]["interval_unit"]=="MONTH"&&a[0]["frequency"]["interval_count"]==1&&a[0]["total_cycles"]==0&&a[0]["pricing_scheme"]["fixed_price"]["currency_code"]=="USD"&&a[0]["pricing_scheme"]["fixed_price"]["value"].as_str().and_then(|v|v.parse::<f64>().ok())==Some(2.0));
 if !valid{return Err(err(503,"invalid_plan","PayPal plan must be USD 2/month."))}
 let existing:bool=sqlx::query_scalar("SELECT premium_until>$2 FROM vertice_v2.users WHERE id=$1").bind(&uid).bind(now()).fetch_one(&p.db).await.map_err(db_err)?;
 if existing{return Err(err(409,"already_subscribed","Premium is already active."))}
 let data=p.http.post(format!("{}/v1/billing/subscriptions",paypal_base())).bearer_auth(pay_token).json(&json!({"plan_id":plan,"custom_id":uid,"application_context":{"brand_name":"Vértice API","user_action":"SUBSCRIBE_NOW","return_url":format!("{}/dashboard/billing",p.origin),"cancel_url":format!("{}/dashboard/billing",p.origin)}})).send().await.map_err(|_|unavailable())?.error_for_status().map_err(|_|unavailable())?.json::<Value>().await.map_err(|_|unavailable())?;
 let sid=data["id"].as_str().ok_or_else(unavailable)?;
 let approval=data["links"].as_array().and_then(|a|a.iter().find(|i|i["rel"]=="approve")).and_then(|i|i["href"].as_str()).ok_or_else(unavailable)?;
 sqlx::query("INSERT INTO vertice_v2.paypal_subscriptions VALUES($1,$2) ON CONFLICT DO NOTHING").bind(sid).bind(uid).execute(&p.db).await.map_err(db_err)?;
 Ok(Json(json!({"approval_url":approval})))
}
async fn cancel_subscription(State(p):State<Arc<Platform>>,h:HeaderMap)->Result<Json<Value>>{
 csrf(&p,&h)?;let uid=user(&p,&h).await?;let access=paypal_token(&p).await?;
 let ids=sqlx::query_scalar::<_,String>("SELECT subscription_id FROM vertice_v2.paypal_subscriptions WHERE user_id=$1").bind(&uid).fetch_all(&p.db).await.map_err(db_err)?;
 let mut cancelled=0;
 for sid in ids{let d=p.http.get(format!("{}/v1/billing/subscriptions/{sid}",paypal_base())).bearer_auth(&access).send().await.map_err(|_|unavailable())?.error_for_status().map_err(|_|unavailable())?.json::<Value>().await.map_err(|_|unavailable())?;
 if d["custom_id"].as_str()!=Some(uid.as_str()){return Err(forbidden())}
 if d["status"]=="ACTIVE"||d["status"]=="SUSPENDED"{
 p.http.post(format!("{}/v1/billing/subscriptions/{sid}/cancel",paypal_base())).bearer_auth(&access).json(&json!({"reason":"User cancelled automatic renewal in Vertice API"})).send().await.map_err(|_|unavailable())?.error_for_status().map_err(|_|unavailable())?;cancelled+=1;
 }}
 // Keep premium_until and bank unchanged until the paid period actually ends.
 Ok(Json(json!({"cancelled":cancelled})))
}
async fn paypal_webhook(State(p):State<Arc<Platform>>,h:HeaderMap,Json(event):Json<Value>)->Result<Json<Value>>{
 let access=paypal_token(&p).await?;let wh=env("PAYPAL_WEBHOOK_ID").ok_or_else(unavailable)?;
 let get=|name:&str| h.get(name).and_then(|v|v.to_str().ok()).ok_or_else(unauthorized);
 let verification=p.http.post(format!("{}/v1/notifications/verify-webhook-signature",paypal_base())).bearer_auth(&access).json(&json!({"auth_algo":get("paypal-auth-algo")?,"cert_url":get("paypal-cert-url")?,"transmission_id":get("paypal-transmission-id")?,"transmission_sig":get("paypal-transmission-sig")?,"transmission_time":get("paypal-transmission-time")?,"webhook_id":wh,"webhook_event":event})).send().await.map_err(|_|unavailable())?.error_for_status().map_err(|_|unauthorized())?.json::<Value>().await.map_err(|_|unauthorized())?;
 if verification["verification_status"]!="SUCCESS"{return Err(unauthorized())}
 let kind=event["event_type"].as_str().unwrap_or("");
 if !["PAYMENT.SALE.COMPLETED","BILLING.SUBSCRIPTION.ACTIVATED","BILLING.SUBSCRIPTION.CANCELLED","BILLING.SUBSCRIPTION.SUSPENDED","BILLING.SUBSCRIPTION.EXPIRED"].contains(&kind){return Ok(Json(json!({"ok":true})))}
 let sid=if kind=="PAYMENT.SALE.COMPLETED"{event["resource"]["billing_agreement_id"].as_str()}else{event["resource"]["id"].as_str()};let Some(sid)=sid else{return Err(bad("Missing subscription"))};
 if !sid.starts_with("I-")||!sid.chars().all(|c|c.is_ascii_alphanumeric()||c=='-'){return Err(bad("Invalid subscription"))}
 let uid:Option<String>=sqlx::query_scalar("SELECT user_id FROM vertice_v2.paypal_subscriptions WHERE subscription_id=$1").bind(sid).fetch_optional(&p.db).await.map_err(db_err)?;
 let Some(uid)=uid else{return Ok(Json(json!({"ok":true})))};
 let details=p.http.get(format!("{}/v1/billing/subscriptions/{}",paypal_base(),sid)).bearer_auth(access).send().await.map_err(|_|unavailable())?.error_for_status().map_err(|_|unavailable())?.json::<Value>().await.map_err(|_|unavailable())?;
 let plan=env("PAYPAL_PLAN_ID").ok_or_else(unavailable)?;
 if details["plan_id"].as_str()!=Some(plan.as_str())||details["custom_id"].as_str()!=Some(uid.as_str()){return Err(forbidden())}
 let eid=event["id"].as_str().ok_or_else(||bad("Missing event ID"))?;
 let mut tx=p.db.begin().await.map_err(db_err)?;let n=sqlx::query("INSERT INTO vertice_v2.paypal_events VALUES($1,$2) ON CONFLICT DO NOTHING").bind(eid).bind(now()).execute(&mut *tx).await.map_err(db_err)?.rows_affected();
 if n>0&&details["status"]=="ACTIVE"&&details["billing_info"]["last_payment"]["amount"]["currency_code"]=="USD"&&details["billing_info"]["last_payment"]["amount"]["value"].as_str().and_then(|v|v.parse::<f64>().ok())==Some(2.0) {
 if let Some(next)=details["billing_info"]["next_billing_time"].as_str(){
 let until:i64=sqlx::query_scalar("SELECT extract(epoch FROM ($1::text)::timestamptz)::bigint").bind(next).fetch_one(&mut *tx).await.map_err(db_err)?;
 if until>now()&&until<now()+35*DAY{
 apply_payment(&mut tx,&uid,until,now()).await?;
 }
 }}
 tx.commit().await.map_err(db_err)?;Ok(Json(json!({"ok":true})))
}
async fn notices(State(p):State<Arc<Platform>>,h:HeaderMap)->Result<Json<Value>>{
 let uid=user(&p,&h).await?;let rows=sqlx::query("SELECT message,created_at FROM vertice_v2.notifications WHERE user_id=$1 ORDER BY created_at DESC LIMIT 100").bind(uid).fetch_all(&p.db).await.map_err(db_err)?;
 Ok(Json(json!(rows.iter().map(|r|json!({"message":r.get::<String,_>("message"),"created_at":r.get::<i64,_>("created_at")})).collect::<Vec<_>>())))
}
async fn status(State(p):State<Arc<Platform>>)->Result<Json<Value>>{
 let rows=sqlx::query("SELECT * FROM vertice_v2.endpoint_stats").fetch_all(&p.db).await.map_err(db_err)?;
 let flags=sqlx::query("SELECT endpoint,enabled FROM vertice_v2.endpoint_settings").fetch_all(&p.db).await.map_err(db_err)?;
 Ok(Json(json!(endpoints().iter().map(|e|{
 let r=rows.iter().find(|r|r.get::<String,_>("endpoint")==e.path);
 let state=if flags.iter().any(|r|r.get::<String,_>("endpoint")==e.path&&!r.get::<bool,_>("enabled")){"maintenance"}else if !configured(e){"not_configured"}else{match r{Some(r) if now()-r.get::<i64,_>("last_at")<DAY=>if r.get::<i32,_>("last_status")==200{"operational"}else{"degraded"},_=>"unverified"}};
 json!({"endpoint":e.path,"state":state,"ok":r.map(|r|r.get::<i64,_>("ok")).unwrap_or(0),"failed":r.map(|r|r.get::<i64,_>("failed")).unwrap_or(0),"last_at":r.map(|r|r.get::<i64,_>("last_at"))})
 }).collect::<Vec<_>>())))
}
#[derive(Deserialize)] struct OwnerCode {code:String}
async fn activate_owner(State(p):State<Arc<Platform>>,h:HeaderMap,Json(b):Json<OwnerCode>)->Result<Json<Value>>{
 csrf(&p,&h)?;let uid=user(&p,&h).await?;
 let identity=hash(&format!("owner-activation:{uid}"));
 let attempts:i32=sqlx::query_scalar("INSERT INTO vertice_v2.login_attempts VALUES($1,1,$2) ON CONFLICT(identity_hash) DO UPDATE SET attempts=CASE WHEN vertice_v2.login_attempts.reset_at<=$3 THEN 1 ELSE LEAST(vertice_v2.login_attempts.attempts+1,100) END,reset_at=CASE WHEN vertice_v2.login_attempts.reset_at<=$3 THEN EXCLUDED.reset_at ELSE vertice_v2.login_attempts.reset_at END RETURNING attempts").bind(identity).bind(now()+900).bind(now()).fetch_one(&p.db).await.map_err(db_err)?;
 if attempts>5{return Err(err(429,"activation_locked","Too many activation attempts. Try again later."))}
 let expected=env("VERTICE_OWNER_SETUP_HASH").ok_or_else(forbidden)?;
 let expiry=env("VERTICE_OWNER_SETUP_EXPIRES").and_then(|v|v.parse::<i64>().ok()).unwrap_or(0);
 if now()>=expiry||b.code.len()>128||!bool::from(hash(b.code.trim()).as_bytes().ct_eq(expected.as_bytes())){return Err(forbidden())}
 let mut tx=p.db.begin().await.map_err(db_err)?;
 let email:String=sqlx::query_scalar("SELECT email FROM vertice_v2.users WHERE id=$1 AND NOT blocked FOR UPDATE").bind(&uid).fetch_one(&mut *tx).await.map_err(db_err)?;
 if p.owner.is_empty()||email!=p.owner{return Err(forbidden())}
 let n=sqlx::query("INSERT INTO vertice_v2.owner_activations(user_id,email,code_hash,activated_at) VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING").bind(&uid).bind(&email).bind(expected).bind(now()).execute(&mut *tx).await.map_err(db_err)?.rows_affected();
 if n==0{return Err(err(409,"owner_code_used","Code already used."))}
 if let Some(t)=cookie(&h,"vrt_session"){sqlx::query("DELETE FROM vertice_v2.sessions WHERE user_id=$1 AND hash<>$2").bind(&uid).bind(hash(&t)).execute(&mut *tx).await.map_err(db_err)?;}
 tx.commit().await.map_err(db_err)?;Ok(Json(json!({"ok":true})))
}
async fn require_admin(p:&Platform,h:&HeaderMap)->Result<String>{
 let uid=user(p,h).await?;let allowed:bool=sqlx::query_scalar("SELECT email=$2 AND (verified OR EXISTS(SELECT 1 FROM vertice_v2.owner_activations a WHERE a.user_id=users.id AND a.email=users.email)) FROM vertice_v2.users WHERE id=$1").bind(&uid).bind(&p.owner).fetch_one(&p.db).await.map_err(db_err)?;
 if !allowed||p.owner.is_empty(){return Err(forbidden())} Ok(uid)
}
async fn admin(State(p):State<Arc<Platform>>,h:HeaderMap)->Result<Json<Value>>{
 require_admin(&p,&h).await?;
 let r=sqlx::query("SELECT COUNT(*) accounts,COUNT(*) FILTER(WHERE premium_until>$1) premiums,COALESCE(SUM(bank),0)::bigint accumulated FROM vertice_v2.users").bind(now()).fetch_one(&p.db).await.map_err(db_err)?;
 let errors:i64=sqlx::query_scalar("SELECT COUNT(*) FROM vertice_v2.errors WHERE occurred_at>$1").bind(now()-DAY).fetch_one(&p.db).await.map_err(db_err)?;
 Ok(Json(json!({"accounts":r.get::<i64,_>("accounts"),"premium":r.get::<i64,_>("premiums"),"accumulated":r.get::<i64,_>("accumulated"),"errors_24h":errors,"infrastructure":"Render","queue_available":p.queue.available_permits(),"paypal_configured":paypal_configured(),"google_configured":google_configured()})))
}
// Provider health uses observed completions and the most recent catalog checks.
#[derive(Default)] struct ProviderHealth { ok:usize, failed:usize, pending:usize, checked_at:u64 }
fn health_mark(ok:usize,failed:usize,pending:usize)->&'static str {
 if ok>0 && failed==0 && pending==0 {"ok"} else if ok==0 && failed>0 && pending==0 {"offline"} else {"degraded"}
}
async fn admin_providers(p:&Platform,state:&AppState,h:&HeaderMap)->Result<Json<Value>>{
 require_admin(p,h).await?;
 // Refresh regular provider catalogs concurrently using their existing TTL cache.
 let checks=futures_util::future::join_all(state.config.providers.iter().map(|provider|
  super::load_regular_catalog(&state.client,provider,state.config.catalog_timeout_ms))).await;
 {
  let mut cache=state.dashboard_regular.lock().await;
  for (provider,(status,models,_)) in state.config.providers.iter().zip(checks){
   cache.insert(provider.id.clone(),(status,models));
  }
 }
 let mut health:HashMap<String,ProviderHealth>=HashMap::new();
 {
  let cache=state.dashboard_regular.lock().await;
  let models:Vec<_>=cache.values().flat_map(|(_,ms)|ms.iter().cloned()).collect();
  let snap=state.metrics.snapshot(&models,&std::collections::HashSet::new(),false,&std::collections::HashSet::new());
  for p in &state.config.providers {
   let e=health.entry(p.id.clone()).or_default();
   if !p.enabled {e.failed+=1;continue}
   match cache.get(&p.id){Some((status,_)) if status!="ok"=>e.failed+=1,Some((_,ms)) if ms.is_empty()=>e.pending+=1,None=>e.pending+=1,_=>{}}
  }
  if let Some(rows)=snap["models"].as_array(){for row in rows {
   let Some(provider)=row["provider"].as_str() else {continue};let e=health.entry(provider.to_string()).or_default();
   match row["state"].as_str(){Some("ok")=>e.ok+=1,Some("offline"|"degraded")=>e.failed+=1,_=>e.pending+=1}
  }}
 }
 for p in &state.free_providers{
  let st=p.state.lock().await;let e=health.entry(p.id.clone()).or_default();
  if st.error.is_some(){e.failed+=1;}
  else if st.results.is_empty(){e.pending+=1;}
  for r in st.results.values(){
   e.checked_at=e.checked_at.max(r.checked_at);
   if r.runtime_error.is_some(){e.failed+=1}
   else if r.plain=="ok"&&r.stream=="ok"{e.ok+=1}
   else if r.plain=="not_tested"||st.testing{e.pending+=1}
   else{e.failed+=1}
  }
 }
 let k=state.kado.lock().await;let e=health.entry("kado".into()).or_default();if k.ready{e.ok+=1}else if k.configured&&!k.busy{e.failed+=1}else{e.pending+=1}drop(k);
 let f=state.freepi.lock().await;let e=health.entry("freepi".into()).or_default();if f.ready{e.ok+=1}else if f.configured&&!f.busy{e.failed+=1}else{e.pending+=1}drop(f);
 let v=state.venice.lock().await;let e=health.entry("venice".into()).or_default();if v.status=="ok"{e.ok+=1}else if v.status=="unavailable"||v.status=="error"{e.failed+=1}else{e.pending+=1}drop(v);
 let u=state.puter.lock().await;let e=health.entry("puter".into()).or_default();if u.ready{e.ok+=1}else{e.pending+=1}drop(u);
 let mut rows:Vec<_>=health.into_iter().map(|(name,v)|json!({"name":name,"state":health_mark(v.ok,v.failed,v.pending),"ok":v.ok,"failed":v.failed,"pending":v.pending,"checked_at":v.checked_at})).collect();
 rows.sort_by(|a,b|a["name"].as_str().cmp(&b["name"].as_str()));Ok(Json(json!(rows)))
}
#[derive(Deserialize,Default)] struct AdminSearch { offset:Option<i64>, q:Option<String> }
async fn admin_users(State(p):State<Arc<Platform>>,h:HeaderMap,Query(q):Query<AdminSearch>)->Result<Json<Value>>{
 require_admin(&p,&h).await?;
 let offset=q.offset.unwrap_or(0).clamp(0,1_000_000);
 let search=q.q.unwrap_or_default().chars().take(100).collect::<String>().replace('\\',"\\\\").replace('%',"\\%").replace('_',"\\_");
 let rows=sqlx::query("SELECT u.id,u.email,u.name,u.blocked,u.premium_until,u.verified,u.created_at,u.daily,u.bank,u.successes,a.ip,a.country,a.region,a.last_seen FROM vertice_v2.users u LEFT JOIN LATERAL (SELECT ip,country,region,last_seen FROM vertice_v2.account_access WHERE user_id=u.id ORDER BY last_seen DESC LIMIT 1) a ON true WHERE ($1='' OR u.email ILIKE '%'||$1||'%' OR u.name ILIKE '%'||$1||'%') ORDER BY u.created_at DESC,u.id LIMIT 100 OFFSET $2").bind(search).bind(offset).fetch_all(&p.db).await.map_err(db_err)?;
 Ok(Json(json!(rows.iter().map(|r|json!({"id":r.get::<String,_>("id"),"email":r.get::<String,_>("email"),"name":r.get::<String,_>("name"),"blocked":r.get::<bool,_>("blocked"),"premium":r.get::<i64,_>("premium_until")>now(),"verified":r.get::<bool,_>("verified"),"created_at":r.get::<i64,_>("created_at"),"daily":r.get::<i64,_>("daily"),"bank":r.get::<i64,_>("bank"),"successes":r.get::<i64,_>("successes"),"ip":r.get::<Option<String>,_>("ip"),"country":r.get::<Option<String>,_>("country"),"region":r.get::<Option<String>,_>("region"),"last_seen":r.get::<Option<i64>,_>("last_seen")})).collect::<Vec<_>>())))
}
async fn admin_insights(State(p):State<Arc<Platform>>,h:HeaderMap)->Result<Json<Value>>{
 require_admin(&p,&h).await?;
 let t=now();
 let totals=sqlx::query("SELECT COUNT(*) FILTER(WHERE created_at >= $1) count_week,COUNT(*) FILTER(WHERE created_at >= $2) count_month,COUNT(*) FILTER(WHERE verified) verified,COUNT(*) FILTER(WHERE blocked) blocked,COALESCE(SUM(successes),0)::bigint successes FROM vertice_v2.users").bind(t-7*DAY).bind(t-30*DAY).fetch_one(&p.db).await.map_err(db_err)?;
 let regions=sqlx::query("SELECT country,region,COUNT(DISTINCT user_id) n FROM vertice_v2.account_access WHERE last_seen >= $1 AND country<>'' GROUP BY country,region ORDER BY n DESC LIMIT 50").bind(t-30*DAY).fetch_all(&p.db).await.map_err(db_err)?;
 let accesses=sqlx::query("SELECT a.user_id,u.email,a.ip,a.country,a.region,a.last_seen,a.logins FROM vertice_v2.account_access a JOIN vertice_v2.users u ON u.id=a.user_id ORDER BY a.last_seen DESC LIMIT 100").fetch_all(&p.db).await.map_err(db_err)?;
 let audit=sqlx::query("SELECT actor,target,action,created_at FROM vertice_v2.admin_audit ORDER BY id DESC LIMIT 100").fetch_all(&p.db).await.map_err(db_err)?;
 Ok(Json(json!({"new_7d":totals.get::<i64,_>("count_week"),"new_30d":totals.get::<i64,_>("count_month"),"verified":totals.get::<i64,_>("verified"),"blocked":totals.get::<i64,_>("blocked"),"successful_requests":totals.get::<i64,_>("successes"),
 "regions":regions.iter().map(|r|json!({"country":r.get::<String,_>("country"),"region":r.get::<String,_>("region"),"accounts":r.get::<i64,_>("n")})).collect::<Vec<_>>(),
 "accesses":accesses.iter().map(|r|json!({"email":r.get::<String,_>("email"),"ip":r.get::<String,_>("ip"),"country":r.get::<String,_>("country"),"region":r.get::<String,_>("region"),"last_seen":r.get::<i64,_>("last_seen"),"logins":r.get::<i64,_>("logins")})).collect::<Vec<_>>(),
 "audit":audit.iter().map(|r|json!({"actor":r.get::<String,_>("actor"),"target":r.get::<String,_>("target"),"action":r.get::<String,_>("action"),"created_at":r.get::<i64,_>("created_at")})).collect::<Vec<_>>()})))
}
async fn admin_audit(tx:&mut Transaction<'_,Postgres>,actor:&str,target:&str,action:&str)->Result<()>{
 sqlx::query("INSERT INTO vertice_v2.admin_audit(actor,target,action,created_at) VALUES($1,$2,$3,$4)").bind(actor).bind(target).bind(action).bind(now()).execute(&mut **tx).await.map_err(db_err)?;Ok(())
}
#[derive(Deserialize)] struct AdminAction { id:String, action:String, amount:Option<i64>, message:Option<String> }
async fn admin_action(State(p):State<Arc<Platform>>,h:HeaderMap,Json(b):Json<AdminAction>)->Result<Json<Value>>{
 csrf(&p,&h)?;let actor=require_admin(&p,&h).await?;
 let mut tx=p.db.begin().await.map_err(db_err)?;
 let exists:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM vertice_v2.users WHERE id=$1)").bind(&b.id).fetch_one(&mut *tx).await.map_err(db_err)?;
 if !exists{return Err(bad("Account not found"))}
 match b.action.as_str(){
  "credits"=>{let n=b.amount.filter(|n|(1..=100000).contains(n)).ok_or_else(||bad("Invalid credit amount"))?;
   sqlx::query("INSERT INTO vertice_v2.bonus(id,user_id,balance,expires_at,kind) VALUES($1,$2,$3,$4,'admin')").bind(id()).bind(&b.id).bind(n).bind(now()+30*DAY).execute(&mut *tx).await.map_err(db_err)?;},
  "premium"=>{let n=b.amount.filter(|n|(1..=365).contains(n)).ok_or_else(||bad("Invalid duration"))?;
   grant_premium(&mut tx,&b.id,n*DAY,now()).await?;},
  "revoke_sessions"=>{if actor==b.id{return Err(bad("Cannot revoke your current session"))}
   sqlx::query("DELETE FROM vertice_v2.sessions WHERE user_id=$1").bind(&b.id).execute(&mut *tx).await.map_err(db_err)?;},
  "notify"=>{let msg=b.message.as_deref().map(str::trim).filter(|s|!s.is_empty()&&s.len()<=500).ok_or_else(||bad("Invalid message"))?;
   sqlx::query("INSERT INTO vertice_v2.notifications(id,user_id,message,created_at) VALUES($1,$2,$3,$4)").bind(id()).bind(&b.id).bind(msg).bind(now()).execute(&mut *tx).await.map_err(db_err)?;},
  _=>return Err(bad("Unknown action"))
 }
 admin_audit(&mut tx,&actor,&b.id,&b.action).await?;
 tx.commit().await.map_err(db_err)?;Ok(Json(json!({"ok":true})))
}
#[derive(Deserialize)] struct UserSetting{ id:String, blocked:bool }
async fn admin_user(State(p):State<Arc<Platform>>,h:HeaderMap,Json(b):Json<UserSetting>)->Result<Json<Value>>{
 csrf(&p,&h)?;let actor=require_admin(&p,&h).await?;if actor==b.id{return Err(bad("Cannot block owner"))}
 let mut tx=p.db.begin().await.map_err(db_err)?;
 let n=sqlx::query("UPDATE vertice_v2.users SET blocked=$2 WHERE id=$1").bind(&b.id).bind(b.blocked).execute(&mut *tx).await.map_err(db_err)?.rows_affected();
 if n==0{return Err(bad("Account not found"))}
 if b.blocked{sqlx::query("DELETE FROM vertice_v2.sessions WHERE user_id=$1").bind(&b.id).execute(&mut *tx).await.map_err(db_err)?;}
 admin_audit(&mut tx,&actor,&b.id,if b.blocked{"block"}else{"unblock"}).await?;
 tx.commit().await.map_err(db_err)?;Ok(Json(json!({"ok":true})))
}
#[derive(Deserialize)] struct EndpointSetting{path:String,enabled:bool,cost:i64}
async fn admin_endpoint(State(p):State<Arc<Platform>>,h:HeaderMap,Json(b):Json<EndpointSetting>)->Result<Json<Value>>{
 csrf(&p,&h)?;require_admin(&p,&h).await?;if !(0..=10000).contains(&b.cost)||!endpoints().iter().any(|e|e.path==b.path){return Err(bad("Invalid endpoint configuration"))}
 sqlx::query("INSERT INTO vertice_v2.endpoint_settings VALUES($1,$2,$3) ON CONFLICT(endpoint) DO UPDATE SET enabled=EXCLUDED.enabled,cost=EXCLUDED.cost").bind(b.path).bind(b.enabled).bind(b.cost).execute(&p.db).await.map_err(db_err)?;
 Ok(Json(json!({"ok":true})))
}
fn val<'a>(data:&'a Value,key:&str)->Result<&'a str>{data[key].as_str().filter(|s|s.len()<=400_000).ok_or_else(||bad("Missing or invalid string parameter."))}
fn xml_escape(s:&str)->String{s.replace('&',"&amp;").replace('<',"&lt;").replace('>',"&gt;").replace('"',"&quot;").replace('\'',"&apos;")}
async fn quotum(State(p):State<Arc<Platform>>,req:Request)->Result<Response>{
 let path=req.uri().path().strip_prefix("/v1/quotum/").ok_or_else(||bad("Invalid path"))?.to_string();
 let allowed=["models","images/generations","image/edit","video/generate","audio/music","audio/speech","audio/transcriptions","embeddings","upscale"];
 if !allowed.contains(&path.as_str()){return Err(bad("Invalid Quotum endpoint"))}
 let key=env("QUOTUM_API_KEY").ok_or_else(unavailable)?;
 let base=env("QUOTUM_BASE_URL").unwrap_or_else(||"https://api.quotum.org/v1".into());
 let url=format!("{}/{}",base.trim_end_matches('/'),path);
 let mut upstream=if path=="models"{p.http.get(url)}else{
  let bytes=axum::body::to_bytes(req.into_body(),12*1024*1024).await.map_err(|_|bad("Body too large"))?;
  let mut data:Value=serde_json::from_slice(&bytes).map_err(|_|bad("Invalid JSON"))?;
  if let Some(m)=data.get("model").and_then(Value::as_str){if let Some(raw)=m.strip_prefix("quotum/"){data["model"]=json!(raw);}}
  p.http.post(url).json(&data)
 };
 upstream=upstream.bearer_auth(key);
 let response=upstream.send().await.map_err(|_|err(502,"provider_error","Quotum unavailable"))?;
 let status=response.status();let ct=response.headers().get(header::CONTENT_TYPE).cloned();
 let mut result=Response::new(Body::from_stream(response.bytes_stream()));*result.status_mut()=status;
 if let Some(ct)=ct{result.headers_mut().insert(header::CONTENT_TYPE,ct);}Ok(result)
}
async fn general(State(p):State<Arc<Platform>>,req:Request)->Result<Json<Value>>{
 let path=req.uri().path().to_owned();let data=if req.method()==axum::http::Method::GET {let pairs:HashMap<String,String>=url::form_urlencoded::parse(req.uri().query().unwrap_or("").as_bytes()).into_owned().collect();json!(pairs)}else{let b=axum::body::to_bytes(req.into_body(),if path=="/v1/audio/transcriptions"||path.starts_with("/v1/tools/")||path.starts_with("/v1/media/"){12*1024*1024}else{1024*1024}).await.map_err(|_|bad("Body too large."))?;serde_json::from_slice(&b).map_err(|_|bad("Invalid JSON"))?};
 let e=endpoints().into_iter().find(|e|e.path==path).ok_or_else(||err(404,"not_found","Endpoint not found"))?;
 if path=="/v2/images/generations" {return media_public::image_v2(&p,&data).await.map(Json)}
 if tools_public::enabled(&path)&&e.category!="download"{return tools_public::run(&p,&path,&data).await.map(Json)}
 if let Some(provider)=e.provider{
 if env(provider).is_none() && media_public::builtin(&path) {
  return match path.as_str() {
   "/v1/images/generations"=>media_public::image(&p,&data).await.map(Json),
   "/v1/audio/transcriptions"=>media_public::transcribe(&p,&data).await.map(Json),
   _=>Err(unavailable()),
  }
 }
 if e.category=="download" {
 if data["authorized"]!=true && data["authorized"]!="true"{return Err(bad("Confirm that you own or have authorization to download this content: authorized=true."))}
 let target=url::Url::parse(val(&data,"url")?).map_err(|_|bad("Invalid media URL"))?;
 if target.scheme()!="https"||!target.username().is_empty()||target.password().is_some(){return Err(bad("Use a public HTTPS media URL."))}
 let hosts:&[&str]=match path.as_str(){"/v1/download/drive"=>&["drive.google.com"],"/v1/download/youtube"=>&["youtube.com","youtu.be"],"/v1/download/tiktok"=>&["tiktok.com"],"/v1/download/instagram"=>&["instagram.com"],"/v1/download/facebook"=>&["facebook.com","fb.watch"],"/v1/download/twitter"=>&["x.com","twitter.com"],"/v1/download/pinterest"=>&["pinterest.com","pin.it"],"/v1/download/soundcloud"=>&["soundcloud.com"],"/v1/download/reddit"=>&["reddit.com","redd.it"],"/v1/download/reels"=>&["instagram.com"],
 "/v1/download/vimeo"=>&["vimeo.com"],"/v1/download/twitch"=>&["twitch.tv"],
 "/v1/download/bluesky"=>&["bsky.app"],"/v1/download/threads"=>&["threads.net","threads.com"],
 "/v1/download/tumblr"=>&["tumblr.com"],"/v1/download/dailymotion"=>&["dailymotion.com","dai.ly"],_=>&[]};
 if path!="/v1/download/resolve"&&!target.host_str().is_some_and(|h|hosts.iter().any(|x|h==*x||h.ends_with(&format!(".{x}")))){return Err(bad("URL does not belong to the requested platform."))}
 }
 if tools_public::enabled(&path){return tools_public::run(&p,&path,&data).await.map(Json)}
 if path=="/v1/download/reddit"&&env(provider).is_none(){
 let input=url::Url::parse(val(&data,"url")?).map_err(|_|bad("Invalid Reddit URL"))?;
 let segments:Vec<&str>=input.path_segments().map(|x|x.collect()).unwrap_or_default();
 let file_id=if input.host_str()==Some("redd.it"){segments.first().copied()}else{segments.windows(2).find(|x|x[0]=="comments").map(|x|x[1])}.filter(|x|!x.is_empty()&&x.len()<=16&&x.bytes().all(|b|b.is_ascii_alphanumeric())).ok_or_else(||bad("Use a Reddit post URL."))?;
 let endpoint=format!("https://www.reddit.com/comments/{file_id}.json?raw_json=1&limit=1");
 let response=p.http.get(endpoint).header("User-Agent","VerticeAPI/2.0 (public post metadata)").send().await.map_err(|_|err(502,"provider_error","Reddit is unavailable"))?.error_for_status().map_err(|_|err(502,"provider_error","Reddit rejected the request"))?;
 let mut bytes=Vec::new();let mut stream=response.bytes_stream();while let Some(chunk)=stream.next().await{let chunk=chunk.map_err(|_|unavailable())?;if bytes.len()+chunk.len()>1_000_000{return Err(err(502,"provider_error","Reddit response too large"))}bytes.extend_from_slice(&chunk);}
 let data:Value=serde_json::from_slice(&bytes).map_err(|_|err(502,"provider_error","Invalid Reddit response"))?;
 let post=&data[0]["data"]["children"][0]["data"];
 let candidate=post["secure_media"]["reddit_video"]["fallback_url"].as_str().or_else(||post["media"]["reddit_video"]["fallback_url"].as_str()).or_else(||post["url_overridden_by_dest"].as_str()).ok_or_else(||err(502,"provider_error","No supported media in Reddit post"))?;
 let link=url::Url::parse(candidate).ok().filter(|u|u.scheme()=="https"&&u.username().is_empty()&&u.password().is_none()&&u.host_str().is_some_and(|h|["v.redd.it","i.redd.it"].contains(&h))).ok_or_else(||err(502,"provider_error","No supported Reddit-hosted media"))?;
 return Ok(Json(json!({"platform":"reddit","media_url":link.as_str(),"title":post["title"],"is_video":post["is_video"],"note":"Reddit video links may not include audio."})))
 }
 if path=="/v1/download/drive"{
 let target=url::Url::parse(val(&data,"url")?).map_err(|_|bad("Invalid Drive URL"))?;
 let id=target.path_segments().and_then(|mut v|{while let Some(x)=v.next(){if x=="d"{return v.next().map(str::to_owned)}}None}).or_else(||target.query_pairs().find(|(k,_)|k=="id").map(|(_,v)|v.to_string())).filter(|v|v.len()>=15&&v.len()<=200&&v.bytes().all(|b|b.is_ascii_alphanumeric()||b==b'_'||b==b'-')).ok_or_else(||bad("Invalid Drive file ID"))?;
 let mut url=url::Url::parse("https://drive.google.com/uc").map_err(|_|unavailable())?;url.query_pairs_mut().append_pair("export","download").append_pair("id",&id);
 return Ok(Json(json!({"platform":"drive","file_id":id,"download_url":url.as_str(),"access_verified":false})))
 }
 if path=="/v1/download/tiktok"&&env(provider).is_none(){
 let home=p.http.get("https://ssstik.io/").header("User-Agent","Mozilla/5.0").send().await.map_err(|_|err(502,"provider_error","TikTok provider unavailable"))?.error_for_status().map_err(|_|err(502,"provider_error","TikTok provider rejected request"))?;
 let mut html=Vec::new();let mut stream=home.bytes_stream();while let Some(chunk)=stream.next().await{let chunk=chunk.map_err(|_|unavailable())?;if html.len()+chunk.len()>1_000_000{return Err(err(502,"provider_error","Provider response too large"))}html.extend_from_slice(&chunk)}
 let html=String::from_utf8_lossy(&html);let re=regex::Regex::new(r#"data-tt=["']([^"']+)["']|name=["']tt["']\s+value=["']([^"']+)["']"#).map_err(|_|unavailable())?;
 let token=re.captures(&html).and_then(|c|c.get(1).or_else(||c.get(2))).map(|x|x.as_str()).ok_or_else(||err(502,"provider_error","TikTok provider token unavailable"))?;
 let form=url::form_urlencoded::Serializer::new(String::new()).append_pair("id",val(&data,"url")?).append_pair("locale","en").append_pair("tt",token).finish();
 let response=p.http.post("https://ssstik.io/abc?url=dl").header("User-Agent","Mozilla/5.0").header("Origin","https://ssstik.io").header("Referer","https://ssstik.io/").header("HX-Request","true").header("Content-Type","application/x-www-form-urlencoded").body(form).send().await.map_err(|_|err(502,"provider_error","TikTok provider unavailable"))?.error_for_status().map_err(|_|err(502,"provider_error","TikTok provider rejected request"))?;
 let mut body=Vec::new();let mut stream=response.bytes_stream();while let Some(chunk)=stream.next().await{let chunk=chunk.map_err(|_|unavailable())?;if body.len()+chunk.len()>1_000_000{return Err(err(502,"provider_error","Provider response too large"))}body.extend_from_slice(&chunk)}
 let text=String::from_utf8_lossy(&body).replace("&amp;","&");let re=regex::Regex::new(r#"https://[^\s"'<>]+"#).map_err(|_|unavailable())?;
 let link=re.find_iter(&text).map(|m|m.as_str()).find(|s|url::Url::parse(s).ok().is_some_and(|u|u.host_str().is_some_and(|h|h=="tikcdn.io"||h.ends_with(".tikcdn.io"))&&u.path().starts_with("/ssstik/")&&!u.path().starts_with("/ssstik/m/"))).ok_or_else(||err(502,"provider_error","No video link returned"))?;
 return Ok(Json(json!({"platform":"tiktok","video_url":link,"provider":"ssstik"})))
 }
 let url=env(provider).ok_or_else(unavailable)?;
 let mut r=p.http.post(url).json(&json!({"endpoint":path,"parameters":data}));
 if let Some(k)=env(&format!("{provider}_KEY")){r=r.bearer_auth(k);}
 let r=r.send().await.map_err(|_|unavailable())?.error_for_status().map_err(|_|err(502,"provider_error","Provider rejected the request"))?;
 let mut bytes=Vec::new();let mut stream=r.bytes_stream();while let Some(chunk)=stream.next().await{let chunk=chunk.map_err(|_|unavailable())?;if bytes.len()+chunk.len()>4*1024*1024{return Err(err(502,"provider_error","Provider response too large"))}bytes.extend_from_slice(&chunk);}
 let value:Value=serde_json::from_slice(&bytes).map_err(|_|err(502,"provider_error","Invalid provider response"))?;
 if value.get("error").is_some_and(|v|!v.is_null())||value.get("ok")==Some(&Value::Bool(false))||value.get("success")==Some(&Value::Bool(false)){return Err(err(502,"provider_error","Provider returned an error"))}
 return Ok(Json(value))
 }
 let out=match path.as_str(){
 "/v1/tools/qrcode"=>{let qr=qrcode::QrCode::new(val(&data,"text")?.as_bytes()).map_err(|_|bad("Content is too long for QR code"))?;json!({"svg":qr.render::<qrcode::render::svg::Color>().min_dimensions(256,256).build()})},
 "/v1/canvas/banner"|"/v1/canvas/quote"|"/v1/canvas/welcome"|"/v1/canvas/profile"|"/v1/canvas/thumbnail"|"/v1/canvas/meme"|"/v1/canvas/rankcard"=>{let s=val(&data,"text")?;if s.chars().count()>48{return Err(bad("Maximum 48 characters"))}json!({"svg":format!(r##"<svg xmlns="http://www.w3.org/2000/svg" width="1200" height="630" viewBox="0 0 1200 630"><rect width="1200" height="630" fill="#101010"/><rect x="40" y="40" width="1120" height="550" rx="12" stroke="#555" fill="none"/><text x="600" y="320" fill="white" text-anchor="middle" font-family="sans-serif" font-size="40">{}</text></svg>"##,xml_escape(s))})},
 "/v1/alight-motion/validate"|"/v1/alight-motion/metadata"=>{let xml=val(&data,"xml")?;let doc=roxmltree::Document::parse(xml).map_err(|_|bad("Invalid exported XML; encrypted or proprietary format not supported"))?;let root=doc.root_element();json!({"valid_xml":true,"root":root.tag_name().name(),"element_count":doc.descendants().filter(|n|n.is_element()).count(),"attributes":root.attributes().map(|a|(a.name(),a.value())).collect::<HashMap<_,_>>()})},
 "/v1/search/github"=>{let q=val(&data,"q")?;if q.trim().is_empty()||q.len()>200{return Err(bad("Invalid query"))}let r=p.http.get("https://api.github.com/search/repositories").query(&[("q",q),("per_page","10")]).header("User-Agent","Vertice-API/2.0").send().await.map_err(|_|unavailable())?.error_for_status().map_err(|_|err(502,"provider_error","GitHub unavailable"))?.json::<Value>().await.map_err(|_|unavailable())?;json!({"items":r["items"].as_array().map(|a|a.iter().map(|x|json!({"name":x["full_name"],"url":x["html_url"],"description":x["description"],"stars":x["stargazers_count"]})).collect::<Vec<_>>()).unwrap_or_default()})},
 "/v1/media/audio/info"=>{let b=STANDARD.decode(val(&data,"base64")?).map_err(|_|bad("Invalid base64"))?;if b.len()<12||&b[..4]!=b"RIFF"||&b[8..12]!=b"WAVE"{return Err(bad("Expected WAV file"))}let mut pos=12;let mut format=None;let mut size=None;while pos+8<=b.len(){let n=u32::from_le_bytes(b[pos+4..pos+8].try_into().unwrap()) as usize;let start=pos+8;if n>b.len()-start{return Err(bad("Invalid WAV chunk"))}if &b[pos..pos+4]==b"fmt "&&n>=16{format=Some((u16::from_le_bytes(b[start+2..start+4].try_into().unwrap()),u32::from_le_bytes(b[start+4..start+8].try_into().unwrap()),u32::from_le_bytes(b[start+8..start+12].try_into().unwrap())))}if &b[pos..pos+4]==b"data"{size=Some(n)}pos=start+n+(n%2);}let (channels,rate,byte_rate)=format.ok_or_else(||bad("Missing format"))?;let size=size.ok_or_else(||bad("Missing audio data"))?;if byte_rate==0||channels==0||rate==0{return Err(bad("Invalid WAV format"))}json!({"channels":channels,"sample_rate":rate,"duration_seconds":size as f64/byte_rate as f64,"bytes":b.len()})},
 "/v1/canvas/gradient"=>{let a=val(&data,"first")?;let b=val(&data,"second")?;let valid=|s:&str|s.len()==7&&s.starts_with('#')&&s[1..].chars().all(|c|c.is_ascii_hexdigit());if !valid(a)||!valid(b){return Err(bad("Use #RRGGBB colors"))}json!({"svg":format!(r##"<svg xmlns="http://www.w3.org/2000/svg" width="1200" height="630"><defs><linearGradient id="g"><stop offset="0" stop-color="{a}"/><stop offset="1" stop-color="{b}"/></linearGradient></defs><rect width="100%" height="100%" fill="url(#g)"/></svg>"##)})},
 "/v1/dev/github/repository"=>{let owner=val(&data,"owner")?;let repo=val(&data,"repo")?;let valid=|v:&str|!v.is_empty()&&v.len()<=100&&v.chars().all(|c|c.is_ascii_alphanumeric()||matches!(c,'-'|'_'|'.'));if !valid(owner)||!valid(repo)||matches!(owner,"."|"..")||matches!(repo,"."|".."){return Err(bad("Invalid repository name"))}let r=p.http.get(format!("https://api.github.com/repos/{owner}/{repo}")).header("User-Agent","Vertice-API/2.0").send().await.map_err(|_|unavailable())?.error_for_status().map_err(|_|err(502,"provider_error","Repository unavailable"))?.json::<Value>().await.map_err(|_|unavailable())?;json!({"name":r["full_name"],"url":r["html_url"],"description":r["description"],"stars":r["stargazers_count"],"language":r["language"],"license":r["license"]["spdx_id"]})},
 "/v1/dev/npm/package"=>{let name=val(&data,"name")?;if name.is_empty()||name.len()>214||!name.chars().all(|c|c.is_ascii_alphanumeric()||matches!(c,'@'|'/'|'-'|'_'|'.'))||name.contains(".."){return Err(bad("Invalid package name"))}let encoded:String=url::form_urlencoded::byte_serialize(name.as_bytes()).collect();let r=p.http.get(format!("https://registry.npmjs.org/{encoded}/latest")).send().await.map_err(|_|unavailable())?.error_for_status().map_err(|_|err(502,"provider_error","Package unavailable"))?.json::<Value>().await.map_err(|_|unavailable())?;json!({"name":r["name"],"version":r["version"],"description":r["description"],"license":r["license"],"homepage":r["homepage"]})},
 "/v1/random/joke"|"/v1/random/fact"|"/v1/random/quote"=>{use rand::seq::SliceRandom;let items:&[&str]=match path.as_str(){"/v1/random/joke"=>&["Byte tried to debug his lunch. It was already in production.","My API never lies. It just returns 500 when asked difficult questions.","The cache remembered everything except why we needed it."],"/v1/random/fact"=>&["HTTP 204 indicates that a successful response has no content.","SHA-256 produces a 256-bit digest.","JSON supports arrays and objects as well as primitive values."],_=>&["Build a small thing that works, then make it bigger.","A reliable API is a promise kept.","Good code lets the next developer breathe."]};json!({"text":items.choose(&mut rand::thread_rng()).unwrap()})},
 "/v1/random/uuid"=>json!({"uuid":id()}),
 "/v1/random/number"=>{let max=data["max"].as_str().unwrap_or("100").parse::<u64>().map_err(|_|bad("Invalid max"))?;if max==0||max>1_000_000_000{return Err(bad("max must be 1–1000000000"))}use rand::Rng;json!({"number":rand::thread_rng().gen_range(0..=max)})},
 "/v1/dev/json/format"|"/v1/dev/json/validate"=>{let v:Value=serde_json::from_str(val(&data,"text")?).map_err(|_|bad("Invalid JSON"))?;json!({"valid":true,"formatted":serde_json::to_string_pretty(&v).unwrap_or_default()})},
 "/v1/dev/base64/encode"=>json!({"output":STANDARD.encode(val(&data,"text")?)}),
 "/v1/dev/base64/decode"=>{let b=STANDARD.decode(val(&data,"text")?).map_err(|_|bad("Invalid base64"))?;json!({"output":String::from_utf8(b).map_err(|_|bad("Not UTF-8 text"))?})},
 "/v1/dev/hash"=>json!({"sha256":hash(val(&data,"text")?)}),
 "/v1/dev/regex/test"=>{let pattern=val(&data,"pattern")?;if pattern.len()>1024{return Err(bad("Pattern too long"))}let r=regex::RegexBuilder::new(pattern).size_limit(1<<20).build().map_err(|_|bad("Invalid regex"))?;json!({"match":r.is_match(val(&data,"text")?)})},
 _=>return Err(err(404,"not_found","Endpoint not found"))
 };Ok(Json(out))
}
async fn opencode(State(p):State<Arc<Platform>>)->Json<Value>{
 Json(json!({"$schema":"https://opencode.ai/config.json","provider":{"vertice":{"name":"Vértice","npm":"@ai-sdk/openai-compatible","options":{"baseURL":format!("{}/v1",p.origin),"apiKey":"{env:VERTICE_API_KEY}"},"models":{}}}}))
}
async fn page()->Response{let mut r=axum::response::Html(include_str!("../public/v2/index.html")).into_response();r.headers_mut().insert(header::CACHE_CONTROL,HeaderValue::from_static("no-store"));r}
async fn font_css()->Response{([(header::CONTENT_TYPE,"text/css; charset=utf-8"),(header::CACHE_CONTROL,"public, max-age=86400")],include_str!("../public/v2/font.css")).into_response()}
async fn css()->Response{([(header::CONTENT_TYPE,"text/css; charset=utf-8"),(header::CACHE_CONTROL,"public, max-age=3600")],include_str!("../public/v2/app.css")).into_response()}
async fn js()->Response{([(header::CONTENT_TYPE,"text/javascript; charset=utf-8"),(header::CACHE_CONTROL,"public, max-age=3600")],include_str!("../public/v2/app.js")).into_response()}
async fn private_admin_cache(req:Request,next:Next)->Response{
 let private=req.uri().path().starts_with("/account/admin") || req.uri().path()=="/models/test";
 let mut response=next.run(req).await;
 if private{response.headers_mut().insert(header::CACHE_CONTROL,HeaderValue::from_static("private, no-store"));response.headers_mut().insert(header::VARY,HeaderValue::from_static("Cookie"));}
 response
}
pub fn router(p:Arc<Platform>)->Router<Arc<AppState>>{
 let mut generic=Router::new();
 for e in endpoints().into_iter().filter(|e|!["/v1/models","/v1/chat/completions","/v1/audio/speech","/v1/audio/transcriptions"].contains(&e.path)){generic=if e.path.starts_with("/v1/quotum/"){if e.method=="GET"{generic.route(e.path,get(quotum))}else{generic.route(e.path,post(quotum))}}else if e.method=="GET"{generic.route(e.path,get(general))}else{generic.route(e.path,post(general))};}
 let api=Router::<Arc<AppState>>::new().route("/v1/models",get(super::models_endpoint)).route("/v1/chat/completions",post(super::chat_completions_endpoint)).merge(Router::new().route("/v1/audio/speech",post(media_public::speech)).route("/v1/audio/transcriptions",post(media_public::transcription).layer(axum::extract::DefaultBodyLimit::max(12*1024*1024))).with_state::<Arc<AppState>>(p.clone())).merge(generic.with_state::<Arc<AppState>>(p.clone())).route_layer(middleware::from_fn_with_state(p.clone(),gate));
 let admin_platform=p.clone();
 let test_get=p.clone();
 let test_post=p.clone();
 let mut pages=Router::new();
 for route in ["/","/home","/docs","/apis","/models","/pricing","/status","/changelog","/terms","/privacy","/login","/register","/forgot-password","/reset-password","/verify-email","/dashboard","/playground","/dashboard/{*page}","/admin","/admin/{*page}"]{pages=pages.route(route,get(page));}
 pages=pages.route("/v2/font.css",get(font_css)).route("/v2/app.css",get(css)).route("/v2/app.js",get(js)).route("/opencode.json",get(opencode)).route("/catalog",get(catalog)).route("/catalog/status",get(status)).route("/account/register",post(register)).route("/account/login",post(login)).route("/account/logout",post(logout)).route("/account/password",post(change_password)).route("/account/admin/mail/status",get(mail_status)).route("/account/admin/mail/test",post(mail_test)).route("/account/admin/mail/connect",post(mail_connect)).route("/account/forgot",post(forgot)).route("/account/request-verification",post(request_verify)).route("/account/confirm-email",post(confirm_email)).route("/account/google",get(google_start)).route("/account/google/callback",get(google_callback)).route("/account/me",get(me)).route("/account/usage",get(usage)).route("/account/holiday",get(holiday)).route("/account/holiday/{day}",post(holiday_claim)).route("/account/owner/activate",post(activate_owner)).route("/account/keys",get(keys).post(create_key)).route("/account/keys/{key}",delete(revoke_key)).route("/account/notifications",get(notices)).route("/account/subscribe",post(subscribe)).route("/account/cancel-subscription",post(cancel_subscription)).route("/account/admin",get(admin)).route("/account/admin/users",get(admin_users).post(admin_user)).route("/account/admin/insights",get(admin_insights)).route("/account/admin/actions",post(admin_action)).route("/account/admin/endpoints",post(admin_endpoint)).route("/webhooks/paypal",post(paypal_webhook));
 api.merge(pages.with_state::<Arc<AppState>>(p))
 .route("/account/admin/providers",get(move |State(state):State<Arc<AppState>>,h:HeaderMap|{let p=admin_platform.clone();async move{admin_providers(&p,&state,&h).await}}))
 .route("/models/test",get(move |State(state):State<Arc<AppState>>,h:HeaderMap|{let p=test_get.clone();async move{model_test_access(p,state,h,false).await}})
  .post(move |State(state):State<Arc<AppState>>,h:HeaderMap|{let p=test_post.clone();async move{model_test_access(p,state,h,true).await}}))
 .route("/catalog/models",get(public_models)).layer(middleware::from_fn(private_admin_cache))
}
#[cfg(test)]
mod tests {
 use super::*;
 #[test] fn provider_health_uses_observations(){
  assert_eq!(health_mark(2,0,0),"ok");assert_eq!(health_mark(0,2,0),"offline");
  assert_eq!(health_mark(1,1,0),"degraded");assert_eq!(health_mark(0,0,1),"degraded");
 }
 #[test] fn model_usage_prefers_reported_tokens(){
  let body=json!({"model":"provider/GPT-6-Luna:free","messages":[{"role":"user","content":[{"type":"text","text":"12345678"},{"type":"image_url","image_url":{"url":"data:image/png;base64,AAAA"}}]}]}).to_string();
  let mut u=ModelUse::from_request("/v1/chat/completions",body.as_bytes()).unwrap();
  assert_eq!((u.model.as_str(),u.input),("gpt-6-luna",2));
  u.measure(None,9);assert_eq!((u.input,u.output,u.estimated),(2,3,true));
  u.measure(Some(&json!({"prompt_tokens":10,"completion_tokens":5,"total_tokens":18})),9);
  assert_eq!((u.input,u.output,u.estimated),(10,8,false));
  assert!(ModelUse::from_request("/v1/chat/completions",b"{}").is_none());
  assert!(reported_tokens(&json!({"prompt_tokens":0})).is_none());
 }
 #[test] fn stream_usage_is_read_from_final_event(){
  let mut o=super::super::dashboard::SseObserver::new();
  o.feed(b"data: {\"choices\":[{\"delta\":{\"content\":\"hola\"}}]}\n\ndata: {\"choices\":[],\"usage\":{\"prompt_tokens\":7,\"completion_tokens\":2}}\n\ndata: [DONE]\n\n",||{});
  assert_eq!(o.output_chars,4);assert_eq!(reported_tokens(o.usage.as_ref().unwrap()),Some((7,2)));
 }
 #[test] fn registry_is_unique(){let es=endpoints();let mut paths=std::collections::HashSet::new();for e in es{assert!(paths.insert((e.method,e.path)));assert!(CATEGORIES.contains(&e.category));assert!(e.cost>=0);}assert!(CATEGORIES.iter().all(|c|endpoints().iter().any(|e|e.category==*c)));}
 #[test] fn gmail_mime_is_safe(){
  use base64::engine::general_purpose::URL_SAFE_NO_PAD;
  use base64::Engine;
  let raw=gmail_message("sender@gmail.com","recipient@example.com","Vértice API","Hola mundo").ok().unwrap();
  let mime=String::from_utf8(URL_SAFE_NO_PAD.decode(raw).unwrap()).unwrap();
  assert!(mime.contains("To: recipient@example.com\r\n"));
  assert!(mime.contains("SG9sYSBtdW5kbw=="));
  assert!(gmail_message("sender@gmail.com","x@example.com\r\nBcc: bad@example.com","test","body").is_err());
  assert!(gmail_message("sender@gmail.com","x@example.com","test\r\nBcc: bad","body").is_err());
 }
 #[test] fn tokens_and_encoding(){assert_eq!(token().len(),64);assert_ne!(token(),token());assert_eq!(hash("abc"),"ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");assert_eq!(xml_escape("<&>"),"&lt;&amp;&gt;");}
 // Needs a disposable PostgreSQL database; never point it at production.
 async fn test_db()->PgPool{
  let url=std::env::var("VERTICE_TEST_DATABASE_URL").expect("VERTICE_TEST_DATABASE_URL");
  let db=PgPoolOptions::new().max_connections(10).connect(&url).await.unwrap();
  let mut lock=db.begin().await.unwrap();
  sqlx::query("SELECT pg_advisory_xact_lock(7)").execute(&mut *lock).await.unwrap();
  sqlx::raw_sql(include_str!("platform.sql")).execute(&mut *lock).await.unwrap();lock.commit().await.unwrap();db
 }
 async fn test_user(db:&PgPool,premium:i64,paid:i64,daily:i64,bank:i64,cycle:i64)->String{
  let uid=id();sqlx::query("INSERT INTO vertice_v2.users(id,email,name,premium_until,paid_until,daily,bank,cycle_at,created_at) VALUES($1,$1,'Test',$2,$3,$4,$5,$6,0)").bind(&uid).bind(premium).bind(paid).bind(daily).bind(bank).bind(cycle).execute(db).await.unwrap();uid
 }
 async fn state(db:&PgPool,uid:&str)->(i64,i64,i64,i64){
  let r=sqlx::query("SELECT premium_until,daily,bank,cycle_at FROM vertice_v2.users WHERE id=$1").bind(uid).fetch_one(db).await.unwrap();
  (r.get(0),r.get(1),r.get(2),r.get(3))
 }
 async fn pay(db:&PgPool,uid:&str,paid:i64,t:i64)->i64{
  let mut tx=db.begin().await.unwrap();assert!(apply_payment(&mut tx,uid,paid,t).await.is_ok());tx.commit().await.unwrap();state(db,uid).await.0
 }
 const GIFT_DAY:i64=HOLIDAY_START+6*DAY+3600;
 #[tokio::test] #[ignore="needs VERTICE_TEST_DATABASE_URL"] async fn holiday_extends_active_premium_once(){
  let db=test_db().await;let t=GIFT_DAY;let paid=t+20*DAY;
  let uid=test_user(&db,paid,paid,4321,777,t-100).await;
  let claims=futures_util::future::join_all((0..20).map(|_|claim_holiday(&db,&uid,7,t))).await;
  let won:Vec<_>=claims.iter().filter_map(|r|r.as_ref().ok()).collect();
  assert_eq!(won.len(),1);assert_eq!(won[0]["premium_until"],paid+3*DAY);
  assert!(claims.iter().filter_map(|r|r.as_ref().err()).all(|e|e.status==409));
  assert_eq!(state(&db,&uid).await,(paid+3*DAY,4321,777,t-100));
  // Credit gifts are single use too and leave Premium alone.
  assert!(claim_holiday(&db,&uid,1,t).await.is_ok());assert!(claim_holiday(&db,&uid,1,t).await.is_err());
  let credits:i64=sqlx::query_scalar("SELECT SUM(balance)::bigint FROM vertice_v2.bonus WHERE user_id=$1").bind(&uid).fetch_one(&db).await.unwrap();
  assert_eq!((credits,state(&db,&uid).await.0),(25,paid+3*DAY));
 }
 #[tokio::test] #[ignore="needs VERTICE_TEST_DATABASE_URL"] async fn holiday_starts_inactive_premium_cleanly(){
  let db=test_db().await;let t=GIFT_DAY;
  let uid=test_user(&db,t-DAY,t-DAY,12,9000,t-5*DAY).await;
  assert!(claim_holiday(&db,&uid,7,HOLIDAY_START+6*DAY-1).await.is_err());assert!(claim_holiday(&db,&uid,7,HOLIDAY_END).await.is_err());
  assert!(claim_holiday(&db,&uid,7,t).await.is_ok());
  assert_eq!(state(&db,&uid).await,(t+3*DAY,10000,0,t));
 }
 #[tokio::test] #[ignore="needs VERTICE_TEST_DATABASE_URL"] async fn renewals_keep_gifted_days(){
  let db=test_db().await;
  let at=|m:&str|{let m=m.to_string();let db=db.clone();async move{sqlx::query_scalar::<_,i64>("SELECT extract(epoch FROM ($1::text)::timestamptz)::bigint").bind(m).fetch_one(&db).await.unwrap()}};
  let jan=at("2027-01-15T10:00:00Z").await;let feb=at("2027-02-15T10:00:00Z").await;let mar=at("2027-03-15T10:00:00Z").await;let jun=at("2027-06-15T10:00:00Z").await;
  let uid=test_user(&db,jan,jan,10000,0,0).await;
  assert!(claim_holiday(&db,&uid,7,GIFT_DAY).await.is_ok());
  assert_eq!(pay(&db,&uid,feb,jan+300).await,feb+3*DAY);
  assert_eq!(pay(&db,&uid,feb,jan+600).await,feb+3*DAY); // second event, same period
  assert_eq!(pay(&db,&uid,mar,feb).await,mar+3*DAY);
  assert_eq!(pay(&db,&uid,jun,jun-31*DAY).await,jun); // resubscribed after a gap
  // Without gifts, billing dates stay exactly as PayPal reports them.
  let plain=test_user(&db,0,0,300,0,0).await;
  assert_eq!(pay(&db,&plain,feb,jan).await,feb);assert_eq!(pay(&db,&plain,feb,jan+60).await,feb);assert_eq!(pay(&db,&plain,mar,feb).await,mar);
  // Gift first, then subscribe while it is still active.
  let gift=test_user(&db,jan+2*DAY,0,10000,0,0).await;
  assert_eq!(pay(&db,&gift,feb,jan).await,feb+2*DAY);
 }
}
