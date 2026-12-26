use super::{bad, env, err, general, unavailable, ApiError, Platform, Result};
use axum::{extract::{FromRequest, Multipart, Request, State}, http::{header, HeaderValue}, response::{IntoResponse, Response}};
use base64::{engine::general_purpose::STANDARD, Engine};
use futures_util::StreamExt;
use rand::Rng;
use serde_json::{json, Value};
use std::sync::Arc;

pub fn builtin(path:&str)->bool {
 matches!(path,"/v1/images/generations"|"/v1/audio/speech"|"/v1/audio/transcriptions")
}
fn provider_error()->ApiError {err(502,"provider_error","El proveedor multimedia no está disponible. Intentá más tarde.")}
async fn bytes(response:reqwest::Response, limit:usize)->Result<(String,Vec<u8>)> {
 let status=response.status();
 if status.as_u16()==429 || status.as_u16()==402 {
  return Err(err(429,"provider_rate_limit","Se alcanzó el límite del proveedor."));
 }
 if !status.is_success(){return Err(provider_error())}
 let mime=response.headers().get(header::CONTENT_TYPE).and_then(|x|x.to_str().ok()).unwrap_or("").split(';').next().unwrap_or("").to_string();
 let mut stream=response.bytes_stream();let mut body=Vec::new();
 while let Some(chunk)=stream.next().await {
  let chunk=chunk.map_err(|_|provider_error())?;
  if body.len()+chunk.len()>limit{return Err(provider_error())}
  body.extend_from_slice(&chunk);
 }
 Ok((mime,body))
}
pub async fn image(p:&Platform,data:&Value)->Result<Value>{
 if data["response_format"].as_str().is_some_and(|s|s!="b64_json"){return Err(bad("response_format debe ser b64_json."))}
 let prompt=data["prompt"].as_str().map(str::trim).filter(|s|!s.is_empty()&&s.chars().count()<=1500).ok_or_else(||bad("prompt requerido, máximo 1500 caracteres."))?;
 if data.get("n").is_some_and(|n|n.as_u64()!=Some(1)){return Err(bad("Solo se admite n=1."))}
 let (w,h)=match data["size"].as_str().unwrap_or("768x768") {
  "768x768"=>(768,768),"768x512"=>(768,512),"512x768"=>(512,768),"512x512"=>(512,512),
  _=>return Err(bad("Tamaño admitido 768x768, 768x512, 512x768 o 512x512.")),
 };
 let seed=match data.get("seed"){Some(v)=>v.as_u64().filter(|n|*n<=u32::MAX as u64).ok_or_else(||bad("seed inválida."))? as u32,None=>rand::thread_rng().r#gen::<u32>()};
 let mut url=url::Url::parse("https://image.pollinations.ai/prompt/").map_err(|_|unavailable())?;
 url.path_segments_mut().map_err(|_|unavailable())?.pop_if_empty().push(prompt);
 url.query_pairs_mut().append_pair("width",&w.to_string()).append_pair("height",&h.to_string()).append_pair("seed",&seed.to_string());
 let response=p.http.get(url).timeout(std::time::Duration::from_secs(90)).send().await.map_err(|_|provider_error())?;
 let (mime,body)=bytes(response,8*1024*1024).await?;
 if !matches!(mime.as_str(),"image/jpeg"|"image/png"|"image/webp")||body.is_empty(){return Err(provider_error())}
 Ok(json!({"created":super::now(),"data":[{"b64_json":STANDARD.encode(body)}],"mime_type":mime,"provider":"image-generator-v1"}))
}
pub async fn image_v2(p:&Platform,data:&Value)->Result<Value>{
 if data["response_format"].as_str().is_some_and(|s|s!="b64_json"){return Err(bad("response_format debe ser b64_json."))}
 let prompt=data["prompt"].as_str().map(str::trim).filter(|s|!s.is_empty()&&s.chars().count()<=1500).ok_or_else(||bad("prompt requerido, máximo 1500 caracteres."))?;
 if data.get("n").is_some_and(|n|n.as_u64()!=Some(1)){return Err(bad("Solo se admite n=1."))}
 let url=env("IMAGE_V2_WORKER_URL").ok_or_else(unavailable)?;
 let key=env("IMAGE_V2_WORKER_KEY").ok_or_else(unavailable)?;
 let response=p.http.post(url).bearer_auth(key).json(&json!({"prompt":prompt})).timeout(std::time::Duration::from_secs(90)).send().await.map_err(|_|provider_error())?;
 let (_,body)=bytes(response,8*1024*1024).await?;
 let mime=sniff_image(&body).ok_or_else(provider_error)?;
 Ok(json!({"created":super::now(),"data":[{"b64_json":STANDARD.encode(body)}],"mime_type":mime,"provider":"image-generator-v2"}))
}
fn sniff_image(b:&[u8])->Option<&'static str> {
 if b.len()>12 && &b[..8]==b"\x89PNG\r\n\x1a\n" {return Some("image/png")}
 if b.len()>3 && b[..3]==[0xFF,0xD8,0xFF] {return Some("image/jpeg")}
 if b.len()>12 && &b[..4]==b"RIFF" && &b[8..12]==b"WEBP" {return Some("image/webp")}
 None
}
pub async fn transcribe(p:&Platform,data:&Value)->Result<Value>{
 let encoded=data["audio_base64"].as_str().filter(|s|s.len()<=11_000_000).ok_or_else(||bad("audio_base64 requerido (máximo 8 MB)."))?;
 let audio=STANDARD.decode(encoded).map_err(|_|bad("audio_base64 inválido."))?;
 if audio.is_empty()||audio.len()>8*1024*1024{return Err(bad("Audio vacío o demasiado grande."))}
 let filename=data["filename"].as_str().unwrap_or("audio.mp3");
 if filename.len()>100||!filename.bytes().all(|b|b.is_ascii_alphanumeric()||b==b'.'||b==b'_'||b==b'-'){return Err(bad("filename inválido."))}
 let language=data["language"].as_str().unwrap_or("auto");
 if language!="auto" && !(language.len()==2&&language.bytes().all(|b|b.is_ascii_lowercase())){return Err(bad("language inválido."))}
 let part=reqwest::multipart::Part::bytes(audio).file_name(filename.to_string());
 let form=reqwest::multipart::Form::new().part("file",part).text("model","large-v3-turbo").text("language",language.to_string()).text("diarize","false").text("response_format","json");
 let response=p.http.post("https://api.stt.ai/v1/transcribe").multipart(form).timeout(std::time::Duration::from_secs(120)).send().await.map_err(|_|provider_error())?;
 let (mime,body)=bytes(response,4*1024*1024).await?;
 if !mime.contains("json"){return Err(provider_error())}
 let value:Value=serde_json::from_slice(&body).map_err(|_|provider_error())?;
 if !value["text"].is_string(){return Err(provider_error())}
 Ok(value)
}
async fn synthesize(p:&Platform,data:&Value)->Result<(String,Vec<u8>)>{
 let text=data["input"].as_str().or_else(||data["text"].as_str()).map(str::trim).filter(|s|!s.is_empty()&&s.chars().count()<=500).ok_or_else(||bad("input requerido, máximo 500 caracteres."))?;
 let language=data["language"].as_str().unwrap_or("es");
 if !["es","en","pt","fr","de","it"].contains(&language){return Err(bad("Idioma admitido es, en, pt, fr, de o it."))}
 if data["response_format"].as_str().is_some_and(|s|s!="mp3"){return Err(bad("Solo se admite audio mp3."))}
 let mut url=url::Url::parse("https://prexzyapis.com/tts/").map_err(|_|unavailable())?;
 url.path_segments_mut().map_err(|_|unavailable())?.pop_if_empty().push(&format!("tts-{language}"));
 url.query_pairs_mut().append_pair("text",text);
 let response=p.http.get(url).timeout(std::time::Duration::from_secs(90)).send().await.map_err(|_|provider_error())?;
 let (mime,body)=bytes(response,4*1024*1024).await?;
 if !mime.starts_with("audio/")||body.is_empty(){return Err(provider_error())}
 Ok((mime,body))
}
pub async fn speech(State(p):State<Arc<Platform>>,req:Request)->Result<Response>{
 if env("VERTICE_SPEECH_URL").is_some(){return general(State(p),req).await.map(IntoResponse::into_response)}
 let body=axum::body::to_bytes(req.into_body(),1024*1024).await.map_err(|_|bad("Body too large."))?;
 let data:Value=serde_json::from_slice(&body).map_err(|_|bad("JSON inválido."))?;
 let (mime,body)=synthesize(&p,&data).await?;
 let mut response=body.into_response();
 response.headers_mut().insert(header::CONTENT_TYPE,HeaderValue::from_str(&mime).map_err(|_|provider_error())?);
 response.headers_mut().insert(header::CACHE_CONTROL,HeaderValue::from_static("no-store"));
 Ok(response)
}

// Accept the standard multipart upload as well as Vértice's JSON base64 format.
pub async fn transcription(State(p):State<Arc<Platform>>,req:Request)->Result<Response>{
 let multipart=req.headers().get(header::CONTENT_TYPE).and_then(|v|v.to_str().ok()).is_some_and(|v|v.starts_with("multipart/form-data"));
 if !multipart{return general(State(p),req).await.map(IntoResponse::into_response)}
 if env("VERTICE_SPEECH_URL").is_some(){return Err(bad("El adaptador personalizado requiere JSON audio_base64."))}
 let mut form=Multipart::from_request(req,&()).await.map_err(|_|bad("Multipart inválido."))?;
 let mut audio=None;let mut filename="audio.mp3".to_string();let mut language="auto".to_string();
 while let Some(field)=form.next_field().await.map_err(|_|bad("Multipart inválido."))? {
  let name=field.name().unwrap_or("").to_string();
  match name.as_str(){
   "file"=>{
    if audio.is_some(){return Err(bad("Solo se admite un archivo."))}
    if let Some(f)=field.file_name(){filename=f.to_string();}
    let b=field.bytes().await.map_err(|_|bad("Archivo inválido."))?;
    if b.len()>8*1024*1024{return Err(bad("Audio demasiado grande."))}
    audio=Some(STANDARD.encode(b));
   }
   "language"=>{language=field.text().await.map_err(|_|bad("Idioma inválido."))?;}
   _=>{}
  }
 }
 let data=json!({"audio_base64":audio.ok_or_else(||bad("file requerido."))?,"filename":filename,"language":language});
 Ok(axum::Json(transcribe(&p,&data).await?).into_response())
}

#[cfg(test)]
mod tests {
 use super::*;
 #[test]
 fn public_routes_are_limited(){
  assert!(builtin("/v1/images/generations"));
  assert!(builtin("/v1/audio/speech"));
  assert!(builtin("/v1/audio/transcriptions"));
  assert!(!builtin("/v1/images/edits"));
  assert!(!builtin("/v1/unknown"));
 }
}
