//! Isolated, bounded workers for public metadata and user-supplied files.
use super::{Platform, Result, err, unavailable};
use serde_json::{json, Value};
use tokio::io::AsyncWriteExt;
use std::time::Duration;

pub fn supports(path:&str)->bool {
 matches!(path,
  "/v1/search/web"|"/v1/search/images"|"/v1/search/youtube"|"/v1/search/music"|"/v1/search/news"|"/v1/search/anime"|"/v1/search/movies"|
  "/v1/tools/translate"|"/v1/tools/ocr"|"/v1/tools/removebg"|"/v1/tools/resize"|"/v1/tools/compress"|"/v1/tools/convert"|
  "/v1/download/resolve"|"/v1/download/youtube"|"/v1/download/instagram"|"/v1/download/reels"|"/v1/download/tiktok"|"/v1/download/facebook"|"/v1/download/twitter"|"/v1/download/pinterest"|"/v1/download/soundcloud"|"/v1/download/reddit"|"/v1/download/vimeo"|"/v1/download/twitch"|"/v1/download/bluesky"|"/v1/download/threads"|"/v1/download/tumblr"|"/v1/download/dailymotion"|
  "/v1/media/video/compress"|"/v1/media/audio/extract"|"/v1/media/audio/convert"|"/v1/media/video/trim"|"/v1/media/video/gif"|"/v1/media/audio/normalize")
}
pub fn enabled(path:&str)->bool {
 supports(path) && std::env::var("VERTICE_TOOLS_WORKER").ok().is_some_and(|p|!p.is_empty())
}
pub async fn run(p:&Platform,path:&str,data:&Value)->Result<Value>{
 let script=std::env::var("VERTICE_TOOLS_WORKER").map_err(|_|unavailable())?;
 let _permit=tokio::time::timeout(Duration::from_secs(15),p.tools_queue.clone().acquire_owned()).await
  .map_err(|_|err(503,"queue_busy","La cola de herramientas está ocupada."))?.map_err(|_|unavailable())?;
 let payload=serde_json::to_vec(&json!({"path":path,"data":data})).map_err(|_|unavailable())?;
 let work=async {
  let mut child=tokio::process::Command::new("/opt/vertice-tools/bin/python").arg("-I").arg(script)
   .env_clear().env("PATH","/opt/vertice-tools/bin:/usr/local/bin:/usr/bin:/bin")
   .env("HOME","/tmp").kill_on_drop(true)
   .stdin(std::process::Stdio::piped()).stdout(std::process::Stdio::piped()).stderr(std::process::Stdio::null())
   .spawn().map_err(|_|unavailable())?;
  let mut stdin=child.stdin.take().ok_or_else(unavailable)?;
  stdin.write_all(&payload).await.map_err(|_|unavailable())?;drop(stdin);
  let out=child.wait_with_output().await.map_err(|_|unavailable())?;
  if !out.status.success()||out.stdout.len()>12*1024*1024 {return Err(unavailable())}
  let value:Value=serde_json::from_slice(&out.stdout).map_err(|_|unavailable())?;
  if value["ok"]!=true{
   let status=value["status"].as_u64().filter(|s|[400,422,502,503].contains(s)).unwrap_or(502) as u16;
   return Err(err(status,"tool_error",value["error"].as_str().unwrap_or("Herramienta no disponible.")))
  }
  Ok(value["result"].clone())
 };
 tokio::time::timeout(Duration::from_secs(75),work).await.map_err(|_|err(504,"timeout","La herramienta superó el tiempo límite."))?
}
#[cfg(test)] mod tests {
 use super::*;
 #[test] fn supported_routes_are_explicit(){
  assert!(supports("/v1/download/reels"));assert!(supports("/v1/search/images"));
  assert!(supports("/v1/tools/ocr"));assert!(!supports("/v1/tools/unknown"));
 }
}
