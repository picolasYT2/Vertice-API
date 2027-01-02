// Free Premium in exchange for promoting the API: user submissions and owner review.
use super::*;

pub(super) const MAX_BODY:usize=3*1024*1024;
const MAX_IMAGE:usize=2*1024*1024;
const DAILY_LIMIT:i64=5;

fn image_type(b:&[u8])->Option<&'static str>{
 if b.starts_with(b"\x89PNG\r\n\x1a\n"){Some("image/png")}
 else if b.starts_with(&[0xff,0xd8,0xff]){Some("image/jpeg")}
 else if b.len()>12&&b.starts_with(b"RIFF")&&&b[8..12]==b"WEBP"{Some("image/webp")}
 else{None}
}
// Normalised so the same post cannot be claimed twice with a different fragment or tracking tag.
fn post_url(raw:&str)->Option<String>{
 let raw=raw.trim();if raw.len()>500{return None}
 let mut u=url::Url::parse(raw).ok()?;
 if u.scheme()!="https"||!u.username().is_empty()||u.password().is_some()||u.port().is_some(){return None}
 if !u.domain().is_some_and(|d|d.contains('.'))||(u.path()=="/"&&u.query().is_none()){return None}
 u.set_fragment(None);
 let keep:Vec<(String,String)>=u.query_pairs().filter(|(k,_)|!k.starts_with("utm_")&&!["igsh","igshid","fbclid","si","_t","_r"].contains(&k.as_ref())).map(|(k,v)|(k.into_owned(),v.into_owned())).collect();
 if keep.is_empty(){u.set_query(None)}else{u.query_pairs_mut().clear().extend_pairs(keep);}
 let s=u.to_string();(s.len()<=600).then_some(s)
}
pub(super) async fn mine(State(p):State<Arc<Platform>>,h:HeaderMap)->Result<Json<Value>>{
 let uid=user(&p,&h).await?;
 let rows=sqlx::query("SELECT url,status,days,note,created_at FROM vertice_v2.promo_requests WHERE user_id=$1 ORDER BY created_at DESC LIMIT 30").bind(uid).fetch_all(&p.db).await.map_err(db_err)?;
 Ok(Json(json!(rows.iter().map(|r|json!({"url":r.get::<String,_>("url"),"status":r.get::<String,_>("status"),"days":r.get::<i64,_>("days"),"note":r.get::<String,_>("note"),"created_at":r.get::<i64,_>("created_at")})).collect::<Vec<_>>())))
}
#[derive(Deserialize)] pub(super) struct Submission{url:String,image_base64:String}
pub(super) async fn submit(State(p):State<Arc<Platform>>,h:HeaderMap,Json(b):Json<Submission>)->Result<Json<Value>>{
 csrf(&p,&h)?;let uid=user(&p,&h).await?;
 let link=post_url(&b.url).ok_or_else(||err(400,"invalid_url","Usá el enlace https completo de tu publicación. / Use the full https link to your post."))?;
 let image=STANDARD.decode(b.image_base64.as_bytes()).map_err(|_|bad("Invalid image"))?;
 if image.len()>MAX_IMAGE{return Err(err(413,"image_too_large","La imagen supera 2 MB. / Image exceeds 2 MB."))}
 let mime=image_type(&image).ok_or_else(||err(400,"invalid_image","Subí una imagen PNG, JPG o WebP. / Upload a PNG, JPG or WebP image."))?;
 let recent:i64=sqlx::query_scalar("SELECT COUNT(*) FROM vertice_v2.promo_requests WHERE user_id=$1 AND created_at>$2").bind(&uid).bind(now()-DAY).fetch_one(&p.db).await.map_err(db_err)?;
 if recent>=DAILY_LIMIT{return Err(err(429,"promo_limit","Llegaste al límite de solicitudes de hoy. / Daily request limit reached."))}
 sqlx::query("INSERT INTO vertice_v2.promo_requests(id,user_id,url,image,mime,created_at) VALUES($1,$2,$3,$4,$5,$6)").bind(id()).bind(&uid).bind(link).bind(image).bind(mime).bind(now()).execute(&p.db).await.map_err(|e|match e.as_database_error().and_then(|d|d.constraint()){
  Some("promo_one_pending")=>err(409,"promo_pending","Ya tenés una solicitud en revisión. / You already have a request under review."),
  Some("promo_unique_post")=>err(409,"promo_duplicate","Esa publicación ya fue enviada. / That post was already submitted."),
  _=>db_err(e)})?;
 Ok(Json(json!({"ok":true})))
}
#[derive(Deserialize)] pub(super) struct Filter{status:Option<String>,offset:Option<i64>}
pub(super) async fn list(State(p):State<Arc<Platform>>,h:HeaderMap,Query(q):Query<Filter>)->Result<Json<Value>>{
 require_admin(&p,&h).await?;
 let status=q.status.unwrap_or_else(||"pending".into());
 if !["pending","approved","rejected"].contains(&status.as_str()){return Err(bad("Invalid status"))}
 let pending:i64=sqlx::query_scalar("SELECT COUNT(*) FROM vertice_v2.promo_requests WHERE status='pending'").fetch_one(&p.db).await.map_err(db_err)?;
 // Oldest first while pending, most recent first once reviewed.
 let rows=sqlx::query("SELECT r.id,r.url,r.status,r.days,r.note,r.created_at,r.reviewed_at,r.image IS NOT NULL has_image,u.name,u.email,u.blocked,u.premium_until FROM vertice_v2.promo_requests r JOIN vertice_v2.users u ON u.id=r.user_id WHERE r.status=$1 ORDER BY CASE WHEN r.status='pending' THEN r.created_at ELSE -r.reviewed_at END,r.id LIMIT 20 OFFSET $2").bind(&status).bind(q.offset.unwrap_or(0).clamp(0,1_000_000)).fetch_all(&p.db).await.map_err(db_err)?;
 Ok(Json(json!({"pending":pending,"items":rows.iter().map(|r|json!({"id":r.get::<String,_>("id"),"url":r.get::<String,_>("url"),"status":r.get::<String,_>("status"),"days":r.get::<i64,_>("days"),"note":r.get::<String,_>("note"),"created_at":r.get::<i64,_>("created_at"),"reviewed_at":r.get::<i64,_>("reviewed_at"),"has_image":r.get::<bool,_>("has_image"),"name":r.get::<String,_>("name"),"email":r.get::<String,_>("email"),"blocked":r.get::<bool,_>("blocked"),"premium_until":r.get::<i64,_>("premium_until")})).collect::<Vec<_>>()})))
}
pub(super) async fn image(State(p):State<Arc<Platform>>,h:HeaderMap,Path(rid):Path<String>)->Result<Response>{
 require_admin(&p,&h).await?;
 let r=sqlx::query("SELECT image,mime FROM vertice_v2.promo_requests WHERE id=$1 AND image IS NOT NULL").bind(rid).fetch_optional(&p.db).await.map_err(db_err)?.ok_or_else(||err(404,"not_found","Image not found"))?;
 Ok(([(header::CONTENT_TYPE,r.get::<String,_>("mime")),(header::X_CONTENT_TYPE_OPTIONS,"nosniff".to_string())],r.get::<Vec<u8>,_>("image")).into_response())
}
#[derive(Deserialize)] pub(super) struct Review{id:String,action:String,days:Option<i64>,note:Option<String>}
pub(super) async fn review(State(p):State<Arc<Platform>>,h:HeaderMap,Json(b):Json<Review>)->Result<Json<Value>>{
 csrf(&p,&h)?;let actor=require_admin(&p,&h).await?;
 let note=b.note.unwrap_or_default().trim().to_string();if note.chars().count()>300{return Err(bad("Note too long"))}
 let mut tx=p.db.begin().await.map_err(db_err)?;
 let r=sqlx::query("SELECT user_id,status FROM vertice_v2.promo_requests WHERE id=$1 FOR UPDATE").bind(&b.id).fetch_optional(&mut *tx).await.map_err(db_err)?.ok_or_else(||bad("Request not found"))?;
 let uid:String=r.get("user_id");let status:String=r.get("status");
 // A stale tab or double tap must not grant the days twice.
 let expected=if b.action=="extend"{"approved"}else{"pending"};
 if status!=expected{return Err(err(409,"already_reviewed","La solicitud ya fue revisada. Actualizá la lista."))}
 let mut message=match b.action.as_str(){
  "approve"|"extend"=>{
   let days=b.days.filter(|n|(1..=365).contains(n)).ok_or_else(||bad("Invalid duration"))?;
   grant_premium(&mut tx,&uid,days).await?;
   sqlx::query("UPDATE vertice_v2.promo_requests SET status='approved',days=days+$2,note=$3,reviewed_at=$4 WHERE id=$1").bind(&b.id).bind(days).bind(&note).bind(now()).execute(&mut *tx).await.map_err(db_err)?;
   let d=if days==1{"1 día".to_string()}else{format!("{days} días")};
   if b.action=="approve"{format!("¡Gracias por promocionar Vértice! Sumaste {d} de Premium.")}else{format!("Tu publicación siguió creciendo: sumaste {d} más de Premium.")}
  },
  "reject"=>{
   sqlx::query("UPDATE vertice_v2.promo_requests SET status='rejected',note=$2,reviewed_at=$3 WHERE id=$1").bind(&b.id).bind(&note).bind(now()).execute(&mut *tx).await.map_err(db_err)?;
   "No pudimos aprobar tu solicitud de Premium por promoción.".to_string()
  },
  _=>return Err(bad("Unknown action"))
 };
 if !note.is_empty(){message.push(' ');message.push_str(&note);}
 sqlx::query("INSERT INTO vertice_v2.notifications(id,user_id,message,created_at) VALUES($1,$2,$3,$4)").bind(id()).bind(&uid).bind(message).bind(now()).execute(&mut *tx).await.map_err(db_err)?;
 admin_audit(&mut tx,&actor,&uid,&format!("promo_{}",b.action)).await?;
 tx.commit().await.map_err(db_err)?;Ok(Json(json!({"ok":true})))
}
pub(super) async fn art_es()->Response{([(header::CONTENT_TYPE,"image/png"),(header::CACHE_CONTROL,"public, max-age=86400")],include_bytes!("../public/v2/share-es.png").as_slice()).into_response()}
pub(super) async fn art_en()->Response{([(header::CONTENT_TYPE,"image/png"),(header::CACHE_CONTROL,"public, max-age=86400")],include_bytes!("../public/v2/share-en.png").as_slice()).into_response()}

#[cfg(test)]
mod tests{
 use super::*;
 #[test] fn post_links_are_normalised(){
  assert_eq!(post_url(" https://www.instagram.com/p/AbC/?igsh=x&utm_source=y#z ").as_deref(),Some("https://www.instagram.com/p/AbC/"));
  assert_eq!(post_url("https://www.youtube.com/watch?v=1&si=2").as_deref(),Some("https://www.youtube.com/watch?v=1"));
  for raw in ["javascript:alert(1)","http://x.com/a","https://x.com","https://user@x.com/a","https://localhost/a","https://127.0.0.1/a","hola"]{assert!(post_url(raw).is_none(),"{raw}");}
 }
 #[test] fn only_real_images_are_accepted(){
  assert_eq!(image_type(&[0xff,0xd8,0xff,0xe0]),Some("image/jpeg"));
  assert!(image_type(b"<svg onload=alert(1)>").is_none());assert!(image_type(b"").is_none());
 }
}
