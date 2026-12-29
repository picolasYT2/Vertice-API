# Vértice API 2.0 — candidate branch
The current Rust gateway and its provider configuration are retained. This branch
introduces an opt-in architecture. **No production cutover until Rust build,
PostgreSQL integration tests, external integrations and migration are verified.**
Run with VERTICE_V2=1. Without it the old site/API are still available.

## Requirements
- PostgreSQL connection **dedicated to Vértice** (`VERTICE_DATABASE_URL`). Tables
  are created only in schema `vertice_v2`. Do not reuse OmniAI credentials;
  provision a dedicated database user/schema with owner permission first.
- `VERTICE_PUBLIC_ORIGIN` (HTTPS URL); `VERTICE_ADMIN_EMAIL` (owner must
  authenticate using verified Google account). Create owner account through Google
  before public signups. Email/password accounts are unverified.
- Google: `GOOGLE_CLIENT_ID`, `GOOGLE_CLIENT_SECRET`, redirect URL
  `<origin>/account/google/callback`.
- PayPal: `PAYPAL_CLIENT_ID`, `PAYPAL_CLIENT_SECRET`, `PAYPAL_PLAN_ID`,
  `PAYPAL_WEBHOOK_ID`, `PAYPAL_MODE` (sandbox default). Configure USD 2/month
  recurring subscription and webhook `<origin>/webhooks/paypal`. Check sandbox
  activation, renewal, cancellation, failed payment and duplicate deliveries.
- Optional email JSON adapter (`VERTICE_MAIL_URL`, `VERTICE_MAIL_FROM`, `VERTICE_MAIL_TOKEN`) compatible with a Resend-style request. It enables verification, password reset and email referral notifications. Not activated until an authorized provider is chosen.
- Optional `VERTICE_ADSTERRA_IFRAME_URL`: HTTPS banner iframe from authorized
  Adsterra setup. No third-party scripts in authenticated app context.
- Provider adapters: `VERTICE_DOWNLOAD_URL`, `VERTICE_SEARCH_URL`,
  `VERTICE_IMAGE_URL`, `VERTICE_SPEECH_URL`, `VERTICE_TRANSLATE_URL`,
  `VERTICE_MEDIA_URL`, `VERTICE_TOOLS_URL`, `VERTICE_RESPONSES_URL`, `VERTICE_EMBEDDINGS_URL`, `VERTICE_ALIGHT_URL`. Each accepts POST JSON {endpoint, parameters}; optional
  bearer via matching variable suffixed _KEY. Must return valid JSON and respect
  content authorization; unconfigured endpoints return 503, no charge.
  These are integration interfaces, not claimed providers. Alight Motion endpoints
  inspect user-provided exported XML; the linked third-party premium website has
  no declared open-source license and explicitly disallows commercial resale. It is not copied or used to bypass licensing.

## Candidate implementation
- Responsive monochrome landing with original CSS Byte mascot, bilingual toggle,
  light/dark, auth, dashboard, API keys, status, catalog, playground, referrals,
  billing, settings, owner summary/user blocking/endpoint configuration.
- PostgreSQL account sessions, Argon2 password hashes, Google OAuth PKCE, scoped
  opaque hashed API keys, Free 3/Premium 20, balance reservations, 24h cycle,
  Free 300/Premium 10000, referral bonus 50/100 valid 30 days, bounded processing
  queue with no fixed requests/minute, SSE observation/refund.
- Existing chat/models gateway and nine-category registry; local QR, text-card SVG,
  SHA-256, JSON, Base64, regex, UUID, random number, WAV metadata, XML metadata +
  configured-adapter routes. GitHub search uses the public GitHub API.
- Public documentation/status based on recorded outcomes, not invented uptime.
- PayPal server-side plan validation and webhook verification scaffold.
- Pending: configure and live-test external providers, real PayPal sandbox,
  email provider and live verification/recovery/mail delivery tests, Adsterra interstitial approval
  verification, complete endpoint list, full admin audit/credentials UI,
  live cancellation/reconciliation testing, payment fraud/reconciliation, secure legal copy,
  extended security/load/credit boundary tests, full i18n of all diagnostic messages, actual uptime probes.
  Existing legacy work/private admin routes are not exposed in v2; /v1/models
  and /v1/chat/completions are kept with API key authentication.
- Database and service migration must be staged without changing OmniAI or VPS.
  Do not activate VERTICE_V2 until these checks pass. Render service's existing
  domain and settings remain intact. Rollback: previous commit and config.

## Gmail API en Render Free

Render Free bloquea SMTP saliente en 25, 465 y 587. Vértice usa Gmail API por
HTTPS cuando se configuran `GMAIL_USER`, `GMAIL_OAUTH_CLIENT_ID`,
`GMAIL_OAUTH_CLIENT_SECRET` y `GMAIL_OAUTH_REFRESH_TOKEN`. No usa contraseñas
de aplicación de Gmail. La integración HTTP anterior sigue disponible como respaldo
de configuración si no se configuró Gmail.

1. En Google Cloud Console, habilitar Gmail API y configurar la pantalla de
   consentimiento OAuth. Crear un cliente OAuth de tipo aplicación de escritorio
   y descargar el JSON. Autorizar la cuenta Gmail remitente.
2. Ejecutar localmente `node scripts/setup-gmail-oauth.mjs /ruta/cliente.json`.
   Abrir el enlace mostrado y completar el consentimiento. El script guarda los
   secretos en `~/.vertice-gmail-oauth.json` con permisos 0600 y no los imprime.
3. Configurar los tres valores del archivo y `GMAIL_USER` en Environment de Render.
   No subir el JSON al repositorio. Redesplegar y probar un registro y la
   recuperación de contraseña con una cuenta de prueba.

La cuenta OAuth debe coincidir con GMAIL_USER. En modo de prueba de una aplicación
externa, Google puede limitar usuarios y hacer vencer el refresh token a los
7 días. Revisar los requisitos de publicación y verificación de Google antes de
abrir el servicio al público. Las cuotas y políticas de Gmail siguen aplicando.

## Multimedia pública

Vértice usa proveedores externos sin credenciales ni cookies de proveedor para
las siguientes rutas. El acceso a Vértice conserva su API key y sus cuotas.
Si se configura `VERTICE_IMAGE_URL` o `VERTICE_SPEECH_URL`, se usa el adaptador
personalizado correspondiente en lugar del proveedor predeterminado.

- `POST /v1/images/generations` (Image generator v1) usa el proveedor anónimo predeterminado. JSON
  `{"prompt":"Una taza azul","size":"768x512","n":1}`. Devuelve
  `data[0].b64_json` y `mime_type`. Admite 768x768, 768x512, 512x768 y
  512x512. Se aplica el límite externo aproximado de una imagen cada 45 segundos
  por IP. El proveedor incorpora su marca de agua.
- `POST /v2/images/generations` (Image generator v2) requiere `IMAGE_V2_WORKER_URL` e `IMAGE_V2_WORKER_KEY`. JSON `{"prompt":"Una taza azul"}`, Bearer con la clave. Solo admite `prompt` y `n=1`; el tamaño y la semilla se ignoran. Devuelve `data[0].b64_json` y `mime_type`. Sin configurar, responde 503.
- `POST /v1/audio/speech` usa Prexzy TTS. JSON
  `{"input":"Hola mundo","language":"es","response_format":"mp3"}`.
  Devuelve audio binario. Idiomas es, en, pt, fr, de e it. La voz depende del idioma.
  El texto se envía al proveedor en la URL de consulta.
- `POST /v1/audio/transcriptions` usa STT.ai Whisper. Acepta multipart con
  `file` y `language`, o JSON con `audio_base64`, `filename` y `language`.
  Máximo 8 MiB. Devuelve JSON con texto, idioma y segmentos. La cuota anónima
  anunciada es de 3 transcripciones diarias por IP.

Los proveedores reciben los prompts, textos o audios. Informá a tus usuarios y
obtené su autorización antes de enviar información sensible. Los límites,
disponibilidad y condiciones dependen de terceros. Revisá sus condiciones de uso
antes de ofrecer el servicio comercialmente. Los errores de cuota se devuelven como
HTTP 429 y los fallos del proveedor como 502.

## Orquesta de agentes

`POST /v1/orchestrate` (categoría `ai`, 6 créditos por ejecución, editable desde
Administración) reparte una tarea entre 2 y 4 modelos y junta las respuestas.

| Campo | Uso |
|---|---|
| `task` | Tarea, hasta 20.000 caracteres. Obligatorio. |
| `mode` | `split` (cada agente hace una parte, por defecto) o `compare` (todos resuelven todo). |
| `agents` | Cantidad si no se envía `models`: 2 a 4, por defecto 3. |
| `models` | Un modelo por agente. `""` elige uno automáticamente. |
| `coordinator` | Modelo que divide y junta. Por defecto, el del primer agente. |
| `stream` | `true` envía el progreso por SSE. |

Respuesta: `answer`, `merged_by` y `agents` (modelo, parte, estado, respuesta y
tiempo). Con `stream`, los eventos son `start`, `plan`, `agent.done`,
`agent.failed`, `merge` y `answer`; el último tiene forma de fragmento de chat y
sigue `[DONE]`.

Si un agente falla, el coordinador completa su parte. Si el coordinador falla, lo
reemplaza otro agente o se entregan las partes seguidas. Si fallan todos, los
créditos se devuelven. Corren hasta 3 orquestas a la vez.
