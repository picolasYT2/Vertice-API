// Run locally with a Google Cloud Desktop OAuth client JSON file.
import { createServer } from 'node:http';
import { randomBytes, createHash, timingSafeEqual } from 'node:crypto';
import { readFile, writeFile } from 'node:fs/promises';
import { homedir } from 'node:os';
import { join } from 'node:path';

const file = process.argv[2];
if (!file) {
  console.error('Uso: node scripts/setup-gmail-oauth.mjs /ruta/credenciales-desktop.json');
  process.exit(1);
}
const credentials = JSON.parse(await readFile(file, 'utf8')).installed;
if (!credentials?.client_id || !credentials?.client_secret) {
  throw new Error('Se requiere un cliente OAuth de tipo aplicación de escritorio.');
}
const state = randomBytes(32).toString('base64url');
const verifier = randomBytes(32).toString('base64url');
const challenge = createHash('sha256').update(verifier).digest('base64url');
const output = join(homedir(), '.vertice-gmail-oauth.json');
let redirect;
const server = createServer(async (req, res) => {
  const url = new URL(req.url, redirect);
  if (url.pathname !== '/oauth2callback') { res.writeHead(404).end(); return; }
  const received = Buffer.from(url.searchParams.get('state') || '');
  const expected = Buffer.from(state);
  if (received.length !== expected.length || !timingSafeEqual(received, expected)) {
    res.writeHead(400).end('Estado inválido.'); return;
  }
  const code = url.searchParams.get('code');
  if (!code) { res.writeHead(400).end('Autorización cancelada.'); server.close(); process.exitCode = 1; return; }
  try {
    const response = await fetch('https://oauth2.googleapis.com/token', {
      method: 'POST',
      body: new URLSearchParams({
        grant_type: 'authorization_code', code, redirect_uri: redirect,
        client_id: credentials.client_id, client_secret: credentials.client_secret,
        code_verifier: verifier,
      }),
      signal: AbortSignal.timeout(30000),
    });
    const token = await response.json();
    if (!response.ok || !token.refresh_token) throw new Error('No se recibió refresh token.');
    await writeFile(output, JSON.stringify({
      GMAIL_OAUTH_CLIENT_ID: credentials.client_id,
      GMAIL_OAUTH_CLIENT_SECRET: credentials.client_secret,
      GMAIL_OAUTH_REFRESH_TOKEN: token.refresh_token,
    }, null, 2), { mode: 0o600, flag: 'wx' });
    res.writeHead(200, { 'content-type': 'text/plain; charset=utf-8' }).end('Autorización guardada. Podés cerrar esta ventana.');
    console.log('Credenciales guardadas en ' + output + '. Copialas como secretos en Render.');
  } catch {
    res.writeHead(500).end('No se pudo guardar la autorización. Revisá la terminal y la configuración.');
    console.error('Falló la autorización o el archivo ya existe. No se sobrescribió.');
    process.exitCode = 1;
  } finally { server.close(); }
});
server.listen(0, '127.0.0.1', () => {
  redirect = 'http://127.0.0.1:' + server.address().port + '/oauth2callback';
  const auth = new URL('https://accounts.google.com/o/oauth2/v2/auth');
  auth.search = new URLSearchParams({
    client_id: credentials.client_id, redirect_uri: redirect, response_type: 'code',
    scope: 'https://www.googleapis.com/auth/gmail.send', access_type: 'offline',
    prompt: 'consent', state, code_challenge: challenge, code_challenge_method: 'S256',
  }).toString();
  console.log('Abrí este enlace y autorizá la cuenta Gmail de Vértice:\n' + auth);
});
setTimeout(() => { console.error('Tiempo de autorización agotado.'); server.close(); process.exitCode = 1; }, 10 * 60 * 1000).unref();
