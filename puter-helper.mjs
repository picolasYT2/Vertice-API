import { createInterface } from 'node:readline';
import { init } from '@heyputer/puter.js/src/init.cjs';

const token = process.env.PUTER_AUTH_TOKEN?.trim();
if (!token) process.exit(1);

const client = init(token);
const rl = createInterface({ input: process.stdin, crlfDelay: Infinity });

rl.on('line', async line => {
  if (!line.trim()) return;
  let req;
  try {
    req = JSON.parse(line);
    const reply = await Promise.race([
      client.ai.chat(req.prompt, { model: req.model || 'deepseek/deepseek-v4.1-flash' }),
      new Promise((_, reject) => setTimeout(() => reject(new Error('timeout')), 45_000)),
    ]);
    const content = reply?.message?.content ?? '';
    process.stdout.write(JSON.stringify({ id: req.id, ok: Boolean(content), content }) + '\n');
  } catch (err) {
    process.stdout.write(JSON.stringify({ id: req?.id ?? null, ok: false, error: err?.message ?? 'puter_error' }) + '\n');
  }
});
