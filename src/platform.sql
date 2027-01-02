CREATE SCHEMA IF NOT EXISTS vertice_v2;
CREATE TABLE IF NOT EXISTS vertice_v2.users (
 id text PRIMARY KEY, email text UNIQUE NOT NULL, name text NOT NULL,
 password_hash text, google_sub text UNIQUE, verified boolean NOT NULL DEFAULT false,
 blocked boolean NOT NULL DEFAULT false, premium_until bigint NOT NULL DEFAULT 0,
 daily bigint NOT NULL DEFAULT 300 CHECK (daily>=0), bank bigint NOT NULL DEFAULT 0 CHECK (bank>=0),
 cycle_at bigint NOT NULL DEFAULT 0, referred_by text REFERENCES vertice_v2.users(id),
 rewarded boolean NOT NULL DEFAULT false, successes bigint NOT NULL DEFAULT 0,
 created_at bigint NOT NULL
);
CREATE TABLE IF NOT EXISTS vertice_v2.sessions (
 hash text PRIMARY KEY, user_id text NOT NULL REFERENCES vertice_v2.users(id) ON DELETE CASCADE, expires_at bigint NOT NULL
);
CREATE TABLE IF NOT EXISTS vertice_v2.keys (
 id text PRIMARY KEY, user_id text NOT NULL REFERENCES vertice_v2.users(id) ON DELETE CASCADE,
 name text NOT NULL, hash text UNIQUE NOT NULL, suffix text NOT NULL, scopes text[] NOT NULL, created_at bigint NOT NULL
);
CREATE TABLE IF NOT EXISTS vertice_v2.bonus (
 id text PRIMARY KEY, user_id text NOT NULL REFERENCES vertice_v2.users(id) ON DELETE CASCADE,
 balance bigint NOT NULL CHECK(balance>=0), expires_at bigint NOT NULL, kind text NOT NULL
);
CREATE TABLE IF NOT EXISTS vertice_v2.reservations (
 id text PRIMARY KEY, user_id text NOT NULL REFERENCES vertice_v2.users(id) ON DELETE CASCADE,
 endpoint text NOT NULL, cycle_at bigint NOT NULL, daily bigint NOT NULL, bank bigint NOT NULL,
 bonuses jsonb NOT NULL, expires_at bigint NOT NULL
);
CREATE TABLE IF NOT EXISTS vertice_v2.errors (
 id bigserial PRIMARY KEY, endpoint text NOT NULL, status integer NOT NULL, occurred_at bigint NOT NULL
);
CREATE TABLE IF NOT EXISTS vertice_v2.endpoint_stats (
 endpoint text PRIMARY KEY, ok bigint NOT NULL DEFAULT 0, failed bigint NOT NULL DEFAULT 0,
 last_status integer NOT NULL, last_at bigint NOT NULL
);
CREATE TABLE IF NOT EXISTS vertice_v2.notifications (
 id text PRIMARY KEY, user_id text NOT NULL REFERENCES vertice_v2.users(id) ON DELETE CASCADE,
 message text NOT NULL, created_at bigint NOT NULL
);
CREATE TABLE IF NOT EXISTS vertice_v2.paypal_subscriptions (
 subscription_id text PRIMARY KEY, user_id text NOT NULL REFERENCES vertice_v2.users(id) ON DELETE CASCADE
);
CREATE TABLE IF NOT EXISTS vertice_v2.paypal_events (id text PRIMARY KEY, received_at bigint NOT NULL);
CREATE TABLE IF NOT EXISTS vertice_v2.endpoint_settings (
 endpoint text PRIMARY KEY, enabled boolean NOT NULL DEFAULT true,
 cost bigint NOT NULL CHECK(cost>=0 AND cost<=10000)
);
CREATE TABLE IF NOT EXISTS vertice_v2.login_attempts (
 identity_hash text PRIMARY KEY, attempts integer NOT NULL, reset_at bigint NOT NULL
);
CREATE TABLE IF NOT EXISTS vertice_v2.email_tokens (
 hash text PRIMARY KEY, user_id text NOT NULL REFERENCES vertice_v2.users(id) ON DELETE CASCADE,
 purpose text NOT NULL, expires_at bigint NOT NULL
);
CREATE TABLE IF NOT EXISTS vertice_v2.mail_outbox (
 id text PRIMARY KEY, user_id text NOT NULL REFERENCES vertice_v2.users(id) ON DELETE CASCADE,
 subject text NOT NULL, body text NOT NULL, created_at bigint NOT NULL, attempts integer NOT NULL DEFAULT 0
);

-- Aggregated counters only, not request payloads or per-request histories.
CREATE TABLE IF NOT EXISTS vertice_v2.usage_daily (
 user_id text NOT NULL REFERENCES vertice_v2.users(id) ON DELETE CASCADE,
 day bigint NOT NULL, ok bigint NOT NULL DEFAULT 0, failed bigint NOT NULL DEFAULT 0,
 credits bigint NOT NULL DEFAULT 0, PRIMARY KEY(user_id,day)
);

-- Per-model daily totals of successful requests. Token counts come from the provider;
-- estimated marks days where at least one response did not report them.
CREATE TABLE IF NOT EXISTS vertice_v2.usage_models (
 user_id text NOT NULL REFERENCES vertice_v2.users(id) ON DELETE CASCADE,
 day bigint NOT NULL, model text NOT NULL, requests bigint NOT NULL DEFAULT 0,
 input_tokens bigint NOT NULL DEFAULT 0, output_tokens bigint NOT NULL DEFAULT 0,
 estimated boolean NOT NULL DEFAULT false, PRIMARY KEY(user_id,day,model)
);

CREATE TABLE IF NOT EXISTS vertice_v2.owner_activations (
 user_id text NOT NULL REFERENCES vertice_v2.users(id) ON DELETE CASCADE,
 email text NOT NULL, code_hash text PRIMARY KEY, activated_at bigint NOT NULL
);

-- Idempotent migration: aggregate observed request duration, never request content.
ALTER TABLE vertice_v2.usage_daily ADD COLUMN IF NOT EXISTS latency_sum_ms bigint NOT NULL DEFAULT 0;
ALTER TABLE vertice_v2.usage_daily ADD COLUMN IF NOT EXISTS latency_samples bigint NOT NULL DEFAULT 0;

CREATE TABLE IF NOT EXISTS vertice_v2.holiday_claims (user_id text NOT NULL REFERENCES vertice_v2.users(id) ON DELETE CASCADE, day bigint NOT NULL CHECK(day BETWEEN 1 AND 7), PRIMARY KEY(user_id,day));

-- Login access history is retained for 30 days.
CREATE TABLE IF NOT EXISTS vertice_v2.account_access (
 user_id text NOT NULL REFERENCES vertice_v2.users(id) ON DELETE CASCADE,
 ip text NOT NULL, country text NOT NULL DEFAULT '', region text NOT NULL DEFAULT '',
 last_seen bigint NOT NULL, logins bigint NOT NULL DEFAULT 1,
 PRIMARY KEY(user_id,ip,country,region)
);
CREATE INDEX IF NOT EXISTS account_access_recent ON vertice_v2.account_access(last_seen);
CREATE TABLE IF NOT EXISTS vertice_v2.admin_audit (
 id bigserial PRIMARY KEY, actor text NOT NULL, target text NOT NULL,
 action text NOT NULL, created_at bigint NOT NULL
);

CREATE TABLE IF NOT EXISTS vertice_v2.mail_credentials (
 id integer PRIMARY KEY CHECK (id=1), sender text NOT NULL,
 encrypted_refresh text NOT NULL, updated_at bigint NOT NULL
);

-- Free Premium requests: proof of a public post promoting the API, reviewed by the owner.
-- Screenshots are cleared 30 days after review; see the platform worker.
CREATE TABLE IF NOT EXISTS vertice_v2.promo_requests (
 id text PRIMARY KEY, user_id text NOT NULL REFERENCES vertice_v2.users(id) ON DELETE CASCADE,
 url text NOT NULL, image bytea, mime text NOT NULL,
 status text NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','approved','rejected')),
 days bigint NOT NULL DEFAULT 0, note text NOT NULL DEFAULT '',
 created_at bigint NOT NULL, reviewed_at bigint NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS promo_requests_recent ON vertice_v2.promo_requests(status,created_at);
CREATE UNIQUE INDEX IF NOT EXISTS promo_one_pending ON vertice_v2.promo_requests(user_id) WHERE status='pending';
CREATE UNIQUE INDEX IF NOT EXISTS promo_unique_post ON vertice_v2.promo_requests(url) WHERE status<>'rejected';
