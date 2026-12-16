CREATE TABLE api_tokens (
    token_hash  TEXT PRIMARY KEY,                 -- hex sha256 of the raw token
    user_id     UUID NOT NULL REFERENCES api_users (id) ON DELETE CASCADE,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at  TIMESTAMPTZ NOT NULL
);

CREATE INDEX api_tokens_expires_at_idx ON api_tokens (expires_at);
CREATE INDEX api_tokens_user_id_idx    ON api_tokens (user_id);