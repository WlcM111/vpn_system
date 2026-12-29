-- web-gateway: вход на сайт, сессии и ограничения.
--
-- Секретов в открытом виде здесь нет: код, токен сессии, идентификатор запроса
-- из ссылки на бота и привязка к браузеру хранятся только хешами. Адреса сети и
-- устройства — тоже: ключ HMAC вычисляется из HOUSE_WEB_SECRET, поэтому по
-- копии базы их не восстановить. Идемпотентно.

-- Один запрос подтверждения: вход, привязка или повторное подтверждение.
CREATE TABLE IF NOT EXISTS web_auth_challenges (
    id             UUID        PRIMARY KEY,
    kind           TEXT        NOT NULL,
    purpose        TEXT        NOT NULL,
    -- Хеш идентификатора из ссылки https://t.me/<бот>?start=w<...>. Сама ссылка
    -- ничего не подтверждает: она лишь говорит боту, какой запрос открыт.
    request_hash   BYTEA       NULL,
    -- Браузер, начавший операцию: код из другого браузера не подходит.
    browser_hash   BYTEA       NOT NULL,
    -- Аккаунт и сессия, из которых начаты привязка и подтверждение.
    account_id     BIGINT      NULL REFERENCES accounts (account_id),
    session_id     BIGINT      NULL,
    email          TEXT        NULL,
    email_key      TEXT        NULL,
    -- Имя, введённое на сайте. Только подсказка: аккаунт по нему не ищется.
    username_hint  TEXT        NOT NULL DEFAULT '',
    -- Отправитель из подлинного события Telegram; заполняет бот.
    telegram_id    BIGINT      NULL,
    tg_username    TEXT        NOT NULL DEFAULT '',
    tg_first_name  TEXT        NOT NULL DEFAULT '',
    tg_last_name   TEXT        NOT NULL DEFAULT '',
    code_hash      BYTEA       NULL,
    attempts       INTEGER     NOT NULL DEFAULT 0,
    sends          INTEGER     NOT NULL DEFAULT 0,
    last_sent_at   TIMESTAMPTZ NULL,
    -- «Chrome, Windows» — чтобы человек узнал свой запрос в сообщении.
    client_label   TEXT        NOT NULL DEFAULT '',
    status         TEXT        NOT NULL DEFAULT 'open',
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at     TIMESTAMPTZ NOT NULL,
    finished_at    TIMESTAMPTZ NULL,

    CONSTRAINT uq_web_auth_challenges_request UNIQUE (request_hash),
    CONSTRAINT chk_web_auth_challenges_kind CHECK (kind IN ('email', 'telegram')),
    CONSTRAINT chk_web_auth_challenges_purpose CHECK (purpose IN ('login', 'link', 'reauth')),
    CONSTRAINT chk_web_auth_challenges_status CHECK (status IN ('open', 'code_sent', 'used', 'canceled')),
    CONSTRAINT chk_web_auth_challenges_address
        CHECK ((kind = 'email' AND email_key IS NOT NULL AND request_hash IS NULL)
            OR (kind = 'telegram' AND email_key IS NULL AND request_hash IS NOT NULL)),
    CONSTRAINT chk_web_auth_challenges_owner
        CHECK (purpose = 'login' OR (account_id IS NOT NULL AND session_id IS NOT NULL)),
    CONSTRAINT chk_web_auth_challenges_code
        CHECK (status <> 'code_sent' OR code_hash IS NOT NULL)
);
CREATE INDEX IF NOT EXISTS idx_web_auth_challenges_browser
    ON web_auth_challenges (browser_hash, kind, purpose) WHERE status IN ('open', 'code_sent');
CREATE INDEX IF NOT EXISTS idx_web_auth_challenges_created
    ON web_auth_challenges (created_at);

CREATE TABLE IF NOT EXISTS web_sessions (
    id           BIGSERIAL   PRIMARY KEY,
    token_hash   BYTEA       NOT NULL,
    account_id   BIGINT      NOT NULL REFERENCES accounts (account_id),
    client_label TEXT        NOT NULL DEFAULT '',
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_seen_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- Крайний срок: активность его не продлевает.
    expires_at   TIMESTAMPTZ NOT NULL,
    -- Когда владелец последний раз подтверждал вход кодом. Привязки требуют
    -- свежего подтверждения.
    confirmed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    revoked_at   TIMESTAMPTZ NULL,
    CONSTRAINT uq_web_sessions_token UNIQUE (token_hash)
);
CREATE INDEX IF NOT EXISTS idx_web_sessions_account
    ON web_sessions (account_id) WHERE revoked_at IS NULL;

-- Счётчики ограничений: окно фиксированной длины. В базе, а не в памяти, —
-- чтобы перезапуск и вторая копия сервиса их не обнуляли.
CREATE TABLE IF NOT EXISTS web_rate_limits (
    bucket       BYTEA       NOT NULL,
    window_start TIMESTAMPTZ NOT NULL,
    hits         INTEGER     NOT NULL DEFAULT 1,
    PRIMARY KEY (bucket, window_start)
);
CREATE INDEX IF NOT EXISTS idx_web_rate_limits_window ON web_rate_limits (window_start);

-- Какие аккаунты открывали на одном устройстве. Нужно для правила «один пробный
-- период на устройство»: адрес почты легко завести новый.
CREATE TABLE IF NOT EXISTS web_devices (
    device_hash BYTEA       NOT NULL,
    account_id  BIGINT      NOT NULL REFERENCES accounts (account_id),
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (device_hash, account_id)
);

-- Команды, отправленные с сайта: чья команда и когда. По записи сайт показывает
-- ход выполнения только её владельцу.
CREATE TABLE IF NOT EXISTS web_commands (
    command_id TEXT        PRIMARY KEY,
    account_id BIGINT      NOT NULL REFERENCES accounts (account_id),
    kind       TEXT        NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT chk_web_commands_kind CHECK (kind IN ('trial', 'checkout', 'rotate', 'redeem'))
);
CREATE INDEX IF NOT EXISTS idx_web_commands_account ON web_commands (account_id, created_at DESC);
