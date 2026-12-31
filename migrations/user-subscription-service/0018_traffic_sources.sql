-- user-subscription: откуда приходят люди.
--
-- Точно известно только то, что сказала сама ссылка (метка владельца, личная
-- ссылка друга, рекламная разметка utm_*) или браузер (адрес сайта, с которого
-- перешли). Telegram источник перехода не сообщает: приход в бот без метки так
-- и записывается — direct. См. internal/sources и docs/sources.md.
--
--   traffic_sources  — метки владельца: какой ресурс стоит за кодом в ссылке;
--   account_sources  — откуда пришёл аккаунт. Строка is_first у аккаунта одна:
--                      это ответ на вопрос «откуда он». Остальные — переходы по
--                      меткам, когда аккаунт уже был;
--   source_visits    — сколько новых посетителей сайта принёс источник за день,
--                      включая тех, кто не зарегистрировался. Без адресов и
--                      идентификаторов.
--
-- Прежний код эти таблицы не читает и не пишет. Идемпотентно.

CREATE TABLE IF NOT EXISTS traffic_sources (
    code       TEXT        PRIMARY KEY,
    title      TEXT        NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT chk_traffic_sources_code CHECK (code ~ '^[a-z0-9][a-z0-9_-]{0,31}$')
);

CREATE TABLE IF NOT EXISTS account_sources (
    id         BIGSERIAL   PRIMARY KEY,
    account_id BIGINT      NOT NULL REFERENCES accounts (account_id),
    kind       TEXT        NOT NULL,
    -- link — код метки, referral — личный код друга, utm — utm_source,
    -- site — адрес сайта; direct и unknown — пусто.
    source     TEXT        NOT NULL DEFAULT '',
    medium     TEXT        NOT NULL DEFAULT '',
    campaign   TEXT        NOT NULL DEFAULT '',
    content    TEXT        NOT NULL DEFAULT '',
    -- Куда пришёл: в бот или на сайт, и на какую страницу.
    channel    TEXT        NOT NULL,
    page       TEXT        NOT NULL DEFAULT '',
    is_first   BOOLEAN     NOT NULL,
    first_at   TIMESTAMPTZ NOT NULL,
    last_at    TIMESTAMPTZ NOT NULL,
    touches    INTEGER     NOT NULL DEFAULT 1,
    CONSTRAINT chk_account_sources_kind CHECK (kind IN ('link', 'referral', 'utm', 'site', 'direct', 'unknown')),
    CONSTRAINT chk_account_sources_channel CHECK (channel IN ('bot', 'site')),
    CONSTRAINT uq_account_sources UNIQUE (account_id, kind, source, campaign)
);
CREATE UNIQUE INDEX IF NOT EXISTS uq_account_sources_first ON account_sources (account_id) WHERE is_first;
CREATE INDEX IF NOT EXISTS idx_account_sources_source ON account_sources (kind, source, first_at) WHERE is_first;

COMMENT ON TABLE account_sources IS
    'Where an account came from. The is_first row answers it; the others are later visits by tagged links';

CREATE TABLE IF NOT EXISTS source_visits (
    day      DATE    NOT NULL,
    kind     TEXT    NOT NULL,
    source   TEXT    NOT NULL DEFAULT '',
    campaign TEXT    NOT NULL DEFAULT '',
    visits   INTEGER NOT NULL,
    PRIMARY KEY (day, kind, source, campaign)
);

-- Те, кто уже есть. Про приглашённых известно, кто их привёл; об остальных —
-- только то, что они пришли до появления учёта.
INSERT INTO account_sources (account_id, kind, source, channel, is_first, first_at, last_at)
SELECT a.account_id,
       CASE WHEN c.code IS NULL THEN 'unknown' ELSE 'referral' END, COALESCE(c.code, ''),
       CASE WHEN a.account_id < 4503599627370496 THEN 'bot' ELSE 'site' END,
       TRUE, a.created_at, a.created_at
FROM accounts a
LEFT JOIN referrals r ON r.referee_telegram_id = a.account_id
LEFT JOIN referral_codes c ON c.telegram_id = r.referrer_telegram_id
WHERE NOT EXISTS (SELECT 1 FROM account_sources s WHERE s.account_id = a.account_id AND s.is_first)
ON CONFLICT DO NOTHING;
