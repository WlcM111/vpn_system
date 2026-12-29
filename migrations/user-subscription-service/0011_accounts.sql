-- user-subscription: единый аккаунт для бота и сайта.
--
-- Раньше пользователя определял только Telegram ID: он служил ключом во всех
-- таблицах и сообщениях. На сайте можно зарегистрироваться по почте, без
-- Telegram, поэтому внутренний номер аккаунта, почта, Telegram ID и имя
-- пользователя (telegram_users.username) теперь хранятся раздельно.
--
-- КЛЮЧ ОСТАЁТСЯ ПРЕЖНИМ. Столбцы и поля telegram_id во всех остальных таблицах,
-- командах Kafka и на узлах — это номер аккаунта (accounts.account_id).
--   * Существующий пользователь: account_id = его Telegram ID. Ни одна строка
--     подписки, оплаты, учётки узла или реферала не меняется.
--   * Аккаунт, созданный на сайте по почте: account_id из account_id_seq,
--     начиная с 2^52 + 1. Telegram обещает ID не длиннее 52 бит
--     (https://core.telegram.org/bots/api#user), поэтому такой номер не может
--     совпасть с чьим-то Telegram ID. Telegram ID при этом не выдумывается:
--     accounts.telegram_id остаётся NULL, пока человек не привяжет Telegram.
-- Адрес сообщения в Telegram — всегда accounts.telegram_id.
--
-- ОДНОЗНАЧНОСТЬ держит база: один Telegram ID и одна почта — не больше чем у
-- одного аккаунта.
--
-- ВЫКАТКА И ОТКАТ. Прежний код пишет в telegram_users, а подписку создаёт
-- следом. Триггер заводит аккаунт в тот же момент, поэтому старые и новые
-- сервисы работают с этой схемой одновременно, и откат кода не требует отката
-- данных. Идемпотентно.

CREATE SEQUENCE IF NOT EXISTS account_id_seq
    AS BIGINT MINVALUE 4503599627370497 START WITH 4503599627370497;

CREATE TABLE IF NOT EXISTS accounts (
    account_id           BIGINT      PRIMARY KEY,
    telegram_id          BIGINT      NULL,
    telegram_verified_at TIMESTAMPTZ NULL,
    -- email — как показывать; email_key — тот же адрес строчными, по нему вход.
    email                TEXT        NULL,
    email_key            TEXT        NULL,
    email_verified_at    TIMESTAMPTZ NULL,
    -- Аккаунт поглощён при связывании: права и вход — у merged_into.
    merged_into          BIGINT      NULL REFERENCES accounts (account_id),
    -- Подсказки бота (помощь с подключением, советы пробного периода).
    tips_enabled         BOOLEAN     NOT NULL DEFAULT TRUE,
    -- Пользователь заблокировал бота. Сбрасывается первым же его сообщением.
    bot_blocked_at       TIMESTAMPTZ NULL,
    created_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT uq_accounts_telegram_id UNIQUE (telegram_id),
    CONSTRAINT uq_accounts_email_key UNIQUE (email_key),
    CONSTRAINT chk_accounts_telegram_range
        CHECK (telegram_id IS NULL OR (telegram_id > 0 AND telegram_id < 4503599627370496)),
    CONSTRAINT chk_accounts_email
        CHECK ((email IS NULL) = (email_key IS NULL) AND email_key IS NOT DISTINCT FROM lower(email_key)),
    CONSTRAINT chk_accounts_not_self_merged
        CHECK (merged_into IS DISTINCT FROM account_id),
    -- Действующий аккаунт имеет хотя бы один подтверждённый вход,
    -- поглощённый — ни одного.
    CONSTRAINT chk_accounts_identity
        CHECK ((telegram_id IS NOT NULL OR email_key IS NOT NULL) = (merged_into IS NULL))
);

CREATE INDEX IF NOT EXISTS idx_accounts_merged_into
    ON accounts (merged_into) WHERE merged_into IS NOT NULL;

COMMENT ON TABLE accounts IS
    'One House VPN account for the bot and the site. account_id is the value stored as telegram_id in every other table';
COMMENT ON COLUMN accounts.telegram_id IS
    'Confirmed numeric Telegram user id, NULL until linked; the only valid address for bot messages';

-- Аккаунты существующих пользователей.
INSERT INTO accounts (account_id, telegram_id, telegram_verified_at, created_at)
SELECT telegram_id, telegram_id, created_at, created_at
FROM telegram_users
WHERE telegram_id > 0 AND telegram_id < 4503599627370496
ON CONFLICT DO NOTHING;

CREATE OR REPLACE FUNCTION telegram_users_ensure_account() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    -- Telegram ID уже привязан к аккаунту с сайта — второй аккаунт не нужен
    -- (конфликт по uq_accounts_telegram_id).
    INSERT INTO accounts (account_id, telegram_id, telegram_verified_at)
    VALUES (NEW.telegram_id, NEW.telegram_id, now())
    ON CONFLICT DO NOTHING;
    RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS trg_telegram_users_account ON telegram_users;
CREATE TRIGGER trg_telegram_users_account
    BEFORE INSERT ON telegram_users
    FOR EACH ROW EXECUTE FUNCTION telegram_users_ensure_account();

-- Подписка и ссылка принадлежат аккаунту, а не профилю Telegram: у аккаунта с
-- сайта профиля нет.
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'user_subscriptions_telegram_id_fkey') THEN
        ALTER TABLE user_subscriptions DROP CONSTRAINT user_subscriptions_telegram_id_fkey;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'fk_user_subscriptions_account') THEN
        ALTER TABLE user_subscriptions
            ADD CONSTRAINT fk_user_subscriptions_account
            FOREIGN KEY (telegram_id) REFERENCES accounts (account_id) NOT VALID;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'subscription_tokens_telegram_id_fkey') THEN
        ALTER TABLE subscription_tokens DROP CONSTRAINT subscription_tokens_telegram_id_fkey;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'fk_subscription_tokens_account') THEN
        ALTER TABLE subscription_tokens
            ADD CONSTRAINT fk_subscription_tokens_account
            FOREIGN KEY (telegram_id) REFERENCES accounts (account_id) NOT VALID;
    END IF;
END $$;
ALTER TABLE user_subscriptions VALIDATE CONSTRAINT fk_user_subscriptions_account;
ALTER TABLE subscription_tokens VALIDATE CONSTRAINT fk_subscription_tokens_account;

COMMENT ON COLUMN user_subscriptions.telegram_id IS 'accounts.account_id (historical column name)';
COMMENT ON COLUMN subscription_tokens.telegram_id IS 'accounts.account_id (historical column name)';

-- Пробный период — один на человека, а не на аккаунт. Каждый подтверждённый
-- признак (Telegram ID, почтовый ящик) даёт триал один раз: иначе его можно
-- было бы получать заново, регистрируясь на псевдонимы той же почты.
--   tg:<telegram id>
--   em:<SHA-256 адреса, приведённого к одному ящику>
CREATE TABLE IF NOT EXISTS trial_claims (
    claim_key  TEXT        PRIMARY KEY,
    account_id BIGINT      NOT NULL REFERENCES accounts (account_id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_trial_claims_account ON trial_claims (account_id);

INSERT INTO trial_claims (claim_key, account_id)
SELECT 'tg:' || us.telegram_id, us.telegram_id
FROM user_subscriptions us
WHERE us.trial_used
ON CONFLICT DO NOTHING;

-- Две непустые записи одного человека автоматически не объединяются: правила
-- сложения их прав в проекте нет. Обе остаются как есть, случай попадает сюда.
CREATE TABLE IF NOT EXISTS account_link_conflicts (
    id               BIGSERIAL   PRIMARY KEY,
    account_id       BIGINT      NOT NULL REFERENCES accounts (account_id),
    other_account_id BIGINT      NOT NULL REFERENCES accounts (account_id),
    identity         TEXT        NOT NULL CHECK (identity IN ('telegram', 'email')),
    attempts         INTEGER     NOT NULL DEFAULT 1,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_attempt_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    resolved_at      TIMESTAMPTZ NULL,
    CONSTRAINT uq_account_link_conflicts UNIQUE (account_id, other_account_id, identity)
);

COMMENT ON TABLE account_link_conflicts IS
    'Link attempts between two accounts that both have rights; both stay unchanged until an operator decides';
