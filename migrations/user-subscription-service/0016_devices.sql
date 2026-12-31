-- user-subscription: устройства подписки, места под них и предел «5 устройств».
--
-- Раньше все устройства человека пользовались одним ключом, поэтому посчитать
-- их, показать и отключить одно было нельзя. Теперь у каждого устройства своя
-- строка и свои ключи на узлах (vpn-orchestrator-service/0028_device_credentials.sql).
-- Правила — internal/devices, решение — docs/adr/0008-devices-are-counted-by-hwid.md.
--
--   subscription_devices          — устройства аккаунта. Узнаются по номеру,
--                                   который передаёт само приложение (заголовок
--                                   X-HWID); хранится только SHA-256 номера.
--   subscription_device_places    — места сверх пяти входящих в тариф. Каждое
--                                   оплачено до своей даты.
--   subscription_place_payments   — какие оплаты уже превратились в места: одна
--                                   оплата применяется один раз.
--   subscription_device_log       — кто и когда подключал и отключал: разбор
--                                   обращений и суточные пределы.
--   subscription_device_policy    — когда предел начал действовать и до какого
--                                   дня ещё работает прежний общий ключ.
--
-- ОТКАТ. Прежний код эти таблицы не читает и продолжает выдавать общий ключ.
-- Миграция только добавляет. Идемпотентно.

CREATE TABLE IF NOT EXISTS subscription_devices (
    id              BIGSERIAL   PRIMARY KEY,
    account_id      BIGINT      NOT NULL REFERENCES accounts (account_id),
    -- app — устройство с номером; shared — прежний общий ключ аккаунта,
    -- которым пользуются устройства, ещё не обновившие подписку.
    kind            TEXT        NOT NULL DEFAULT 'app',
    hwid_hash       TEXT        NULL,
    -- active  — занимает место, ключи выданы;
    -- waiting — места нет: займёт его само, когда обновит подписку при свободном;
    -- blocked — отключено владельцем, вернуть может только он;
    -- retired — общий ключ отслужил.
    status          TEXT        NOT NULL,
    status_reason   TEXT        NOT NULL DEFAULT '',
    status_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- Что сообщило о себе приложение. Нужно, чтобы человек узнал своё устройство.
    app             TEXT        NOT NULL DEFAULT '',
    app_version     TEXT        NOT NULL DEFAULT '',
    os              TEXT        NOT NULL DEFAULT '',
    os_version      TEXT        NOT NULL DEFAULT '',
    model           TEXT        NOT NULL DEFAULT '',
    -- Когда устройство заняло место; NULL — ещё ни разу.
    added_at        TIMESTAMPTZ NULL,
    first_seen_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- Последнее обновление подписки и последний трафик по ключам устройства.
    last_seen_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_traffic_at TIMESTAMPTZ NULL,

    CONSTRAINT chk_subscription_devices_kind CHECK (kind IN ('app', 'shared')),
    CONSTRAINT chk_subscription_devices_status CHECK (status IN ('active', 'waiting', 'blocked', 'retired')),
    CONSTRAINT chk_subscription_devices_hwid
        CHECK ((kind = 'shared') = (hwid_hash IS NULL) AND (hwid_hash IS NULL OR hwid_hash ~ '^[0-9a-f]{64}$')),
    CONSTRAINT chk_subscription_devices_added CHECK (status <> 'active' OR added_at IS NOT NULL),
    -- Одно устройство занимает у аккаунта одно место при любой гонке запросов.
    CONSTRAINT uq_subscription_devices_hwid UNIQUE (account_id, hwid_hash)
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_subscription_devices_shared
    ON subscription_devices (account_id) WHERE kind = 'shared';
-- «Это устройство уже было у другого аккаунта?» — пробный период и приглашения.
CREATE INDEX IF NOT EXISTS idx_subscription_devices_hwid
    ON subscription_devices (hwid_hash) WHERE hwid_hash IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_subscription_devices_active
    ON subscription_devices (account_id) WHERE status = 'active';

COMMENT ON TABLE subscription_devices IS
    'Devices of an account, identified by the SHA-256 of the X-HWID header; one place per active device';

CREATE TABLE IF NOT EXISTS subscription_device_places (
    id                 BIGSERIAL   PRIMARY KEY,
    account_id         BIGINT      NOT NULL REFERENCES accounts (account_id),
    paid_until         TIMESTAMPTZ NOT NULL,
    -- Входит ли место в следующую оплату тарифа. «Удалить устройство из
    -- подписки» снимает флаг: оплаченный срок остаётся, цена снизится потом.
    renew              BOOLEAN     NOT NULL DEFAULT TRUE,
    created_payment_id TEXT        NOT NULL,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_subscription_device_places_account
    ON subscription_device_places (account_id, paid_until);

COMMENT ON TABLE subscription_device_places IS
    'Paid device places on top of the five included; limit = 5 + rows with paid_until > now()';

CREATE TABLE IF NOT EXISTS subscription_place_payments (
    payment_id TEXT        PRIMARY KEY,
    account_id BIGINT      NOT NULL,
    places     BIGINT[]    NOT NULL,
    applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS subscription_device_log (
    id         BIGSERIAL   PRIMARY KEY,
    account_id BIGINT      NOT NULL,
    device_id  BIGINT      NULL,
    -- connected | disconnected | restored | displaced | rotated | retired |
    -- limit_notice | place_removed | place_kept | place_paid | merged
    action     TEXT        NOT NULL,
    -- app | bot | site | system
    actor      TEXT        NOT NULL,
    details    TEXT        NOT NULL DEFAULT '',
    at         TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_subscription_device_log_account
    ON subscription_device_log (account_id, at DESC);
CREATE INDEX IF NOT EXISTS idx_subscription_device_log_at
    ON subscription_device_log (at);

-- Прежний общий ключ работает ещё 30 дней после выкладки: приложения обновляют
-- подписку сами раз в несколько часов, но v2RAGE на iPhone — только по кнопке.
-- Срок меняет scripts/devices.sh.
CREATE TABLE IF NOT EXISTS subscription_device_policy (
    id           SMALLINT    PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    started_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    shared_until TIMESTAMPTZ NOT NULL DEFAULT now() + interval '30 days'
);
INSERT INTO subscription_device_policy (id) VALUES (1) ON CONFLICT DO NOTHING;
