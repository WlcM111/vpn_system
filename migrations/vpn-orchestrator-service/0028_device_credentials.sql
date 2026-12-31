-- vpn-orchestrator: свои ключи у каждого устройства.
--
-- Раньше ключ был один на человека и сервер (vpn_user_node_credentials): все его
-- устройства подключались одним и тем же, поэтому отключить одно было нельзя.
-- Теперь учётка — у устройства (user-subscription-service/0016_devices.sql).
--
--   vpn_device_credentials      — ключ устройства на сервере и история отправки.
--     device_id                 — subscription_devices.id. Внешнего ключа нет:
--                                 таблица другого сервиса, а порядок миграций
--                                 сервисов между собой не закреплён.
--     last_command_id           — последняя команда узлу с этим ключом. Узел
--                                 возвращает номер команды в подтверждении, и
--                                 подтверждённым считается ровно то, что ушло
--                                 последним.
--   vpn_key_traffic             — счётчик каждого ключа на узле. По приращениям
--                                 считаются трафик человека, расход CDN и время
--                                 последней активности устройства. Раньше
--                                 складывались сами счётчики: исчез ключ — сумма
--                                 падала, и учёт замирал.
--   vpn_node_telemetry.listed_keys, listed_accounts — ключи, которые узел
--                                 назвал в последнем отчёте, и чьими он их
--                                 считает. Одна строка на узел вместо обновления
--                                 строки каждого ключа раз в минуту.
--   vpn_user_traffic_node.cdn_* — накопленный CDN-трафик пары «человек — узел».
--
-- ПЕРЕХОД. Прежние ключи переносит сам сервис при запуске (ImportSharedKeys): до
-- его перезапуска старая версия продолжает писать в прежнюю таблицу. Ключи,
-- адреса и отметки отправки сохраняются, поэтому заново узлам ничего не уходит.
--
-- ОТКАТ. Прежняя таблица не меняется: старая версия читает её и выдаёт те же
-- ключи, что и раньше. Миграция только добавляет. Идемпотентно.

CREATE TABLE IF NOT EXISTS vpn_device_credentials (
    device_id       BIGINT      NOT NULL,
    item_key        TEXT        NOT NULL,
    -- Аккаунт устройства (accounts.account_id).
    telegram_id     BIGINT      NOT NULL,
    server_key      TEXT        NOT NULL REFERENCES vpn_servers (server_key) ON DELETE CASCADE,
    node_id         TEXT        NOT NULL,
    inbound_tag     TEXT        NOT NULL,
    email           TEXT        NOT NULL,
    vless_uuid      TEXT        NOT NULL,
    access_rev      BIGINT      NOT NULL DEFAULT 0,
    enabled         BOOLEAN     NOT NULL DEFAULT TRUE,
    desired_hash    TEXT        NOT NULL DEFAULT '',
    last_sent_at    TIMESTAMPTZ NULL,
    last_command_id TEXT        NOT NULL DEFAULT '',
    last_synced_rev BIGINT      NOT NULL DEFAULT 0,
    last_synced_at  TIMESTAMPTZ NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),

    PRIMARY KEY (device_id, item_key),
    CONSTRAINT uq_vpn_device_credentials_email UNIQUE (email),
    CONSTRAINT uq_vpn_device_credentials_uuid UNIQUE (vless_uuid)
);

CREATE INDEX IF NOT EXISTS idx_vpn_device_credentials_account
    ON vpn_device_credentials (telegram_id);
CREATE INDEX IF NOT EXISTS idx_vpn_device_credentials_server
    ON vpn_device_credentials (server_key, telegram_id) WHERE enabled;
CREATE INDEX IF NOT EXISTS idx_vpn_device_credentials_command
    ON vpn_device_credentials (last_command_id) WHERE last_command_id <> '';

COMMENT ON TABLE vpn_device_credentials IS
    'VPN keys per device and server; replaces vpn_user_node_credentials, which is kept unchanged for a rollback';

CREATE TABLE IF NOT EXISTS vpn_key_traffic (
    node_id         TEXT        NOT NULL,
    email           TEXT        NOT NULL,
    telegram_id     BIGINT      NOT NULL,
    uplink          BIGINT      NOT NULL DEFAULT 0,
    downlink        BIGINT      NOT NULL DEFAULT 0,
    last_traffic_at TIMESTAMPTZ NULL,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (node_id, email)
);
CREATE INDEX IF NOT EXISTS idx_vpn_key_traffic_account ON vpn_key_traffic (telegram_id);

COMMENT ON TABLE vpn_key_traffic IS
    'Last cumulative counter of every key on a node; user totals grow by the differences';

ALTER TABLE vpn_node_telemetry
    ADD COLUMN IF NOT EXISTS listed_keys     TEXT[]   NULL,
    ADD COLUMN IF NOT EXISTS listed_accounts BIGINT[] NULL;

COMMENT ON COLUMN vpn_node_telemetry.listed_keys IS
    'Keys the node named in its last traffic report, i.e. the keys it holds enabled; NULL = not reported yet';
COMMENT ON COLUMN vpn_node_telemetry.listed_accounts IS
    'Owner of every key in listed_keys as the node knows it, in the same order';

ALTER TABLE vpn_user_traffic_node
    ADD COLUMN IF NOT EXISTS cdn_uplink   BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS cdn_downlink BIGINT NOT NULL DEFAULT 0;

-- Накопитель начинается с того, что уже учтено квотой: иначе первый отчёт
-- выглядел бы откатом счётчика и обнулил бы расход этого месяца.
UPDATE vpn_user_traffic_node t
SET cdn_uplink = q.observed_uplink_bytes,
    cdn_downlink = q.observed_bytes - q.observed_uplink_bytes
FROM vpn_user_cdn_quota q
WHERE q.telegram_id = t.telegram_id AND q.node_id = t.node_id
  AND t.cdn_uplink = 0 AND t.cdn_downlink = 0
  AND q.observed_bytes >= q.observed_uplink_bytes;
