-- vpn-orchestrator: насколько полны и свежи данные о трафике.
--
-- Бот предлагает помощь, если за час после выдачи доступа человек не передал ни
-- байта. Для такого вывода мало суммы: нужно знать, что каждый узел действительно
-- отчитался и ничего не потерял.
--
--   vpn_user_traffic_node.reported_at — когда узел снял показания. updated_at
--     для этого не годится: это время обработки, и задержавшийся в Kafka отчёт
--     выглядел бы свежим.
--   vpn_user_traffic_node.last_connect_at — последнее подключение к отдельному
--     серверу Hysteria2 (вне Xray): счётчиков трафика по пользователям у него
--     нет, но агент проверяет каждое подключение. Сами адреса и сайты не
--     передаются и не хранятся.
--   vpn_user_traffic_node.last_traffic_at — когда сумма байт последний раз
--     выросла. По нему сайт после нажатия «Подключить» показывает, что
--     соединение действительно заработало.
--   vpn_node_telemetry.xray_started_at — запуск Xray: его счётчики живут до
--     перезапуска, и трафик последней минуты перед ним теряется.
--   vpn_node_telemetry.hysteria_accounting — агент умеет сообщать о
--     подключениях Hysteria2. Агенты прежней версии этого поля не присылают.
--
-- Содержимое трафика, адреса и посещённые ресурсы не записываются.
-- Прежний код с новыми столбцами работает. Идемпотентно.

ALTER TABLE vpn_user_traffic_node
    ADD COLUMN IF NOT EXISTS reported_at TIMESTAMPTZ NULL,
    ADD COLUMN IF NOT EXISTS last_connect_at TIMESTAMPTZ NULL,
    ADD COLUMN IF NOT EXISTS last_traffic_at TIMESTAMPTZ NULL;

-- Для накопленного трафика точное время неизвестно: берётся последний отчёт.
UPDATE vpn_user_traffic_node SET last_traffic_at = updated_at
WHERE last_traffic_at IS NULL AND uplink + downlink > 0;

CREATE TABLE IF NOT EXISTS vpn_node_telemetry (
    node_id             TEXT        PRIMARY KEY,
    reported_at         TIMESTAMPTZ NOT NULL,
    xray_started_at     TIMESTAMPTZ NULL,
    hysteria_accounting BOOLEAN     NOT NULL DEFAULT FALSE,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);

COMMENT ON COLUMN vpn_user_traffic_node.reported_at IS
    'When the node took the reading (event created_at); updated_at is the processing time';
COMMENT ON TABLE vpn_node_telemetry IS
    'Completeness of node traffic reports: last report, Xray start, Hysteria2 connection accounting';
