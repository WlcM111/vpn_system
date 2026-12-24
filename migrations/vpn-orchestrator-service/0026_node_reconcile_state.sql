-- vpn-orchestrator: сверка узлов по состоянию вместо повторной рассылки.
--
-- Раньше reconcile каждые 10 минут заново отправлял node_sync_user на каждого
-- пользователя каждого узла, даже если ничего не изменилось: узел на каждую
-- такую команду пересоздаёт учётку в Xray и переписывает свой state.json.
-- Чтобы отправлять команду только при реальном расхождении, оркестратору нужно
-- помнить, что он отправил последним и что узел держит на самом деле.
--
--   desired_hash     — отпечаток профилей из последней отправленной узлу
--                      команды. Пусто — команда ещё не отправлялась: первый
--                      проход после миграции отправит её один раз.
--   last_sent_at     — когда отправлена последняя команда. Подтверждение узла
--                      (last_synced_at) старше этого времени означает, что
--                      команда ещё в пути или потеряна.
--   applied_profiles — сколько профилей узел держит сам (applied_users из
--                      heartbeat). NULL — узел ещё не сообщал.
--
-- Значения по умолчанию не переписывают таблицу, прежний код с новыми
-- столбцами работает. Идемпотентно.

ALTER TABLE vpn_user_node_credentials
    ADD COLUMN IF NOT EXISTS desired_hash TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS last_sent_at TIMESTAMPTZ NULL;

ALTER TABLE vpn_servers
    ADD COLUMN IF NOT EXISTS applied_profiles INTEGER NULL;

COMMENT ON COLUMN vpn_user_node_credentials.desired_hash IS
    'Fingerprint of the profiles in the last sync command sent to the node; empty = nothing sent yet';
COMMENT ON COLUMN vpn_user_node_credentials.last_sent_at IS
    'When the last sync command for this credential was sent to the node';
COMMENT ON COLUMN vpn_servers.applied_profiles IS
    'Profiles the node reports as applied (heartbeat applied_users); NULL = not reported yet';
