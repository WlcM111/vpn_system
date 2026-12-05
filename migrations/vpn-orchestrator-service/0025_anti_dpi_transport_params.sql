-- vpn-orchestrator: анти-DPI параметры транспортов и мультиклиентская фрагментация.
--
-- Добавляет параметры ClientHello-фрагментации для XHTTP и Reality, строковый
-- диапазон scMaxEachPostBytes и флаг noGRPCHeader для XHTTP, а также mport и
-- интервал port-hopping для Hysteria2.
--
-- Все колонки имеют безопасные значения по умолчанию ('' / FALSE / 0),
-- поэтому существующие записи, миграции и тесты продолжают работать без
-- изменений. Идемпотентно.

ALTER TABLE vpn_xhttp_endpoints
    ADD COLUMN IF NOT EXISTS fragment_length TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS fragment_interval TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS fragment_packets TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS sc_max_each_post_bytes_expr TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS no_grpc_header BOOLEAN NOT NULL DEFAULT FALSE;

ALTER TABLE vpn_reality_endpoints
    ADD COLUMN IF NOT EXISTS fragment_length TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS fragment_interval TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS fragment_packets TEXT NOT NULL DEFAULT '';

ALTER TABLE vpn_hysteria_endpoints
    ADD COLUMN IF NOT EXISTS mport TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS hop_interval INTEGER NOT NULL DEFAULT 0;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'chk_vpn_hysteria_hop_interval'
    ) THEN
        ALTER TABLE vpn_hysteria_endpoints
            ADD CONSTRAINT chk_vpn_hysteria_hop_interval
            CHECK (hop_interval >= 0 AND hop_interval <= 3600);
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'chk_vpn_hysteria_mport'
    ) THEN
        ALTER TABLE vpn_hysteria_endpoints
            ADD CONSTRAINT chk_vpn_hysteria_mport
            CHECK (mport = '' OR mport ~ '^[0-9,-]+$');
    END IF;
END $$;

COMMENT ON COLUMN vpn_xhttp_endpoints.sc_max_each_post_bytes_expr IS
    'Диапазон scMaxEachPostBytes для XHTTP extra JSON (например, "500000-1000000"); при непустом значении перекрывает целочисленный sc_max_each_post_bytes.';
COMMENT ON COLUMN vpn_xhttp_endpoints.no_grpc_header IS
    'Передавать "noGRPCHeader": true в extra JSON для маскировки XHTTP stream-one.';
COMMENT ON COLUMN vpn_hysteria_endpoints.mport IS
    'Диапазон(ы) UDP-портов для Hysteria2 port-hopping (например, "20000-32000").';
COMMENT ON COLUMN vpn_hysteria_endpoints.hop_interval IS
    'Интервал смены UDP-порта для Hysteria2 (секунды, mportHopInt); 0 — отключено.';
