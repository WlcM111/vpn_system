-- web-gateway: оплата мест под устройства.
--
-- web_commands.kind = 'device_checkout' — счёт за места, а не за тариф. Страница
-- оплаты по нему знает, что показывать, ещё до того, как billing создал заказ, и
-- куда вернуть человека, если счёт выставить не удалось.
--
-- Прежний код такие строки не пишет, а читает только номер и владельца: откат
-- данных не требует. Идемпотентно.

ALTER TABLE web_commands DROP CONSTRAINT IF EXISTS chk_web_commands_kind;
ALTER TABLE web_commands ADD CONSTRAINT chk_web_commands_kind
    CHECK (kind IN ('trial', 'checkout', 'device_checkout', 'rotate', 'redeem'));
