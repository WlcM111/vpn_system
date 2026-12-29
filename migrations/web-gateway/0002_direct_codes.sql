-- web-gateway: код в Telegram приходит сразу, без перехода по ссылке.
--
-- Человек вводит на сайте имя в Telegram, сайт просит бота отправить код, а
-- бот находит владельца имени среди своих пользователей и пишет ему. Ссылка на
-- бота остаётся запасным путём: первым писать незнакомому человеку Telegram
-- ботам не разрешает.
--
-- Сайт не знает, нашёлся ли получатель, и показать это не может: пауза и число
-- повторов считаются от просьбы (asked_at, asks), а не от отправки. Иначе по
-- форме входа можно было бы узнать, кто пользуется House VPN.
--
-- Прежний код эти столбцы не читает, значения по умолчанию ему подходят: откат
-- данных не требует. Идемпотентно.

ALTER TABLE web_auth_challenges
    ADD COLUMN IF NOT EXISTS direct   BOOLEAN     NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS asked_at TIMESTAMPTZ NULL,
    ADD COLUMN IF NOT EXISTS asks     INTEGER     NOT NULL DEFAULT 0,
    -- На какую по счёту просьбу бот уже ответил: повтор сообщения Kafka не
    -- выпускает второй код.
    ADD COLUMN IF NOT EXISTS answered INTEGER     NOT NULL DEFAULT 0,
    -- telegram_id выбран по имени, а не переходом по ссылке. Если ссылку
    -- откроет другой Telegram (в имени ошиблись), запрос переходит к нему.
    ADD COLUMN IF NOT EXISTS picked   BOOLEAN     NOT NULL DEFAULT FALSE;

COMMENT ON COLUMN web_auth_challenges.username_hint IS
    'Name typed on the site. The bot uses it only to choose whom to send the code to; the account is defined by the confirmed Telegram id';
