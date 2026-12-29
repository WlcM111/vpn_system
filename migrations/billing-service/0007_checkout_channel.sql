-- billing: канал заказа (бот или сайт) и результат команды оплаты для сайта.
--
-- На сайте разрешена оплата только через Platega. Канал ставит сервис, который
-- публикует команду (tg-bot-gateway или web-gateway), из запроса браузера он не
-- берётся. Ограничение chk_payments_web_provider держит правило и в базе: даже
-- ошибка в коде не создаст веб-заказ другого провайдера.
--
-- billing_checkout_requests — ответ биллинга на команду. Боту результат уходит
-- сообщением, а сайту нужно показать его в открытой странице: он читает строку
-- по command_id. Повтор команды строку не меняет.
--
-- Прежний код с этими столбцами работает: channel заполняется значением по
-- умолчанию. Все существующие заказы — из бота. Идемпотентно.

ALTER TABLE payments
    ADD COLUMN IF NOT EXISTS channel TEXT NOT NULL DEFAULT 'bot';

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'chk_payments_channel') THEN
        ALTER TABLE payments
            ADD CONSTRAINT chk_payments_channel
            CHECK (channel IN ('bot', 'web')) NOT VALID;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'chk_payments_web_provider') THEN
        ALTER TABLE payments
            ADD CONSTRAINT chk_payments_web_provider
            CHECK (channel <> 'web' OR provider = 'platega') NOT VALID;
    END IF;
END $$;
ALTER TABLE payments VALIDATE CONSTRAINT chk_payments_channel;
ALTER TABLE payments VALIDATE CONSTRAINT chk_payments_web_provider;

COMMENT ON COLUMN payments.channel IS
    'Where the order was started: bot | web. Web orders are Platega-only (chk_payments_web_provider)';

-- История заказов на сайте: последние заказы одного пользователя.
CREATE INDEX IF NOT EXISTS idx_payments_telegram_created
    ON payments (telegram_id, created_at DESC);

CREATE TABLE IF NOT EXISTS billing_checkout_requests (
    command_id  TEXT        PRIMARY KEY,
    telegram_id BIGINT      NOT NULL,
    order_id    TEXT        NULL,
    outcome     TEXT        NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT chk_billing_checkout_outcome
        CHECK (outcome IN ('created', 'reused', 'in_flight', 'unavailable', 'rejected')),
    -- Заказ есть у всех исходов, кроме отказов до его создания.
    CONSTRAINT chk_billing_checkout_order
        CHECK ((order_id IS NULL) = (outcome IN ('unavailable', 'rejected')))
);

CREATE INDEX IF NOT EXISTS idx_billing_checkout_requests_created
    ON billing_checkout_requests (created_at);

COMMENT ON TABLE billing_checkout_requests IS
    'Outcome of web checkout commands, read by web-gateway by command_id';

-- Сверка незавершённых платежей YooKassa (см. ReconcileYooKassa) использует
-- уже существующий next_check_at. Платежам, которые ещё ждут оплаты, ставится
-- ближайшая проверка: их уведомления могли потеряться.
UPDATE payments
SET next_check_at = now() + interval '1 minute'
WHERE provider = 'yookassa'
  AND status IN ('pending', 'waiting_for_capture')
  AND payment_id <> ''
  AND next_check_at IS NULL
  AND created_at > now() - interval '7 days';
