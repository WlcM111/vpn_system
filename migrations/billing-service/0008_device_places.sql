-- billing: места под устройства в заказе и поиск оплат без начисления.
--
-- payments.places — за какие места и на сколько дней заплачено
-- (contracts/kafka.PlacesOrder). Состав фиксируется при выставлении счёта: пока
-- его оплачивают, подписку могли продлить, и место не должно вырасти вместе с
-- ней. NULL — мест в заказе нет: так выглядят все прежние заказы.
--
-- Заказ checkout_type = 'extra_device' без мест не имеет смысла: деньги приняты,
-- а выдавать нечего. Поэтому правило держит и база.
--
-- ОТКАТ. Прежний код столбец не читает, а команды на покупку мест не знает.
-- Уже оплаченные места применит новая версия, когда вернётся: воркер
-- repeatLostPayments находит оплату без начисления. Идемпотентно.

ALTER TABLE payments
    ADD COLUMN IF NOT EXISTS places JSONB NULL;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'chk_payments_places') THEN
        ALTER TABLE payments
            ADD CONSTRAINT chk_payments_places
            CHECK (checkout_type <> 'extra_device' OR COALESCE(jsonb_array_length(places -> 'items'), 0) > 0) NOT VALID;
    END IF;
END $$;
ALTER TABLE payments VALIDATE CONSTRAINT chk_payments_places;

COMMENT ON COLUMN payments.places IS
    'Device places paid by this order: {"items":[{"id","days"}],"until"}; NULL when there are none';

-- Недавние оплаты: сверка «оплачено — начислено» и отчёты.
CREATE INDEX IF NOT EXISTS idx_payments_paid_at
    ON payments (paid_at) WHERE paid_at IS NOT NULL;

-- Повтор события об оплате, которая не превратилась в дни или место.
ALTER TABLE payments
    ADD COLUMN IF NOT EXISTS grant_retry_at TIMESTAMPTZ NULL,
    ADD COLUMN IF NOT EXISTS grant_retries INTEGER NOT NULL DEFAULT 0;

COMMENT ON COLUMN payments.grant_retry_at IS
    'When to repeat the payment event if nothing has been granted for it yet (billing.RepeatLostPayments)';
