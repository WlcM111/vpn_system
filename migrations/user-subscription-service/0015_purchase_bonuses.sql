-- user-subscription: бонус за покупку — дополнительные дни к оплаченному тарифу.
--
-- Для каждого из четырёх тарифов задан свой бонус: один из четырёх сроков — 30,
-- 90, 180 или 360 дней. Акцию включает и выключает владелец
-- (scripts/purchase_bonus.sh, docs/purchase-bonus.md).
--
-- Строка — условия на отрезке времени. Изменить их — закрыть строку и открыть
-- новую: видно, что действовало в момент покупки. Отрезки не пересекаются
-- (ex_purchase_bonuses_period), поэтому условия в каждый момент одни.
--
-- Начисление — запись subscription_grants с источником 'promo'. Её ключ:
--   once_per_account — кампания: один бонус на аккаунт за всю акцию;
--   иначе            — кампания и платёж: бонус за каждую покупку.
-- По умолчанию один раз: иначе шесть покупок по 30 дней за 89 ₽ давали бы год за
-- 534 ₽ при цене годового тарифа 799 ₽.
--
-- ОТКАТ. Прежний код таблицу не читает и бонусов не начисляет, а начисленные
-- дни остаются в сроке подписки. Идемпотентно.

CREATE TABLE IF NOT EXISTS purchase_bonuses (
    id               BIGSERIAL   PRIMARY KEY,
    campaign         TEXT        NOT NULL,
    -- Название видят пользователи: баннер на сайте, сообщения бота.
    title            TEXT        NOT NULL,
    starts_at        TIMESTAMPTZ NOT NULL,
    ends_at          TIMESTAMPTZ NOT NULL,
    monthly_days     INTEGER     NOT NULL,
    quarterly_days   INTEGER     NOT NULL,
    semiannual_days  INTEGER     NOT NULL,
    annual_days      INTEGER     NOT NULL,
    once_per_account BOOLEAN     NOT NULL DEFAULT TRUE,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT chk_purchase_bonuses_campaign CHECK (campaign ~ '^[a-z0-9][a-z0-9._-]{0,47}$'),
    -- Без знаков разметки: название вставляется в сообщения Telegram.
    CONSTRAINT chk_purchase_bonuses_title CHECK (title ~ '^[^]*_`[<>&{}[:cntrl:]]{1,60}$' AND title = btrim(title)),
    CONSTRAINT chk_purchase_bonuses_period CHECK (starts_at <= ends_at),
    CONSTRAINT chk_purchase_bonuses_days CHECK (
        monthly_days IN (30, 90, 180, 360) AND quarterly_days IN (30, 90, 180, 360)
        AND semiannual_days IN (30, 90, 180, 360) AND annual_days IN (30, 90, 180, 360)),
    CONSTRAINT ex_purchase_bonuses_period EXCLUDE USING gist (tstzrange(starts_at, ends_at) WITH &&)
);

COMMENT ON TABLE purchase_bonuses IS
    'Terms of the purchase bonus over time: extra days per plan; managed by scripts/purchase_bonus.sh';

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'subscription_grants'::regclass AND conname = 'chk_subscription_grants_source'
          AND pg_get_constraintdef(oid) LIKE '%promo%'
    ) THEN
        ALTER TABLE subscription_grants DROP CONSTRAINT IF EXISTS chk_subscription_grants_source;
        ALTER TABLE subscription_grants ADD CONSTRAINT chk_subscription_grants_source
            CHECK (source IN ('trial', 'paid', 'referral', 'admin', 'promo'));
    END IF;
END $$;
