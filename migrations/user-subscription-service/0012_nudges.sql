-- user-subscription: помощь с подключением и подсказки пробного периода.
--
-- access_first_issues — момент первой выдачи доступа: активация пробного
-- периода, первая оплата, реферальные или бонусные дни. Записывается один раз
-- и больше не меняется, поэтому повторное нажатие «Получить ссылку» отсчёт не
-- перезапускает.
--
-- user_nudges — одно сообщение одному аккаунту по одному поводу
-- (uq_user_nudges). Строка проходит состояния:
--   scheduled → queued → sending → sent
--                                → uncertain  отправка оборвалась, результат
--                                             неизвестен; повтора не будет
--             → skipped                       сообщение больше не нужно (reason)
-- Время — UTC, отсчёт от anchor_at:
--   no_traffic  — через 1 час после первой выдачи, актуально 6 часов;
--   trial_day3  — через 48 часов после активации триала, актуально сутки;
--   trial_day5  — через 96 часов, актуально сутки.
--
-- ПЕРВЫЙ ЗАПУСК. Для существующих пользователей заносится только факт первой
-- выдачи. Сообщения планируются лишь тем, у кого срок ещё впереди: прошедшие
-- подсказки никому не уходят. Идемпотентно.

CREATE TABLE IF NOT EXISTS access_first_issues (
    account_id     BIGINT      PRIMARY KEY REFERENCES accounts (account_id),
    issued_at      TIMESTAMPTZ NOT NULL,
    source         TEXT        NOT NULL,
    -- Сколько байт уже было на узлах в этот момент (обычно 0).
    baseline_bytes BIGINT      NOT NULL DEFAULT 0,
    CONSTRAINT chk_access_first_issues_source
        CHECK (source IN ('trial', 'paid', 'referral', 'admin', 'history')),
    CONSTRAINT chk_access_first_issues_baseline CHECK (baseline_bytes >= 0)
);

CREATE TABLE IF NOT EXISTS user_nudges (
    id            BIGSERIAL   PRIMARY KEY,
    account_id    BIGINT      NOT NULL REFERENCES accounts (account_id),
    kind          TEXT        NOT NULL,
    -- 'first_access' или 'trial:<id записи subscription_grants>'.
    ref_key       TEXT        NOT NULL,
    anchor_at     TIMESTAMPTZ NOT NULL,
    due_at        TIMESTAMPTZ NOT NULL,
    expires_at    TIMESTAMPTZ NOT NULL,
    next_check_at TIMESTAMPTZ NOT NULL,
    status        TEXT        NOT NULL DEFAULT 'scheduled',
    reason        TEXT        NOT NULL DEFAULT '',
    checks        INTEGER     NOT NULL DEFAULT 0,
    message_id    BIGINT      NULL,
    sent_at       TIMESTAMPTZ NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT uq_user_nudges UNIQUE (account_id, kind, ref_key),
    CONSTRAINT chk_user_nudges_kind CHECK (kind IN ('no_traffic', 'trial_day3', 'trial_day5')),
    CONSTRAINT chk_user_nudges_status
        CHECK (status IN ('scheduled', 'queued', 'sending', 'sent', 'uncertain', 'skipped')),
    CONSTRAINT chk_user_nudges_window CHECK (anchor_at <= due_at AND due_at < expires_at)
);

CREATE INDEX IF NOT EXISTS idx_user_nudges_due
    ON user_nudges (next_check_at) WHERE status = 'scheduled';
CREATE INDEX IF NOT EXISTS idx_user_nudges_in_progress
    ON user_nudges (updated_at) WHERE status IN ('queued', 'sending');

COMMENT ON TABLE user_nudges IS
    'One-time bot messages: connection help and trial tips; UNIQUE(account_id, kind, ref_key) is the deduplication';

-- Факт первой выдачи для тех, кто уже пользовался сервисом.
INSERT INTO access_first_issues (account_id, issued_at, source)
SELECT us.telegram_id,
       COALESCE((SELECT min(g.granted_at) FROM subscription_grants g WHERE g.telegram_id = us.telegram_id),
                us.started_at, us.created_at),
       'history'
FROM user_subscriptions us
WHERE us.status <> 'none' OR us.trial_used OR us.started_at IS NOT NULL
ON CONFLICT DO NOTHING;

-- Идущие пробные периоды: только подсказки, срок которых ещё не наступил.
INSERT INTO user_nudges (account_id, kind, ref_key, anchor_at, due_at, expires_at, next_check_at)
SELECT g.telegram_id, k.kind, 'trial:' || g.id, g.granted_at,
       g.granted_at + k.after, g.granted_at + k.after + interval '24 hours', g.granted_at + k.after
FROM subscription_grants g
JOIN user_subscriptions us ON us.telegram_id = g.telegram_id
CROSS JOIN (VALUES ('trial_day3', interval '48 hours'), ('trial_day5', interval '96 hours')) AS k (kind, after)
WHERE g.source = 'trial'
  AND us.status = 'trial'
  AND us.expires_at > now()
  AND g.granted_at + k.after > now()
ON CONFLICT DO NOTHING;

-- Получившие доступ меньше часа назад: помощь с подключением ещё впереди.
INSERT INTO user_nudges (account_id, kind, ref_key, anchor_at, due_at, expires_at, next_check_at)
SELECT f.account_id, 'no_traffic', 'first_access', f.issued_at,
       f.issued_at + interval '1 hour', f.issued_at + interval '6 hours', f.issued_at + interval '1 hour'
FROM access_first_issues f
WHERE f.issued_at + interval '1 hour' > now()
ON CONFLICT DO NOTHING;
