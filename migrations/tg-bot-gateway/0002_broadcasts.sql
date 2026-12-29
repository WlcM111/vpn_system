-- tg-bot-gateway: рассылка всем пользователям бота с журналом доставки.
--
-- Ручка /internal/broadcast держит список получателей в памяти: перезапуск бота
-- обрывает рассылку, отказ Telegram по частоте (429) теряет сообщение, а повтор
-- отправляет его всем заново. Здесь получатель — строка, и сообщение уходит ему
-- не больше одного раза:
--   pending → sending → sent
--                     → rejected   Telegram точно отказал: бот заблокирован,
--                                  аккаунт удалён (reason)
--                     → uncertain  ответ потерян, сообщение могло дойти;
--                                  повтора не будет
--                     → pending    Telegram точно не принял: частота, нет связи
--           → expired              срок рассылки вышел раньше
--
-- Рассылку создаёт scripts/broadcast.sh, отправляет бот
-- (internal/tg_bot_gateway/broadcast_queue.go). Кнопка buy_button открывает выбор
-- тарифа; пустая — без кнопки.
--
-- На telegram_users ссылки нет: эта таблица создаётся позже, в миграциях
-- user-subscription. Прежний код таблиц не читает. Идемпотентно.

CREATE TABLE IF NOT EXISTS bot_broadcasts (
    name       TEXT        PRIMARY KEY,
    message    TEXT        NOT NULL,
    buy_button TEXT        NOT NULL DEFAULT '',
    status     TEXT        NOT NULL DEFAULT 'active',
    -- Почему рассылка остановлена: Telegram не принял само сообщение.
    error      TEXT        NOT NULL DEFAULT '',
    expires_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT chk_bot_broadcasts_name CHECK (name ~ '^[a-z0-9][a-z0-9._:-]{0,95}$'),
    CONSTRAINT chk_bot_broadcasts_message CHECK (char_length(message) BETWEEN 1 AND 4000),
    CONSTRAINT chk_bot_broadcasts_button CHECK (char_length(buy_button) <= 60),
    CONSTRAINT chk_bot_broadcasts_status CHECK (status IN ('active', 'stopped', 'done'))
);

CREATE TABLE IF NOT EXISTS bot_broadcast_recipients (
    broadcast   TEXT        NOT NULL REFERENCES bot_broadcasts (name),
    telegram_id BIGINT      NOT NULL,
    status      TEXT        NOT NULL DEFAULT 'pending',
    reason      TEXT        NOT NULL DEFAULT '',
    message_id  BIGINT      NULL,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now(),

    PRIMARY KEY (broadcast, telegram_id),
    CONSTRAINT chk_bot_broadcast_recipients_status
        CHECK (status IN ('pending', 'sending', 'sent', 'rejected', 'uncertain', 'expired'))
);

CREATE INDEX IF NOT EXISTS idx_bot_broadcast_recipients_open
    ON bot_broadcast_recipients (broadcast, telegram_id) WHERE status IN ('pending', 'sending');

COMMENT ON TABLE bot_broadcast_recipients IS
    'One message per user and broadcast: PRIMARY KEY (broadcast, telegram_id) is the deduplication';
