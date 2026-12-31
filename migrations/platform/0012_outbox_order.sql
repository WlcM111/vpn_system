-- platform: события одного ключа публикуются строго по порядку.
--
-- Публикатор берёт событие, только если перед ним нет неопубликованного события
-- того же топика и ключа (internal/common/outbox). Индекс — для этой проверки и
-- содержит только очередь: история опубликованного в него не попадает.
-- Идемпотентно; прежний код с индексом работает как раньше.

CREATE INDEX IF NOT EXISTS idx_event_outbox_chain
    ON event_outbox (topic, message_key, id)
    WHERE status IN ('pending', 'retry', 'processing');
