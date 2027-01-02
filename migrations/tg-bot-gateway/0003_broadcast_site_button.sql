-- tg-bot-gateway: кнопка «Открыть сайт» в рассылке.
--
-- Адрес в базе не хранится: бот подставляет свой WEB_PUBLIC_URL, поэтому кнопка
-- не разойдётся с настройками. Пустая строка — без кнопки.
--
-- ОТКАТ. Прежний бот столбец не читает: начатая рассылка уйдёт без этой кнопки,
-- ссылка в тексте останется. Идемпотентно.

ALTER TABLE bot_broadcasts ADD COLUMN IF NOT EXISTS site_button TEXT NOT NULL DEFAULT '';

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'bot_broadcasts'::regclass AND conname = 'chk_bot_broadcasts_site_button'
    ) THEN
        ALTER TABLE bot_broadcasts ADD CONSTRAINT chk_bot_broadcasts_site_button CHECK (char_length(site_button) <= 60);
    END IF;
END $$;
