-- user-subscription: когда имя пользователя Telegram последний раз сверяли.
--
-- Сайт отправляет код владельцу введённого имени, а получателя ищет бот — по
-- telegram_users.username. Имя попадало туда, только когда человек писал боту:
-- у тех, кто пришёл до миграции 0009, его нет, у сменивших имя оно старое. Бот
-- раз в сутки спрашивает нынешнее имя у Telegram (getChat) и отмечает это здесь
-- (internal/tg_bot_gateway/name_refresh.go).
--
-- NULL — ещё не сверяли. Прежний код столбец не читает, откат данных не требует.
-- Идемпотентно.

ALTER TABLE telegram_users
    ADD COLUMN IF NOT EXISTS name_checked_at TIMESTAMPTZ NULL;
