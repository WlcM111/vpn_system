-- user-subscription: объединение двух аккаунтов одного человека.
--
-- Человек оформил подписку в боте и отдельно — на сайте по почте. Раньше такие
-- аккаунты связать было нельзя, если права есть у обоих. Правило владельца:
-- объединяем, когда платная подписка действует не больше чем у одного; если у
-- обоих — нельзя. Как складываются права, описано в internal/merge и
-- docs/adr/0009-merging-two-accounts.md.
--
--   account_merges                  — журнал: кто с кем, что было у каждого и
--                                     сколько дней прибавилось. Объединение
--                                     необратимо, и по этой записи поддержка
--                                     объясняет, откуда взялся новый срок.
--   account_link_conflicts.reason   — почему объединить не удалось.
--
-- Прежний код эти столбцы и таблицу не читает. Идемпотентно.

CREATE TABLE IF NOT EXISTS account_merges (
    id              BIGSERIAL   PRIMARY KEY,
    from_account_id BIGINT      NOT NULL UNIQUE REFERENCES accounts (account_id),
    to_account_id   BIGINT      NOT NULL REFERENCES accounts (account_id),
    -- Сколько прибавилось к сроку и сколько пробного времени не прибавилось:
    -- пробный период один на человека.
    added           INTERVAL    NOT NULL DEFAULT '0',
    trial_dropped   INTERVAL    NOT NULL DEFAULT '0',
    -- Состояние обоих до объединения и что перенесено.
    details         JSONB       NOT NULL,
    merged_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT chk_account_merges_pair CHECK (from_account_id <> to_account_id)
);
CREATE INDEX IF NOT EXISTS idx_account_merges_to ON account_merges (to_account_id);

COMMENT ON TABLE account_merges IS
    'Append-only ledger of merged accounts: what each side had and what was added';

ALTER TABLE account_link_conflicts
    ADD COLUMN IF NOT EXISTS reason TEXT NOT NULL DEFAULT '';
