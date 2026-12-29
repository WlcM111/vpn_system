# 7. The website is a second front end to one account

**Status:** Accepted

## Context

Telegram was the only way in: the numeric Telegram ID was the user's identity
and, at the same time, the key of every table, every Kafka command and every
credential on the nodes. A website has to let people sign up by email without
Telegram, let bot users sign in with their Telegram name, and show both of them
the same subscription, link, payments and referrals.

Four things made this more than a new user interface:

- a Telegram ID cannot be invented for an email user, yet everything
  downstream is keyed by it;
- a Telegram username is not an identity — it changes, and the freed name can
  be taken by somebody else;
- the bot and the site must not become two implementations of the same business
  rules;
- YooKassa may only ever be offered in the bot, Platega only on the site, and a
  browser must not be able to talk its way around that.

## Decision

**One account, the old key.** `accounts` holds the internal id, the confirmed
Telegram ID and the confirmed email as three separate fields. The columns and
message fields named `telegram_id` keep their name and values and now mean
*account id*: for everyone who came from Telegram the two numbers are equal,
so no existing row, credential or in-flight command changes. Accounts born on
the site get ids from a sequence that starts at 2^52 + 1 — Telegram documents
its ids as at most 52 bits long, so the two ranges cannot meet.
`accounts.telegram_id` is the only valid address for a message.

**A name finds, only the ID confirms.** The Telegram name typed on the site
starts a sign-in request and nothing else: the answer is the same whether the
name exists or not. The bot sends a one-time code to the chat of whoever holds
that name now — it asks Telegram before writing, because the stored name may
have changed hands — and the code is accepted only by the browser that started
the request. Reading the code in one's own chat is the proof; the name merely
picks the recipient, so a wrong or stale name can send a message to nobody or to
its present owner, never sign anyone in to somebody else's account.

The bot may only write to people who have started it. For everybody else, and
for people without a name, the request is delivered through a deep link: the bot
takes the numeric ID from the authenticated update and answers with the code.
Since anybody can type anybody's name, messages by name are limited per name,
per network and in total; beyond the limit the site falls back to the link.

**`web-gateway` is a gateway, like the bot.** It serves the pages and an API for
the browser, decides who is asking (session), and publishes the same Kafka
commands the bot does. Trial, payment, extension and referral rules stay in
their services. Shared texts and lists — plans, legal documents, client
applications, referral terms — moved into packages both front ends import.

**The channel travels with the order.** `web-gateway` stamps `channel: "web"`
into the checkout command; billing refuses any provider but Platega for it and
stores the channel in the payment, so an old bot order cannot be resumed from
the site either. The API has no field for a provider.

**Two accounts are never merged silently.** Linking an identity to an empty
account absorbs it. If both accounts have rights, both stay as they are, the
case is recorded in `account_link_conflicts` and the person is given its
number: the project has no rule for adding up two sets of rights, and inventing
one would cost somebody money.

**Codes and sessions live in PostgreSQL.** Codes are stored as keyed hashes
bound to purpose, recipient, request and browser, and are spent atomically. The
session cookie is opaque; the table keeps only its hash. In this stack Redis is
an optional cache that the subscription feed can live without; losing codes and
attempt counters with it would weaken sign-in.

## Alternatives considered

- *A new surrogate key everywhere.* Cleaner on paper; it means rewriting every
  table, command and node credential of a running service in one step, with no
  way to roll the code back alone.
- *Telegram Login Widget.* It would put a third-party script on the sign-in
  page and still not cover people who type a name or sign in on another
  device.
- *Letting the site call the services over HTTP.* A second way in next to
  Kafka, without the outbox and inbox guarantees the first one has.

## Consequences

- The name `telegram_id` in tables and messages is now misleading. Comments on
  the columns and in the contracts say what it holds; renaming it is a separate
  job with no user-visible benefit.
- Migrations only add tables, columns and a trigger that creates the account of
  a new Telegram user. The previous version of every service keeps working on
  the new schema, which is what makes the rollback safe.
- The bot and the site share one secret (`HOUSE_WEB_SECRET`). Changing it signs
  everybody out of the site and cancels codes that are still on their way.
- The site depends on one more provider, smtp.bz, for sign-in letters. When it
  is down, signing in through Telegram still works.
- Merging two paid accounts stays a manual decision until the owner sets a rule.
