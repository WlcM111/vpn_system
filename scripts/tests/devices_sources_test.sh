#!/usr/bin/env bash
# Тесты scripts/devices.sh и scripts/sources.sh.
#
#   bash scripts/tests/devices_sources_test.sh        # нужен docker
#
# Скрипты работают с настоящей PostgreSQL: во временном контейнере применяются
# все миграции проекта.

set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
DB="devices-test-$$"
WORK="$(mktemp -d)"
PASS=0
FAIL=0
cleanup() {
	docker rm -f "$DB" >/dev/null 2>&1
	rm -rf -- "$WORK"
}
trap cleanup EXIT

sql() { docker exec -i "$DB" psql -X -q -At -v ON_ERROR_STOP=1 -U vpn -d vpn_platform "$@"; }

docker run -d --name "$DB" -e POSTGRES_USER=vpn -e POSTGRES_PASSWORD=vpn -e POSTGRES_DB=vpn_platform \
	postgres:16-alpine >/dev/null || exit 1
for _ in $(seq 1 60); do
	[ "$(docker logs "$DB" 2>&1 | grep -c 'database system is ready to accept connections')" -ge 2 ] && break
	sleep 0.5
done
for service in platform billing-service tg-bot-gateway user-subscription-service vpn-orchestrator-service \
	crypto-billing-service web-gateway; do
	for f in "$ROOT/migrations/$service"/*.sql; do
		sql <"$f" >/dev/null 2>"$WORK/migration" || {
			cat "$WORK/migration"
			echo "миграция не применена: $f"
			exit 1
		}
	done
done

check() { # название, условие уже вычислено: ok|текст
	if [ "$2" = ok ]; then
		PASS=$((PASS + 1))
		printf 'ok    %s\n' "$1"
	else
		FAIL=$((FAIL + 1))
		printf 'FAIL  %s\n%s\n' "$1" "$2"
	fi
}
run() { # скрипт, аргументы
	local script="$1"
	shift
	OUT="$(bash "$ROOT/scripts/$script" "$@" --postgres-container "$DB" 2>&1)"
	RC=$?
	# Таблицы сравниваются без выравнивания.
	LINES_OUT="$(sed -E 's/[[:space:]]*\|[[:space:]]*/|/g; s/^[[:space:]]+//; s/[[:space:]]+$//' <<<"$OUT")"
}
expect() { # название, код, строки, которые должны быть в выводе…
	local name="$1" code="$2" got=ok want
	shift 2
	[ "$RC" -eq "$code" ] || got="код $RC, ожидался $code: $OUT"
	for want in "$@"; do
		[ "$got" != ok ] || grep -qF -- "$want" <<<"$LINES_OUT" || got="нет «$want» в выводе: $OUT"
	done
	check "$name" "$got"
}
equal() { # название, получено, ожидалось
	if [ "$2" = "$3" ]; then check "$1" ok; else check "$1" "получено «$2», ожидалось «$3»"; fi
}

WEB=4503599627370501 # аккаунты сайта начинаются с 2^52
sql <<SQL
INSERT INTO telegram_users (telegram_id, username) VALUES (101, 'Anna'), (102, 'boris'), (103, ''), (104, 'dina'); -- аккаунты создаёт триггер
UPDATE accounts SET email = 'dina@example.com', email_key = 'dina@example.com', email_verified_at = now() WHERE account_id = 104;
INSERT INTO accounts (account_id, merged_into) VALUES ($WEB, 104);
INSERT INTO user_subscriptions (telegram_id, status, trial_used, expires_at) VALUES (101, 'active', true, now() + interval '40 days'),
    (102, 'trial', true, now() + interval '3 days'), (104, 'active', false, now() + interval '10 days');
INSERT INTO subscription_devices (account_id, kind, hwid_hash, status, status_reason, app, app_version, os, model, added_at, last_traffic_at) VALUES
    (101, 'app', repeat('a1', 32), 'active', '', 'Happ', '4.5', 'iOS', 'iPhone 15', now(), now()),
    (101, 'app', repeat('b2', 32), 'waiting', 'limit', 'INCY', '', 'Android', '', NULL, NULL),
    (101, 'shared', NULL, 'active', '', '', '', '', '', now(), now()),
    (102, 'app', repeat('c3', 32), 'blocked', 'owner', 'Happ', '', 'Windows', '', now(), NULL);
INSERT INTO subscription_device_places (account_id, paid_until, renew, created_payment_id) VALUES (101, now() + interval '20 days', false, 'pay-1');
INSERT INTO subscription_device_log (account_id, device_id, action, actor) VALUES (101, 1, 'connected', 'app'), (101, NULL, 'limit_notice', 'app');
SQL

# --- Устройства -------------------------------------------------------------
run devices.sh status
expect "D1 сводка" 0 "Общий ключ работает до" "Им ещё пользуются: 1" "подключено|1|1" "ждёт места|1|1" "отключено владельцем|1|1" "1|1|0" "1|0|0|1|0"
run devices.sh show @anna
expect "D2 человек по имени" 0 "Аккаунт 101 (@Anna). Подписка: active до" "Мест: 5 + 1 платных." "iPhone 15 iOS|Happ 4.5|A1A1|подключено" \
	"Android|INCY|B2B2|ждёт места: мест нет" "прежний общий ключ" "нет, убрано" "limit_notice"
run devices.sh show DINA@example.com
expect "D3 по почте, без учёта регистра" 0 "Аккаунт 104 (@dina), dina@example.com. Подписка: active" "Мест: 5."
run devices.sh show "$WEB"
expect "D4 объединённый аккаунт ведёт к оставшемуся" 0 "Аккаунт 104"
run devices.sh show 999
expect "D5 нет такого человека" 1 "аккаунт «999» не найден"
run devices.sh show "1' OR '1'='1"
expect "D6 чужой текст в запрос не попадает" 1 "не номер, не @имя и не почта"
new="$(date -u -d '+60 days' +%F)"
run devices.sh deadline "$new"
expect "D7 срок общего ключа меняется" 0 "включительно (по Москве)"
equal "D8 общий ключ работает до конца названного дня" \
	"$(sql -c "SELECT to_char(shared_until AT TIME ZONE INTERVAL '03:00', 'YYYY-MM-DD HH24:MI') FROM subscription_device_policy")" \
	"$(date -u -d "$new +1 day" +%F) 00:00"
for bad in "2020-01-01|не раньше завтрашнего" "2999-01-01|больше года" "2027-02-31|не существует" "завтра|ГГГГ-ММ-ДД"; do
	run devices.sh deadline "${bad%%|*}"
	expect "D9 срок «${bad%%|*}» отклонён" 1 "${bad#*|}"
done
sql -c "UPDATE subscription_device_policy SET shared_until = now() - interval '1 minute'"
run devices.sh deadline "$new"
expect "D10 вышедший срок не продлевается" 1 "сменой даты их не вернуть"
run devices.sh
expect "D11 без команды — подсказка" 2 "Использование:"

# --- Источники --------------------------------------------------------------
printf 'WEB_BOT_USERNAME="example_bot"\nWEB_PUBLIC_URL='\''https://house.example.test'\''\n' >"$WORK/.env"
run sources.sh list
expect "I1 меток ещё нет" 0 "Меток нет"
run sources.sh add TgAds "Канал «Техника»: 'пост' № 1" --env-file "$WORK/.env"
expect "I2 метка и обе ссылки" 0 "https://t.me/example_bot?start=s_tgads" "https://house.example.test/?from=tgads"
run sources.sh add tgads "Канал про технику" --env-file "$WORK/.env"
run sources.sh list --env-file "$WORK/.env"
expect "I3 переименование не плодит метки" 0 "tgads — Канал про технику"
equal "I4 метка одна" "$(sql -c 'SELECT count(*) FROM traffic_sources')" 1
for bad in "ref_x" "s_x" "v_1" "привет" "-a" "$(printf 'a%.0s' {1..33})"; do
	run sources.sh add "$bad" "Название"
	expect "I5 код «$bad» отклонён" 1 "код"
done

sql <<SQL
DELETE FROM account_sources;
INSERT INTO account_sources (account_id, kind, source, channel, page, is_first, first_at, last_at) VALUES
    (101, 'link', 'tgads', 'bot', '', true, now() - interval '3 days', now()),
    (102, 'referral', 'ABCD1234', 'bot', '', true, now() - interval '2 days', now()),
    (103, 'unknown', '', 'bot', '', true, now() - interval '90 days', now()),
    (104, 'direct', '', 'bot', '', true, now() - interval '1 day', now()),
    ($WEB, 'link', 'tgads', 'site', '/', true, now() - interval '5 days', now()),
    (104, 'site', 'example.org', 'site', '/', false, now(), now());
INSERT INTO source_visits (day, kind, source, visits) VALUES (current_date, 'link', 'tgads', 40), (current_date, 'site', 'example.org', 7);
INSERT INTO payments (order_id, telegram_id, checkout_type, status, amount_value, currency, idempotence_key) VALUES
    ('o1', 101, 'subscription_purchase', 'succeeded', 89, 'RUB', 'k1'), ('o2', 101, 'subscription_purchase', 'succeeded', 249, 'RUB', 'k2'),
    ('o3', $WEB, 'subscription_purchase', 'succeeded', 439, 'RUB', 'k3'), ('o4', 102, 'subscription_purchase', 'pending', 89, 'RUB', 'k4');
SQL
run sources.sh report
expect "I6 отчёт за 30 дней" 0 "метка|tgads — Канал про технику|40|2|1|1|1|2|777.00|100%" "приглашение друга||—|1|1|0|1|0|0|0%" "другой сайт|example.org|7|0|0|0|0|0|0|—"
check "I7 объединённый человек посчитан один раз, по первому приходу" "$(grep -q 'без метки' <<<"$OUT" && echo "$OUT" || echo ok)"
check "I8 пришедшие раньше периода не попали" "$(grep -q 'до начала учёта' <<<"$OUT" && echo "$OUT" || echo ok)"
run sources.sh report all
expect "I9 отчёт за всё время" 0 "до начала учёта||—|1|1|0|0|0|0|0%"
run sources.sh report 0
expect "I10 неверный период" 1 "целым числом"
run sources.sh who dina@example.com
expect "I11 откуда человек: первый приход и переходы" 0 "Аккаунт 104" "пришёл отсюда|метка|tgads — Канал про технику||сайт|/|" "переходил позже|без метки" "переходил позже|другой сайт|example.org"
run sources.sh who @nobody
expect "I12 нет такого человека" 1 "не найден"

printf '\nPASS=%d FAIL=%d\n' "$PASS" "$FAIL"
[ "$FAIL" = 0 ]
