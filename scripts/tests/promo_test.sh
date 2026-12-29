#!/usr/bin/env bash
# Тесты scripts/purchase_bonus.sh и scripts/broadcast.sh.
#
#   bash scripts/tests/promo_test.sh        # нужен docker
#
# Скрипты работают с настоящей PostgreSQL: во временном контейнере применяются
# все миграции проекта. Бота заменяет функция bot: сообщений никто не получает.

set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
DB="promo-test-$$"
WORK="$(mktemp -d)"
PASS=0
FAIL=0
BOT_PID=""
cleanup() {
	[ -z "$BOT_PID" ] || kill "$BOT_PID" 2>/dev/null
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
# expect НАЗВАНИЕ КОД ТЕКСТ — сверяет код возврата и вывод последнего run.
expect() {
	local got=ok
	if [ "$RC" -ne "$2" ]; then
		got="код $RC, ожидался $2: $OUT"
	elif ! grep -qF -- "$3" <<<"$OUT"; then
		got="нет «$3» в выводе: $OUT"
	fi
	check "$1" "$got"
}
run() { # ввод, скрипт, аргументы
	local input="$1" script="$2"
	shift 2
	OUT="$(printf '%s\n' "$input" | bash "$ROOT/scripts/$script" "$@" --postgres-container "$DB" 2>&1)"
	RC=$?
}
equal() { # название, получено, ожидалось
	if [ "$2" = "$3" ]; then check "$1" ok; else check "$1" "получено «$2», ожидалось «$3»"; fi
}

UNTIL="$(date -u -d '+5 days' +%F)"
bonus=(on --campaign newyear-2027 --title "Новогодняя акция" --until "$UNTIL")
terms="SELECT count(*) || ':' || COALESCE(string_agg(concat_ws('/', monthly_days, quarterly_days, semiannual_days, annual_days, once_per_account), ' '), '')
       FROM purchase_bonuses WHERE starts_at <= now() AND now() < ends_at"

# --- Бонус за покупку -------------------------------------------------------
run "" purchase_bonus.sh status
expect "B1 акции ещё не было" 0 "Сейчас акции нет."
run "" purchase_bonus.sh "${bonus[@]}" --dry-run
expect "B2 предпросмотр ничего не меняет" 0 "ничего не изменено"
equal "B3 после предпросмотра и отказа условий нет" "$(run "нет" purchase_bonus.sh "${bonus[@]}"; sql -c "$terms")" "0:"
run "да" purchase_bonus.sh "${bonus[@]}"
expect "B4 базовый режим включается" 0 "Акция включена"
equal "B5 базовый режим: 30 дней к каждому тарифу, один раз на аккаунт" "$(sql -c "$terms")" "1:30/30/30/30/t"
equal "B6 акция действует до конца последнего дня по Москве" \
	"$(sql -c "SELECT to_char(ends_at AT TIME ZONE INTERVAL '03:00', 'YYYY-MM-DD HH24:MI') FROM purchase_bonuses")" \
	"$(date -u -d "$UNTIL +1 day" +%F) 00:00"
run "да" purchase_bonus.sh "${bonus[@]}" --plan-30 360 --plan-90 180 --plan-180 90 --plan-360 30 --every-purchase
expect "B7 новые условия заменяют прежние" 0 "Заменит действующую"
equal "B8 у каждого тарифа свой бонус" "$(sql -c "$terms")" "1:360/180/90/30/f"
equal "B9 прежние условия сохранены в истории" "$(sql -c "SELECT count(*) FROM purchase_bonuses")" "2"
run "" purchase_bonus.sh status
expect "B10 статус показывает условия" 0 "тариф  90 дней → +180"
for bad in "--plan-90 45" "--plan-360 0" "--until 03.01.2027" "--until 2027-02-30" "--until 2020-01-01" "--campaign Плохой"; do
	# shellcheck disable=SC2086 # параметр и значение — два слова
	run "да" purchase_bonus.sh "${bonus[@]}" $bad
	expect "B11 не принимается: $bad" 1 "ОШИБКА"
done
run "да" purchase_bonus.sh on --campaign x --until "$UNTIL" --title '*Акция*'
expect "B12 разметка в названии не принимается" 1 "ничего не изменено"
equal "B13 после отказов условия прежние" "$(sql -c "$terms")" "1:360/180/90/30/f"
run "да" purchase_bonus.sh off
expect "B14 акция выключается" 0 "Акция закончена"
equal "B15 действующих условий нет" "$(sql -c "$terms")" "0:"
run "" purchase_bonus.sh off
expect "B16 повторное выключение — не ошибка" 0 "выключать нечего"

# --- Рассылка ---------------------------------------------------------------
sql -c "INSERT INTO telegram_users (telegram_id, username, last_seen_at) VALUES
	(101, 'Owner_Name', now()), (102, NULL, NULL), (103, 'blocked', NULL), (104, 'ownerXname', now())"
# bot отвечает за бота: 103 отключил его, остальным сообщение «доходит».
bot() {
	while :; do
		sql >/dev/null 2>&1 <<'SQL'
UPDATE bot_broadcast_recipients SET status = CASE telegram_id WHEN 103 THEN 'rejected' ELSE 'sent' END
WHERE status = 'pending' AND broadcast IN (SELECT name FROM bot_broadcasts WHERE status = 'active');
UPDATE bot_broadcasts SET status = 'done' WHERE status = 'active';
SQL
		sleep 0.3
	done
}
export BROADCAST_TEST_TIMEOUT=2 BROADCAST_POLL=1
send=(--name newyear --message-file "$ROOT/scripts/broadcasts/newyear-2027.html" --buy-button "🎁 Выбрать тариф" --until "$UNTIL")
main="SELECT COALESCE(string_agg(k, ' ' ORDER BY k), '') FROM (SELECT status || '=' || count(*) AS k
      FROM bot_broadcast_recipients WHERE broadcast = 'newyear' GROUP BY status) t"

run "4" broadcast.sh "${send[@]}"
expect "S1 без пробного сообщения рассылка не начинается" 1 "ещё не проверен"
run "" broadcast.sh "${send[@]}" --test @owner_name
expect "S2 бот не запущен: об этом сказано" 1 "бот не взял сообщение"
bot &
BOT_PID=$!
run "" broadcast.sh "${send[@]}" --test @owner_name
expect "S3 пробное сообщение отправлено" 0 "Отправлено."
equal "S4 пробное получил только владелец имени" \
	"$(sql -c "SELECT string_agg(DISTINCT telegram_id::text, ',') FROM bot_broadcast_recipients")" "101"
run "" broadcast.sh "${send[@]}" --test 103
expect "S5 отказ Telegram виден" 1 "отключил бота"
run "" broadcast.sh "${send[@]}" --test @nobody_here
expect "S6 незнакомое имя" 1 "бот не знает"
run "4" broadcast.sh --name newyear --message-file "$ROOT/scripts/broadcasts/newyear-2027.html" --buy-button "Другая" --until "$UNTIL"
expect "S7 изменённое сообщение нужно проверить заново" 1 "ещё не проверен"
run "3" broadcast.sh "${send[@]}"
expect "S8 неверное число получателей" 1 "ничего не отправлено"
equal "S9 до подтверждения никому ничего не поставлено" "$(sql -c "$main")" ""
run "4" broadcast.sh "${send[@]}"
expect "S10 рассылка доходит до конца" 0 "Рассылка закончена."
equal "S11 каждый получатель учтён" "$(sql -c "$main")" "rejected=1 sent=3"
run "0" broadcast.sh "${send[@]}"
expect "S12 повторный запуск никому не пишет" 0 "Отправлять некому."
sql -c "INSERT INTO telegram_users (telegram_id) VALUES (105)"
run "1" broadcast.sh "${send[@]}"
expect "S13 повторный запуск добавляет только новых" 0 "Получат сообщение: 1 (уже обработано: 4)"
run "" broadcast.sh --name newyear --status
expect "S14 итог" 0 "отправлено:                 4"
kill "$BOT_PID" && wait "$BOT_PID" 2>/dev/null
BOT_PID=""
sql -c "UPDATE bot_broadcasts SET status = 'active' WHERE name = 'newyear'"
run "" broadcast.sh --name newyear --stop
expect "S15 остановка" 0 "Остановлено."
run "" broadcast.sh --name newyear --stop
expect "S16 остановить можно только идущую" 1 "сейчас не идёт"
printf 'x%.0s' $(seq 1 3600) >"$WORK/long"
run "" broadcast.sh --name long --message-file "$WORK/long" --until "$UNTIL" --test @owner_name
expect "S17 слишком длинный текст" 1 "длиннее 3500"

printf '\nPASS=%s FAIL=%s\n' "$PASS" "$FAIL"
[ "$FAIL" = 0 ]
