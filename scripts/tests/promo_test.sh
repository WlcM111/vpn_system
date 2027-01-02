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
	while [ ! -e "$WORK/bot_off" ]; do
		sql >/dev/null 2>&1 <<'SQL'
UPDATE bot_broadcast_recipients SET status = CASE telegram_id WHEN 103 THEN 'rejected' ELSE 'sent' END
WHERE status = 'pending' AND broadcast IN (SELECT name FROM bot_broadcasts WHERE status = 'active');
UPDATE bot_broadcasts SET status = 'done' WHERE status = 'active';
SQL
		sleep 0.3
	done
}
export BROADCAST_TEST_TIMEOUT=2 BROADCAST_POLL=1
send=(--name news --message-file "$ROOT/scripts/broadcasts/news-2027-01.html" --site-button "🌐 Открыть сайт" --until "$UNTIL")
journal() { # имя рассылки → «статус=число»
	sql -c "SELECT COALESCE(string_agg(k, ' ' ORDER BY k), '') FROM (SELECT status || '=' || count(*) AS k
	        FROM bot_broadcast_recipients WHERE broadcast = '$1' GROUP BY status) t"
}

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
run "4" broadcast.sh --name news --message-file "$ROOT/scripts/broadcasts/news-2027-01.html" --site-button "Другая" --until "$UNTIL"
expect "S7 изменённое сообщение нужно проверить заново" 1 "ещё не проверен"
run "3" broadcast.sh "${send[@]}"
expect "S8 неверное число получателей" 1 "ничего не отправлено"
equal "S9 до подтверждения никому ничего не поставлено" "$(journal news)" ""
run "4" broadcast.sh "${send[@]}"
expect "S10 рассылка доходит до конца" 0 "Рассылка закончена."
equal "S11 каждый получатель учтён" "$(journal news)" "rejected=1 sent=3"
equal "S11b текст и кнопки — те, что показал скрипт" \
	"$(sql -c "SELECT buy_button || '|' || site_button || '|' || message FROM bot_broadcasts WHERE name = 'news'")" \
	"|🌐 Открыть сайт|$(cat "$ROOT/scripts/broadcasts/news-2027-01.html")"
run "0" broadcast.sh "${send[@]}"
expect "S12 повторный запуск никому не пишет" 0 "Отправлять некому."
sql -c "INSERT INTO telegram_users (telegram_id) VALUES (105)"
run "1" broadcast.sh "${send[@]}"
expect "S13 повторный запуск добавляет только новых" 0 "Получат сообщение: 1 (уже обработано: 4)"
run "" broadcast.sh --name news --status
expect "S14 итог" 0 "отправлено:                 4"

# Сообщение об акции: условия — из базы, без акции рассылки нет.
promo=(--name newyear --message-file "$ROOT/scripts/broadcasts/newyear-2027.html" --buy-button "🎁 Выбрать тариф")
run "" broadcast.sh "${promo[@]}" --test @owner_name
expect "S15 акция не включена: рассылка не начинается" 1 "а она не включена"
run "да" purchase_bonus.sh "${bonus[@]}"
nbsp=$'\xc2\xa0' # неразрывный пробел: число не отрывается от слова
months=(x января февраля марта апреля мая июня июля августа сентября октября ноября декабря)
day="$((10#${UNTIL:8:2})) ${months[10#${UNTIL:5:2}]}"
run "" broadcast.sh "${promo[@]}" --test @owner_name
expect "S16 проба уходит, --until не нужен" 0 "Отправлено."
OUT="${OUT//$nbsp/ }"
expect "S17 в тексте последний день акции" 0 "До <b>$day включительно</b>"
expect "S18 в тексте бонус акции" 0 "мы добавим к ней ещё 30 дней."
run "" broadcast.sh "${promo[@]}" --dry-run
expect "S19 последний день отправки — как у акции" 0 "Последний день отправки: ${UNTIL:8:2}.${UNTIL:5:2}.${UNTIL:0:4}"
run "" broadcast.sh "${promo[@]}" --until "$(date -u -d "$UNTIL +1 day" +%F)" --dry-run
expect "S20 дольше акции писать нельзя" 1 "акция закончится раньше"
run "да" purchase_bonus.sh "${bonus[@]}" --plan-360 90
run "5" broadcast.sh "${promo[@]}"
expect "S21 условия поменялись: сообщение проверяется заново" 1 "ещё не проверен"
OUT="${OUT//$nbsp/ }"
expect "S22 разный бонус назван в тексте" 1 "от 30 до 90 дней"
run "" broadcast.sh "${promo[@]}" --test @owner_name
run "5" broadcast.sh "${promo[@]}"
expect "S23 рассылка об акции доходит до конца" 0 "Рассылка закончена."
equal "S24 каждому — одно сообщение" "$(journal newyear)" "rejected=1 sent=4"
equal "S25 после конца акции ничего не уйдёт" \
	"$(sql -c "SELECT count(*) FROM bot_broadcasts b JOIN purchase_bonuses p ON p.ends_at = b.expires_at WHERE b.name = 'newyear' AND now() < p.ends_at")" "1"
printf 'До {promo_until} и {promo_other}' >"$WORK/unknown"
run "" broadcast.sh --name unknown --message-file "$WORK/unknown" --test @owner_name
expect "S26 неизвестная подстановка" 1 "неизвестная подстановка"
run "да" purchase_bonus.sh off

touch "$WORK/bot_off" # последний запрос бота должен закончиться сам
wait "$BOT_PID"
BOT_PID=""
sql -c "UPDATE bot_broadcasts SET status = 'active' WHERE name = 'news'"
run "" broadcast.sh --name news --stop
expect "S27 остановка" 0 "Остановлено."
run "" broadcast.sh --name news --stop
expect "S28 остановить можно только идущую" 1 "сейчас не идёт"
sql -c "UPDATE bot_broadcasts SET error = 'the site button needs WEB_PUBLIC_URL' WHERE name = 'news'"
run "" broadcast.sh --name news --status
expect "S29 причина остановки видна" 0 "само сообщение не отправляется (the site button needs WEB_PUBLIC_URL)"
printf 'x%.0s' $(seq 1 3600) >"$WORK/long"
run "" broadcast.sh --name long --message-file "$WORK/long" --until "$UNTIL" --test @owner_name
expect "S30 слишком длинный текст" 1 "длиннее 3500"
run "" broadcast.sh --name long --message-file "$ROOT/scripts/broadcasts/news-2027-01.html" --test @owner_name
expect "S31 без срока рассылки нет" 1 "--until"
# Тексты из репозитория: только теги, которые понимает Telegram, и каждый закрыт.
equal "S32 разметка текстов" "$(
	python3 -I - "$ROOT"/scripts/broadcasts/*.html <<'PY'
import html.parser, sys
class Check(html.parser.HTMLParser):
    def __init__(self, name):
        super().__init__(convert_charrefs=False); self.name, self.open = name, []
    def handle_starttag(self, tag, attrs):
        if tag not in ("b", "i", "a") or [k for k, _ in attrs] != (["href"] if tag == "a" else []):
            print(self.name, "<" + tag + ">", attrs)
        self.open.append(tag)
    def handle_endtag(self, tag):
        if not self.open or self.open.pop() != tag: print(self.name, "</" + tag + ">")
    def handle_data(self, data):
        if "<" in data or ">" in data or "&" in data: print(self.name, "знак разметки:", data[:40])
for path in sys.argv[1:]:
    c = Check(path.rsplit("/", 1)[-1]); c.feed(open(path, encoding="utf-8").read()); c.close()
    if c.open: print(c.name, "не закрыто", c.open)
PY
)" ""

printf '\nPASS=%s FAIL=%s\n' "$PASS" "$FAIL"
[ "$FAIL" = 0 ]
