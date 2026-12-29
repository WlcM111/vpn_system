#!/usr/bin/env bash
# Тесты scripts/setup_web_env.sh.
#
#   bash scripts/tests/setup_web_env_test.sh
#
# Каждый сценарий работает во временном каталоге с копией скрипта и
# deploy/docker-compose.dev.yml; рабочий .env репозитория не трогается. Вместо
# smtp.bz отвечает подставной curl, запросов наружу нет. Проверка настоящим
# парсером выполняется, если есть docker compose и python3 (иначе — SKIP).

set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
PASS=0
FAIL=0
SKIP=0
KEY='mAil-Key_$HOME#x;y"z'
have_compose=0
if command -v docker >/dev/null 2>&1 && docker compose version >/dev/null 2>&1 && command -v python3 >/dev/null 2>&1; then
	have_compose=1
fi

# .env сервера до обновления: сайта ещё нет, ЮKassa выключена.
new_sandbox() {
	local d
	d="$(mktemp -d)"
	mkdir -p "$d/scripts" "$d/deploy" "$d/bin"
	cp "$ROOT/scripts/setup_web_env.sh" "$d/scripts/"
	cp "$ROOT/deploy/docker-compose.dev.yml" "$d/deploy/"
	cat >"$d/.env" <<'ENV'
# рабочий файл сервера
POSTGRES_USER=vpn
POSTGRES_PASSWORD="p@ss word"
POSTGRES_DB=vpn_platform
DATABASE_URL=postgres://vpn:x@postgres:5432/vpn_platform?sslmode=disable
PUBLIC_DOMAIN="main.race-src.com"
GF_SECURITY_ADMIN_PASSWORD=secret
TELEGRAM_BOT_TOKEN=1:test
SUPPORT_EMAIL="support@race-src.com"
SUPPORT_TELEGRAM="@support_name"
TRIAL_DAYS="7"
YOOKASSA_SHOP_ID=100500
YOOKASSA_SECRET_KEY=test_key
YOOKASSA_WEBHOOK_TOKEN=token
YOOKASSA_CHECKOUT_ENABLED="false" # пока не принимаем
ORCHESTRATOR_ADMIN_PASS=pass
BROADCAST_TOKEN=token
ENV
	chmod 600 "$d/.env"
	# Подставной curl: код ответа берётся из файла, ключ из stdin сохраняется.
	cat >"$d/bin/curl" <<'CURL'
#!/usr/bin/env bash
printf '%s\n' "$*" >>"$FAKE/argv"
config="$(cat)"
printf '%s\n' "$config" >>"$FAKE/stdin"
case "$config" in
*'/user/domain/'*) cat "$FAKE/domain" ;;
*) cat "$FAKE/user" ;;
esac
CURL
	chmod +x "$d/bin/curl"
	printf 200 >"$d/user"
	printf 200 >"$d/domain"
	printf '%s' "$d"
}
run() { # каталог, ввод → вывод в $d/out, код возврата
	local d="$1" input="$2"
	printf '%b' "$input" | FAKE="$d" PATH="$d/bin:$PATH" "$d/scripts/setup_web_env.sh" >"$d/out" 2>&1
}
sum() { sha256sum "$1" | cut -d' ' -f1; }
ok() {
	PASS=$((PASS + 1))
	printf 'PASS %s\n' "$1"
}
bad() {
	FAIL=$((FAIL + 1))
	printf 'FAIL %s: %s\n' "$1" "$2"
}
skip() {
	SKIP=$((SKIP + 1))
	printf 'SKIP %s: %s\n' "$1" "$2"
}
check() { # название, условие…
	local t="$1"
	shift
	if "$@"; then ok "$t"; else bad "$t" "$(tail -4 "$d/out" 2>/dev/null | tr '\n' ' ')"; fi
}
no_leftovers() { ! compgen -G "$1/.env.tmp.*" >/dev/null && [ ! -d "$1/.env.lock.d" ]; }
value() { sed -n "s/^$2='\(.*\)'\$/\1/p" "$1/.env"; }

# T1: сервер до обновления — добавляется всё недостающее, чужие строки целы.
d="$(new_sandbox)"
before="$(sum "$d/.env")"
cp "$d/.env" "$d/old"
run "$d" "$KEY\n\n" # отправитель — по Enter
rc=$?
t1() {
	[ "$rc" = 0 ] || return 1
	[ "$(value "$d" WEB_PUBLIC_URL)" = https://house.race-src.com ] || return 1
	[ "$(value "$d" WEB_BOT_USERNAME)" = vpn_house_bot ] || return 1
	[[ "$(value "$d" HOUSE_WEB_SECRET)" =~ ^[0-9a-f]{64}$ ]] || return 1
	[ "$(value "$d" MAIL_API_KEY)" = "$KEY" ] || return 1
	[ "$(value "$d" MAIL_FROM)" = noreply@house.race-src.com ] || return 1
	[ "$(value "$d" YOOKASSA_CHECKOUT_ENABLED)" = true ] || return 1
	[ "$(grep -c '^YOOKASSA_CHECKOUT_ENABLED=' "$d/.env")" = 1 ] || return 1
	diff <(grep -v '^YOOKASSA_CHECKOUT_ENABLED=' "$d/old") <(head -n "$(wc -l <"$d/old")" "$d/.env" | grep -v '^YOOKASSA_CHECKOUT_ENABLED=') >/dev/null
}
check "T1 добавлено всё недостающее, остальные строки не тронуты" t1
t2() {
	local b
	b="$(ls "$d"/.env.bak-*)" && [ "$(sum "$b")" = "$before" ] && [ "$(stat -c %a "$b")" = 600 ] &&
		[ "$(stat -c %a "$d/.env")" = 600 ] && no_leftovers "$d"
}
check "T2 резервная копия, права 600, временных файлов нет" t2
t3() {
	! grep -qF -- "$KEY" "$d/out" && ! grep -qF -- "$(value "$d" HOUSE_WEB_SECRET)" "$d/out" &&
		! grep -qF -- 'mAil-Key' "$d/argv" && grep -qF 'Authorization: mAil-Key' "$d/stdin"
}
check "T3 секреты не попадают в вывод и аргументы команд" t3

# T4: повторный запуск ничего не меняет и ни о чём не спрашивает.
before="$(sum "$d/.env")"
run "$d" ""
rc=$?
t4() { [ "$rc" = 0 ] && [ "$(sum "$d/.env")" = "$before" ] && [ "$(ls "$d"/.env.bak-* | wc -l)" = 1 ] && grep -q "Всё уже настроено" "$d/out"; }
check "T4 повторный запуск ничего не меняет" t4

# T5: ключ сайта не перевыпускается, даже если добавляется другое.
secret="$(value "$d" HOUSE_WEB_SECRET)"
grep -v '^MAIL_FROM=' "$d/.env" >"$d/x" && cat "$d/x" >"$d/.env"
run "$d" "code@house.race-src.com\n"
rc=$?
t5() { [ "$rc" = 0 ] && [ "$(value "$d" HOUSE_WEB_SECRET)" = "$secret" ] && [ "$(value "$d" MAIL_FROM)" = code@house.race-src.com ]; }
check "T5 готовый ключ сайта сохраняется" t5

# T6: smtp.bz отклонил ключ — файл не меняется.
d="$(new_sandbox)"
before="$(sum "$d/.env")"
printf 401 >"$d/user"
run "$d" "$KEY\nnoreply@house.race-src.com\n"
rc=$?
t6() { [ "$rc" = 1 ] && [ "$(sum "$d/.env")" = "$before" ] && no_leftovers "$d" && grep -q "не принял ключ" "$d/out"; }
check "T6 неверный ключ smtp.bz: отказ без изменений" t6

# T7: нет связи с smtp.bz или домен не найден — предупреждение, но не отказ.
d="$(new_sandbox)"
printf 000 >"$d/user"
run "$d" "$KEY\nnoreply@house.race-src.com\n"
rc=$?
t7() { [ "$rc" = 0 ] && grep -q "ключ не проверен" "$d/out"; }
check "T7 smtp.bz недоступен: предупреждение" t7
d="$(new_sandbox)"
printf 404 >"$d/domain"
run "$d" "$KEY\nnoreply@other.example\n"
rc=$?
t7b() { [ "$rc" = 0 ] && grep -q "не показал домен other.example" "$d/out"; }
check "T7b домена нет в кабинете: предупреждение" t7b

# T8: неверные значения трижды — отказ без изменений.
d="$(new_sandbox)"
before="$(sum "$d/.env")"
run "$d" "$KEY\nnot-an-email\n@x\nименем@домен.рф\n"
rc=$?
t8() { [ "$rc" = 1 ] && [ "$(sum "$d/.env")" = "$before" ] && no_leftovers "$d"; }
check "T8 неверный адрес отправителя трижды: отказ" t8

# T9: Ctrl+D посреди вопросов.
d="$(new_sandbox)"
before="$(sum "$d/.env")"
run "$d" "$KEY\n"
rc=$?
t9() { [ "$rc" = 130 ] && [ "$(sum "$d/.env")" = "$before" ] && no_leftovers "$d"; }
check "T9 Ctrl+D: выход 130 без изменений" t9

# T10: другой пробный период и испорченный ключ сайта не проходят молча.
d="$(new_sandbox)"
sed -i 's/^TRIAL_DAYS=.*/TRIAL_DAYS=3/' "$d/.env"
before="$(sum "$d/.env")"
run "$d" "$KEY\nnoreply@house.race-src.com\n"
rc=$?
t10() { [ "$rc" = 1 ] && [ "$(sum "$d/.env")" = "$before" ] && grep -q "должен быть 7 дней" "$d/out"; }
check "T10 TRIAL_DAYS не 7: отказ с объяснением" t10
d="$(new_sandbox)"
echo "HOUSE_WEB_SECRET=короткий" >>"$d/.env"
before="$(sum "$d/.env")"
run "$d" "$KEY\nnoreply@house.race-src.com\n"
rc=$?
t10b() { [ "$rc" = 1 ] && [ "$(sum "$d/.env")" = "$before" ]; }
check "T10b негодный ключ сайта: отказ, а не молчаливая замена" t10b

# T11: без ключей магазина ЮKassa не включается.
d="$(new_sandbox)"
sed -i 's/^YOOKASSA_SECRET_KEY=.*/YOOKASSA_SECRET_KEY=/' "$d/.env"
run "$d" "$KEY\nnoreply@house.race-src.com\n"
rc=$?
t11() { [ "$rc" = 0 ] && grep -q '^YOOKASSA_CHECKOUT_ENABLED="false"' "$d/.env" && grep -q "нет YOOKASSA_SECRET_KEY" "$d/out"; }
check "T11 нет ключей ЮKassa: оплата не включается, причина названа" t11

# T12: контактов поддержки нет — скрипт спрашивает.
d="$(new_sandbox)"
sed -i '/^SUPPORT_/d' "$d/.env"
run "$d" "$KEY\nnoreply@house.race-src.com\nhelp@race-src.com\n@help_name\n"
rc=$?
t12() { [ "$rc" = 0 ] && [ "$(value "$d" SUPPORT_EMAIL)" = help@race-src.com ] && [ "$(value "$d" SUPPORT_TELEGRAM)" = @help_name ]; }
check "T12 недостающие контакты поддержки запрошены" t12

# T13: export и дубли — остаётся одна строка с новым значением.
d="$(new_sandbox)"
printf 'export YOOKASSA_CHECKOUT_ENABLED=false\nYOOKASSA_CHECKOUT_ENABLED=0\n' >>"$d/.env"
run "$d" "$KEY\nnoreply@house.race-src.com\n"
rc=$?
t13() { [ "$rc" = 0 ] && [ "$(grep -c 'YOOKASSA_CHECKOUT_ENABLED=' "$d/.env")" = 1 ] && [ "$(value "$d" YOOKASSA_CHECKOUT_ENABLED)" = true ]; }
check "T13 дубли и export: одна строка" t13

# T14: второй одновременный запуск отказывает.
if command -v flock >/dev/null 2>&1; then
	d="$(new_sandbox)"
	exec 8>"$d/.env.lock"
	flock -n 8
	before="$(sum "$d/.env")"
	run "$d" "$KEY\nnoreply@house.race-src.com\n"
	rc=$?
	t14() { [ "$rc" = 1 ] && [ "$(sum "$d/.env")" = "$before" ] && grep -q "уже настраивает" "$d/out"; }
	check "T14 одновременный запуск отказывает" t14
	exec 8>&-
else
	skip "T14 одновременный запуск" "нет flock"
fi

# T15: значения доходят до контейнеров такими, какими введены.
t="T15 Docker Compose видит те же значения у сайта, бота и биллинга"
if [ "$have_compose" = 1 ]; then
	d="$(new_sandbox)"
	run "$d" "$KEY\nnoreply@house.race-src.com\n"
	got="$(env -i PATH="$PATH" HOME="$HOME" docker compose --env-file "$d/.env" -f "$d/deploy/docker-compose.dev.yml" config --format json 2>/dev/null |
		python3 -I -c '
import json, sys
s = json.load(sys.stdin)["services"]
w, b = s["web-gateway"]["environment"], s["tg-bot-gateway"]["environment"]
print(w["MAIL_API_KEY"].replace("$$", "$"))
print(w["HOUSE_WEB_SECRET"] == b["HOUSE_WEB_SECRET"] and len(w["HOUSE_WEB_SECRET"]) == 64)
print(s["billing-service"]["environment"]["YOOKASSA_CHECKOUT_ENABLED"], b["YOOKASSA_CHECKOUT_ENABLED"])')"
	if [ "$got" = "$(printf '%s\nTrue\ntrue true' "$KEY")" ]; then ok "$t"; else bad "$t" "$got"; fi
	# T16: без обязательной переменной проекта новый файл не ставится.
	d="$(new_sandbox)"
	sed -i '/^DATABASE_URL=/d' "$d/.env"
	before="$(sum "$d/.env")"
	run "$d" "$KEY\nnoreply@house.race-src.com\n"
	rc=$?
	t16() { [ "$rc" = 1 ] && [ "$(sum "$d/.env")" = "$before" ] && no_leftovers "$d"; }
	check "T16 Compose не разобрал файл: отказ без изменений" t16
else
	skip "$t" "нет docker compose или python3"
	skip "T16 Compose не разобрал файл" "нет docker compose или python3"
fi

printf '\nPASS=%d FAIL=%d SKIP=%d\n' "$PASS" "$FAIL" "$SKIP"
[ "$FAIL" = 0 ]
