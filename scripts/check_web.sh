#!/usr/bin/env bash
# Проверить сайт House VPN и связанные настройки на Центре. Только чтение.
#
#   scripts/check_web.sh [--env-file PATH]
#
# Запуск на Центре от root после scripts/center_rollout.sh и когда нужно
# понять, что не так. Скрипт ничего не меняет, писем и сообщений не отправляет,
# заказов не создаёт. Секреты не выводятся и не передаются в аргументах команд.
#
# Отметки: ✓ — в порядке, ! — работает, но нужно внимание, ✗ — не работает.
# Код возврата 1, если есть хотя бы один ✗.

set +x
set -Eeuo pipefail

if [ -z "${BASH_VERSINFO:-}" ] || [ "${BASH_VERSINFO[0]}" -lt 4 ]; then
	printf '%s\n' "ОШИБКА: нужен bash 4 или новее." >&2
	exit 1
fi

readonly SCRIPT_NAME="check_web.sh"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
ENV_FILE="$REPO_ROOT/.env"
WEB="vpn-platform-web-gateway"
BOT="vpn-platform-tg-bot-gateway"
BILLING="vpn-platform-billing-service"
USERS="vpn-platform-user-subscription-service"
ORCH="vpn-platform-vpn-orchestrator-service"
PG="vpn-platform-postgres"
CURL_EXTRA=()
# Для проверки на стенде: свой сертификат и другой порт.
[ -z "${HV_CURL_INSECURE:-}" ] || CURL_EXTRA+=(-k)

say() { printf '%s\n' "$*"; }
usage() { say "Использование: $SCRIPT_NAME [--env-file PATH]" >&2; }
while [ "$#" -gt 0 ]; do
	case "$1" in
	--env-file)
		[ "$#" -ge 2 ] || {
			usage
			exit 2
		}
		ENV_FILE="$2"
		shift 2
		;;
	-h | --help)
		usage
		exit 0
		;;
	*)
		usage
		exit 2
		;;
	esac
done
[ -f "$ENV_FILE" ] || {
	say "ОШИБКА: нет $ENV_FILE (укажите --env-file)" >&2
	exit 1
}
for tool in docker curl openssl python3; do
	command -v "$tool" >/dev/null 2>&1 || {
		say "ОШИБКА: нужен $tool" >&2
		exit 1
	}
done

FAILED=0
good() { say "  ✓ $*"; }
warn() { say "  ! $*"; }
bad() {
	say "  ✗ $*"
	FAILED=1
}
title() { printf '\n%s\n' "$*"; }

env_value() { # ключ → значение без кавычек; последнее вхождение, как у Compose
	sed -nE "s/^[[:space:]]*(export[[:space:]]+)?$1[[:space:]]*=[[:space:]]*//p" "$ENV_FILE" | tail -n 1 |
		sed -E "s/^'([^']*)'.*/\1/; s/^\"([^\"]*)\".*/\1/; s/[[:space:]]+#.*$//; s/[[:space:]]+$//"
}
container_env() { # контейнер переменная
	docker inspect -f '{{range .Config.Env}}{{println .}}{{end}}' "$1" 2>/dev/null | sed -n "s/^$2=//p"
}
quoted() { # значение для файла настроек curl
	local v="${1//\\/\\\\}"
	printf '"%s"' "${v//\"/\\\"}"
}
get() { curl -s --noproxy '*' -m 15 "${CURL_EXTRA[@]}" "$@" 2>/dev/null || true; }
code() { get -o /dev/null -w '%{http_code}' "$@"; }

SITE="$(env_value WEB_PUBLIC_URL)"
SITE="${SITE%/}"
DOMAIN="${SITE#https://}"
MAIN_DOMAIN="$(env_value PUBLIC_DOMAIN)"
[ -n "$SITE" ] || {
	say "ОШИБКА: в $ENV_FILE нет WEB_PUBLIC_URL. Сначала: bash $SCRIPT_DIR/setup_web_env.sh" >&2
	exit 1
}

# ---------------------------------------------------------------------------
title "Контейнер и настройки"
# ---------------------------------------------------------------------------
health="$(docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' "$WEB" 2>/dev/null || true)"
if [ "$health" = healthy ]; then
	good "контейнер сайта готов: база отвечает"
else
	bad "контейнер сайта: ${health:-не создан}. Журнал: docker logs --tail 40 $WEB"
fi
web_key="$(container_env "$WEB" HOUSE_WEB_SECRET | sha256sum)"
bot_key="$(container_env "$BOT" HOUSE_WEB_SECRET | sha256sum)"
if [ -n "$(container_env "$BOT" HOUSE_WEB_SECRET)" ] && [ "$web_key" = "$bot_key" ]; then
	good "у сайта и бота один ключ: коды из бота подойдут на сайте"
else
	bad "ключи сайта и бота различаются или не заданы — вход через Telegram не сработает. Запустите scripts/setup_web_env.sh и scripts/center_rollout.sh"
fi
if [ "$(container_env "$BOT" WEB_PUBLIC_URL)" = "$SITE" ] && [ "$(container_env "$WEB" WEB_PUBLIC_URL)" = "$SITE" ]; then
	good "адрес сайта в контейнерах: $SITE"
else
	bad "контейнеры запущены с другим адресом сайта: пересоздайте их через scripts/center_rollout.sh"
fi
applied="$(docker exec -i "$PG" sh -c 'exec psql -X -q -At -U "$POSTGRES_USER" -d "$POSTGRES_DB"' 2>/dev/null <<<'SELECT filename FROM schema_migrations;' || true)"
missing=""
for d in billing-service user-subscription-service vpn-orchestrator-service web-gateway; do
	for f in "$REPO_ROOT/migrations/$d"/*.sql; do
		grep -qxF "$d/$(basename -- "$f")" <<<"$applied" || missing="$missing $d/$(basename -- "$f")"
	done
done
if [ -z "$missing" ]; then good "миграции применены"; else bad "не применены миграции:$missing"; fi

# ---------------------------------------------------------------------------
title "Сайт $SITE"
# ---------------------------------------------------------------------------
# Адрес и слово из заголовка страницы.
pages=(/=House /login=Вход /help=Помощь /help/apple-region=Store /legal/offer=оферта /app/connect=Кабинет /app/devices=Кабинет /connect=Подключение)
opened=0
for page in "${pages[@]}"; do
	path="${page%=*}"
	body="$(get -w '\n%{http_code}' "$SITE$path")"
	if [ "${body##*$'\n'}" != 200 ]; then
		bad "$path отвечает «${body##*$'\n'}»"
	elif ! grep -q "<title>[^<]*${page#*=}" <<<"$body"; then
		bad "$path открывает не ту страницу"
	else
		opened=$((opened + 1))
	fi
done
[ "$opened" != "${#pages[@]}" ] || good "страницы открываются по прямой ссылке: $opened из ${#pages[@]}"
unknown="$(code "$SITE/net-takoy-stranicy")"
if [ "$unknown" = 404 ]; then good "неизвестный адрес отвечает 404"; else bad "неизвестный адрес отвечает «$unknown», ожидался 404"; fi
script="$(get "$SITE/" | grep -oE '/assets/[A-Za-z0-9._-]+\.js' | head -n 1 || true)"
if [ -n "$script" ] && [ "$(code "$SITE$script")" = 200 ]; then good "скрипты сайта загружаются"; else bad "скрипты сайта не загружаются"; fi
headers="$(get -D - -o /dev/null "$SITE/" | tr -d '\r' | tr '[:upper:]' '[:lower:]')"
absent=""
for h in content-security-policy strict-transport-security x-content-type-options referrer-policy; do
	grep -q "^$h:" <<<"$headers" || absent="$absent $h"
done
if [ -z "$absent" ]; then good "защитные заголовки на месте"; else bad "нет заголовков:$absent"; fi
redirect="$(get -o /dev/null -w '%{http_code} %{redirect_url}' "http://$DOMAIN/login")"
if [ "$redirect" = "301 $SITE/login" ]; then good "http ведёт на https"; else bad "http отвечает «$redirect»"; fi
to_bot="$(get -o /dev/null -w '%{http_code} %{redirect_url}' "$SITE/go/bot")"
case "$to_bot" in
"302 https://t.me/$(container_env "$WEB" WEB_BOT_USERNAME)?start="?*) good "ссылка на бота ведёт в Telegram и называет источник" ;;
*) bad "ссылка на бота /go/bot отвечает «$to_bot»" ;;
esac
for path in /metrics /readyz /livez; do
	inner="$(code "$SITE$path")"
	[ "$inner" = 404 ] || bad "служебный адрес $path отвечает снаружи «$inner», ожидался 404"
done
until_date="$(echo | openssl s_client -connect "$DOMAIN:443" -servername "$DOMAIN" 2>/dev/null | openssl x509 -noout -enddate 2>/dev/null | cut -d= -f2 || true)"
if [ -z "$until_date" ]; then
	bad "сертификат не получен"
elif echo | openssl s_client -connect "$DOMAIN:443" -servername "$DOMAIN" 2>/dev/null | openssl x509 -noout -checkend 1209600 >/dev/null 2>&1; then
	good "сертификат действует до $until_date"
else
	bad "сертификат истекает $until_date: проверьте certbot renew --dry-run"
fi

# ---------------------------------------------------------------------------
title "API"
# ---------------------------------------------------------------------------
if get "$SITE/api/me" | python3 -I -c 'import json, sys; sys.exit(json.load(sys.stdin)["signed_in"] is not False)' 2>/dev/null; then
	good "/api/me отвечает: вход не выполнен"
else
	bad "/api/me не отвечает"
fi
own=(-X POST -H 'Content-Type: application/json' -H 'X-House-Request: 1')
foreign="$(code "${own[@]}" -H 'Origin: https://example.com' --data '{"email":"x"}' "$SITE/api/auth/email/start")"
if [ "$foreign" = 403 ]; then good "запрос с чужого сайта отклонён"; else bad "запрос с чужого сайта получил «$foreign», ожидался 403"; fi
guest="$(code "${own[@]}" -H "Origin: $SITE" --data '{"plan_code":"monthly_30d"}' "$SITE/api/checkout")"
if [ "$guest" = 401 ]; then good "без входа заказ не создаётся"; else bad "заказ без входа получил «$guest», ожидался 401"; fi

# ---------------------------------------------------------------------------
title "Устройства"
# ---------------------------------------------------------------------------
# Цену места показывают бот и сайт, а счёт выставляет биллинг: у всех одно и то
# же, иначе человек увидит одну цену, а заплатит другую.
place_terms() { # контейнер
	printf '%s ₽, %s' "$(container_env "$1" EXTRA_DEVICE_PRICE_RUB)" "$(container_env "$1" EXTRA_DEVICE_BILLING)"
}
terms="$(place_terms "$BILLING")"
if [ "$(place_terms "$BOT")" = "$terms" ] && [ "$(place_terms "$WEB")" = "$terms" ] && [ "$terms" != " ₽, " ]; then
	good "цена места одна в боте, на сайте и в биллинге: $terms"
else
	bad "цена места различается: биллинг — $terms, бот — $(place_terms "$BOT"), сайт — $(place_terms "$WEB"). Пересоздайте сервисы: scripts/center_rollout.sh"
fi
limits="$(for c in "$BILLING" "$BOT" "$WEB" "$USERS" "$ORCH"; do container_env "$c" DEVICE_LIMIT_ENABLED; done | sort -u)"
case "$limits" in
true) good "предел устройств действует" ;;
false) warn "предел устройств выключен (DEVICE_LIMIT_ENABLED=false)" ;;
*) bad "предел устройств включён не во всех сервисах: пересоздайте их через scripts/center_rollout.sh" ;;
esac
if [ -f "${HV_NGINX_DIR:-/etc/nginx}/snippets/house-vpn-links.conf" ]; then
	good "личные ссылки не пишутся в журналы nginx"
else
	warn "личные ссылки попадают в журналы nginx: запустите scripts/setup_sub_nginx.sh"
fi

# ---------------------------------------------------------------------------
title "Почта smtp.bz"
# ---------------------------------------------------------------------------
mail_base="$(env_value MAIL_API_BASE)"
mail_base="${mail_base:-https://api.smtp.bz/v1}"
mail_get() {
	printf 'header = %s\nurl = %s\n' "$(quoted "Authorization: $(env_value MAIL_API_KEY)")" "$(quoted "$mail_base$1")" |
		curl -s -o /dev/null -m 15 -w '%{http_code}' -K - 2>/dev/null || true
}
case "$(mail_get /user)" in
200)
	good "ключ принят"
	mail_domain="$(env_value MAIL_FROM)"
	mail_domain="${mail_domain#*@}"
	if [ "$(mail_get "/user/domain/$mail_domain")" = 200 ]; then
		good "домен отправителя $mail_domain есть в кабинете"
	else
		warn "smtp.bz не показал домен $mail_domain: проверьте, что он подтверждён и отслеживание ссылок для него выключено"
	fi
	;;
401 | 403) bad "ключ не принят: запустите scripts/setup_web_env.sh после удаления строки MAIL_API_KEY" ;;
*) warn "smtp.bz не ответил — проверьте доступ сервера к $mail_base" ;;
esac

# ---------------------------------------------------------------------------
title "Бот"
# ---------------------------------------------------------------------------
proxy="$(container_env "$BOT" TG_HTTPS_PROXY)"
name="$(printf 'url = %s\n%s' "$(quoted "https://api.telegram.org/bot$(container_env "$BOT" TELEGRAM_BOT_TOKEN)/getMe")" \
	"${proxy:+proxy = $(quoted "$proxy")}" | curl -s -m 20 -K - 2>/dev/null |
	python3 -I -c 'import json, sys; print(json.load(sys.stdin)["result"]["username"])' 2>/dev/null || true)"
want="$(container_env "$WEB" WEB_BOT_USERNAME)"
if [ -z "$name" ]; then
	warn "Telegram не ответил с сервера напрямую: проверьте, что бот отвечает на /start"
elif [ "${name,,}" = "${want,,}" ]; then
	good "ссылки сайта ведут на @$name"
else
	bad "сайт ведёт на @$want, а токен принадлежит @$name: исправьте WEB_BOT_USERNAME"
fi

# ---------------------------------------------------------------------------
title "ЮKassa в боте"
# ---------------------------------------------------------------------------
takes_yookassa() { # контейнер: приём выключают false, 0 и no
	case "$(container_env "$1" YOOKASSA_CHECKOUT_ENABLED | tr '[:upper:]' '[:lower:]')" in '' | false | 0 | no) return 1 ;; esac
}
if takes_yookassa "$BOT" && takes_yookassa "$BILLING"; then
	good "приём платежей включён в боте и биллинге"
else
	bad "приём платежей выключен (YOOKASSA_CHECKOUT_ENABLED)"
fi
# Настройки магазина: только чтение, https://yookassa.ru/developers/api (объект me).
shop="$(printf 'user = %s\nurl = "https://api.yookassa.ru/v3/me"\n' \
	"$(quoted "$(container_env "$BILLING" YOOKASSA_SHOP_ID):$(container_env "$BILLING" YOOKASSA_SECRET_KEY)")" |
	curl -s -m 20 -w '\n%{http_code}' -K - 2>/dev/null || true)"
case "${shop##*$'\n'}" in
200)
	printf '%s' "${shop%$'\n'*}" | python3 -I -c '
import json, sys
me = json.load(sys.stdin)
state = me.get("status")
print("  %s ЮKassa приняла ключи, магазин: %s%s" % ("✓" if state == "enabled" else "✗", state, ", тестовый" if me.get("test") else ""))
if me.get("fiscalization_enabled") or (me.get("fiscalization") or {}).get("enabled"):
    print("  ! в магазине включены чеки по 54-ФЗ, а House VPN данные чека не передаёт: проверьте оплату в боте")
sys.exit(0 if state == "enabled" else 1)' || FAILED=1
	;;
401 | 403) bad "ЮKassa не приняла ключи магазина (YOOKASSA_SHOP_ID, YOOKASSA_SECRET_KEY)" ;;
*) warn "ЮKassa не ответила с сервера: проверьте доступ к api.yookassa.ru" ;;
esac
# Адрес уведомлений содержит секрет, поэтому не печатается.
hook="$(printf 'url = %s\nrequest = "GET"\n' "$(quoted "https://$MAIN_DOMAIN/webhooks/yookassa/$(container_env "$BILLING" YOOKASSA_WEBHOOK_TOKEN)")" |
	curl -s -m 15 -o /dev/null -w '%{http_code}' "${CURL_EXTRA[@]}" -K - 2>/dev/null || true)"
if [ "$hook" = 405 ]; then
	good "адрес уведомлений доступен снаружи"
else
	bad "адрес уведомлений на $MAIN_DOMAIN отвечает «$hook», ожидался 405"
fi
if [ "$(code -X POST --data '{}' "https://$MAIN_DOMAIN/webhooks/platega")" = 401 ]; then
	good "адрес уведомлений Platega требует ключ"
else
	bad "адрес уведомлений Platega отвечает неожиданно"
fi

# ---------------------------------------------------------------------------
title "Узлы"
# ---------------------------------------------------------------------------
old="$(docker exec -i "$PG" sh -c 'exec psql -X -q -At -U "$POSTGRES_USER" -d "$POSTGRES_DB"' 2>/dev/null <<'SQL' || true
SELECT COALESCE(string_agg(s.server_key, ' ' ORDER BY s.server_key), '')
FROM vpn_servers s LEFT JOIN vpn_node_telemetry t ON t.node_id = s.node_id
WHERE s.enabled AND s.node_id <> ''
  AND (t.node_id IS NULL OR t.xray_started_at IS NULL OR t.reported_at < now() - interval '10 minutes');
SQL
)"
if [ -z "$old" ]; then
	good "все узлы присылают полные данные о подключениях"
else
	warn "прежний агент или нет свежих данных: $old. Обновите vpn_node_agent: до этого подсказка «VPN пока не подключён» не отправляется"
fi
# До 1.2.0 агент пересоздаёт повторно присланный ключ, а Xray 26.12 при этом
# обрывает все соединения человека.
stale="$(docker exec -i "$PG" sh -c 'exec psql -X -q -v ON_ERROR_STOP=1 -At -U "$POSTGRES_USER" -d "$POSTGRES_DB"' 2>/dev/null <<'SQL' || echo '(нет данных)'
SELECT COALESCE(string_agg(server_key, ' ' ORDER BY server_key), '') FROM vpn_servers
WHERE enabled AND node_id <> ''
  AND (string_to_array(substring(agent_version FROM '^vpn-node-agent/([0-9]{1,4}[.][0-9]{1,4})'), '.')::int[] >= ARRAY[1, 2]) IS NOT TRUE;
SQL
)"
if [ -z "$stale" ]; then
	good "агенты на узлах — 1.2.0 или новее"
else
	warn "агент старше 1.2.0: $stale. Обновите vpn_node_agent: до этого продление подписки и перезапуск агента обрывают людям соединения"
fi

say ""
if [ "$FAILED" = 0 ]; then
	say "Готово: сайт работает."
else
	say "Есть отметки ✗ — разберитесь с ними. Вернуть прежние сервисы: bash $SCRIPT_DIR/center_rollout.sh --previous"
fi
exit "$FAILED"
