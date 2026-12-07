#!/usr/bin/env bash
# Подключить Platega («Способ 1 - рекомендуемый») на Центре одной командой.
#
#   scripts/connect_platega.sh [--env-file PATH]
#
# Запуск на Центре от root. Скрипт интерактивный: вставляйте его отдельной
# командой, последней строкой блока.
#
# Что делает:
#   1. Спрашивает ключи — scripts/setup_platega_env.sh: ID мерчанта, API-ключ
#      (ввод скрыт), способ оплаты, адреса возврата. Enter оставляет текущее
#      значение (способ оплаты по умолчанию — 2, СБП QR; адреса возврата
#      необязательны). Значения проверяются и записываются в .env с
#      резервной копией, проверкой парсером Docker Compose и атомарной заменой.
#   2. До перезапуска проверяет ключи в самой Platega: GET
#      /transaction/<случайный UUID> с заголовками X-MerchantId и X-Secret по
#      адресу PLATEGA_API_BASE (значения — ровно те, что получит
#      billing-service). 404 — ключи приняты (такой транзакции нет),
#      401/403 — ключи не приняты: сервисы не перезапускаются. Запрос идёт
#      с тем же User-Agent, что и у billing-service (Go): Cloudflare перед
#      API Platega отвечает 403 на User-Agent «Python-urllib».
#   3. Пересоздаёт billing-service и tg-bot-gateway — только они читают
#      PLATEGA_*. Остальные сервисы не трогаются.
#   4. Проверяет: billing-service здоров и пишет «billing: Platega enabled»,
#      адрес колбэка отвечает 401 на запрос без ключей — и локально, и через
#      nginx по https://<PUBLIC_DOMAIN>/webhooks/platega.
#
# Секреты не выводятся, не пишутся в историю shell и не передаются в
# аргументах команд.

set +x
set -Eeuo pipefail
umask 077

if [ -z "${BASH_VERSINFO:-}" ] || [ "${BASH_VERSINFO[0]}" -lt 4 ]; then
	printf '%s\n' "ОШИБКА: нужен bash 4 или новее." >&2
	exit 1
fi

readonly SCRIPT_NAME="connect_platega.sh"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
COMPOSE_YML="$REPO_ROOT/deploy/docker-compose.dev.yml"
ENV_FILE="$REPO_ROOT/.env"
BILLING_CONTAINER="vpn-platform-billing-service"
BOT_CONTAINER="vpn-platform-tg-bot-gateway"
BILLING_LOCAL="${HV_BILLING_LOCAL:-http://127.0.0.1:8082}"

say() { printf '%s\n' "$*" >&2; }
die() {
	say "ОШИБКА: $*"
	exit 1
}
usage() {
	say "Использование: $SCRIPT_NAME [--env-file PATH]"
	say "Ключи в аргументах не принимаются — скрипт спросит их сам."
}

while [ "$#" -gt 0 ]; do
	case "$1" in
	--env-file)
		[ "$#" -ge 2 ] || { usage; exit 2; }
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

if ! command -v docker >/dev/null 2>&1 || ! docker compose version >/dev/null 2>&1; then
	die "нужен docker с плагином compose"
fi
command -v python3 >/dev/null 2>&1 || die "нужен python3"
command -v curl >/dev/null 2>&1 || die "нужен curl"
[ -f "$COMPOSE_YML" ] || die "нет $COMPOSE_YML"
[ -f "$ENV_FILE" ] || die "нет $ENV_FILE (укажите --env-file)"
ENV_DIR="$(cd "$(dirname -- "$ENV_FILE")" && pwd)"
ENV_FILE="$ENV_DIR/$(basename -- "$ENV_FILE")"

# Docker Compose в чистом окружении: переменные из shell оператора не должны
# подменять значения из .env.
compose() {
	env -i PATH="$PATH" HOME="${HOME:-/root}" ${DOCKER_HOST:+DOCKER_HOST="$DOCKER_HOST"} \
		docker compose --env-file "$ENV_FILE" -f "$COMPOSE_YML" "$@"
}

# Текст, вставленный в терминал после команды запуска, иначе ушёл бы в ответы
# на вопросы (вплоть до поля API-ключа). Отбрасываем его до первого вопроса.
if [ -t 0 ]; then
	drained=0
	while IFS= read -r -t 0.3 _; do drained=1; done
	if [ "$drained" = 1 ]; then
		say "Внимание: строки, вставленные после команды запуска, пропущены — их нужно выполнить отдельно."
	fi
fi

# ---------------------------------------------------------------------------
# 1. Ключи в .env.
# ---------------------------------------------------------------------------

say "════ 1/4 Ключи Platega"
say "Нужно ввести ID мерчанта и API-ключ из ЛК Platega (Настройки). На вопросы о способе"
say "оплаты и адресах возврата достаточно нажать Enter."
say ""
HV_CONNECT_PLATEGA=1 bash "$SCRIPT_DIR/setup_platega_env.sh" --env-file "$ENV_FILE"

# ---------------------------------------------------------------------------
# 2. Проверка ключей в Platega — до перезапуска.
# ---------------------------------------------------------------------------

say ""
say "════ 2/4 Проверка ключей в Platega"
# Значения берутся из конфигурации Compose (ровно то, что получит
# billing-service) и идут в python3 через stdin — не через аргументы.
PREFLIGHT_PY='
import json, sys, uuid, urllib.request, urllib.error, ssl

cfg = json.load(sys.stdin)
env = cfg["services"]["billing-service"].get("environment") or {}
def val(k):
    v = env.get(k)
    return "" if v is None else str(v).replace("$$", "$").strip()

enabled = val("PLATEGA_ENABLED").lower()
merchant, secret, base = val("PLATEGA_MERCHANT_ID"), val("PLATEGA_SECRET"), val("PLATEGA_API_BASE").rstrip("/")
# PUBLIC_DOMAIN — из анонса внешнего листенера Kafka (EXTERNAL://домен:19092).
domain = ""
kenv = cfg["services"].get("kafka", {}).get("environment") or {}
for part in str(kenv.get("KAFKA_ADVERTISED_LISTENERS") or "").split(","):
    part = part.strip()
    if part.startswith("EXTERNAL://"):
        domain = part[len("EXTERNAL://"):].rsplit(":", 1)[0]
print("DOMAIN=" + domain)
print("BASE=" + base)
if enabled in ("false", "0", "no"):
    print("RESULT=disabled"); sys.exit(3)
if not merchant or not secret:
    print("RESULT=nokeys"); sys.exit(3)

class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *a, **k):
        return None

# User-Agent — как у billing-service (net/http в Go). Cloudflare перед
# api.payplatform.cc отвечает 403 (error 1010) на User-Agent «Python-urllib»
# ещё до Platega, и проверка ошибочно сочла бы ключи неверными.
req = urllib.request.Request(base + "/transaction/" + str(uuid.uuid4()), method="GET",
    headers={"X-MerchantId": merchant, "X-Secret": secret, "Accept": "application/json",
             "User-Agent": "Go-http-client/1.1"})
# Без прокси из окружения оператора: billing-service ходит в API напрямую.
opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())
body = b""
try:
    with opener.open(req, timeout=20) as r:
        code = r.status
except urllib.error.HTTPError as e:
    code = e.code
    try:
        body = e.read(4096)
    except Exception:
        body = b""
except Exception as e:
    print("RESULT=network")
    print("DETAIL=" + type(e).__name__ + ": " + str(e)[:300].replace(secret, "***"))
    sys.exit(4)
print("HTTP=" + str(code))
text = body.decode("utf-8", "replace")
msg = ""
try:
    msg = str(json.loads(text).get("message") or "")
except Exception:
    msg = ""
if not msg:
    msg = text
msg = " ".join(msg.split())[:200]
for s in (secret, merchant):
    if s:
        msg = msg.replace(s, "***")
print("DETAIL=" + msg)
if code == 404:
    print("RESULT=ok"); sys.exit(0)
if code == 403 and "cloudflare" in text.lower():
    # Ответ самого Cloudflare, а не Platega: ключи этим запросом не проверены.
    print("RESULT=cloudflare"); sys.exit(5)
if code in (401, 403):
    print("RESULT=rejected"); sys.exit(2)
print("RESULT=unexpected"); sys.exit(4)
'
set +e
preflight="$(compose config --format json 2>/dev/null | python3 -I -c "$PREFLIGHT_PY")"
rc=$?
set -e
PUBLIC_DOMAIN="$(sed -n 's/^DOMAIN=//p' <<<"$preflight")"
API_BASE="$(sed -n 's/^BASE=//p' <<<"$preflight")"
http_code="$(sed -n 's/^HTTP=//p' <<<"$preflight")"
detail="$(sed -n 's/^DETAIL=//p' <<<"$preflight")"
case "$rc" in
0) say "  $API_BASE: ключи приняты (запрос несуществующей транзакции → HTTP $http_code)" ;;
2) die "Platega не приняла ключи ($API_BASE → HTTP $http_code${detail:+: $detail}). Проверьте ID мерчанта и API-ключ в ЛК Platega и запустите скрипт ещё раз. Сервисы не перезапускались." ;;
5) die "Cloudflare перед API Platega не пропустил запрос с Центра ($API_BASE → HTTP $http_code${detail:+: $detail}). Ключи не проверены, сервисы не перезапускались. Сообщите в поддержку Platega IP Центра и ответ выше." ;;
3)
	if grep -q 'RESULT=disabled' <<<"$preflight"; then
		die "в .env стоит PLATEGA_ENABLED=false — Platega выключена рубильником. Сервисы не перезапускались."
	fi
	die "ключи Platega в .env не заданы. Сервисы не перезапускались."
	;;
*)
	if [ -n "$http_code" ]; then
		die "неожиданный ответ Platega ($API_BASE → HTTP $http_code${detail:+: $detail}). Сервисы не перезапускались."
	fi
	die "Центр не смог обратиться к $API_BASE (${detail:-нет ответа}). Сервисы не перезапускались."
	;;
esac

# ---------------------------------------------------------------------------
# 3. Пересоздание billing-service и tg-bot-gateway.
# ---------------------------------------------------------------------------

say ""
say "════ 3/4 Пересоздание billing-service и tg-bot-gateway"
since="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
compose up -d --no-deps --force-recreate billing-service tg-bot-gateway

health=""
for _ in $(seq 1 60); do
	health="$(docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{end}}' "$BILLING_CONTAINER" 2>/dev/null || true)"
	[ "$health" = healthy ] && break
	sleep 2
done
[ "$health" = healthy ] || die "billing-service не стал healthy за 2 минуты (сейчас: ${health:-нет данных}). Журнал: docker logs --tail 50 $BILLING_CONTAINER"
say "  billing-service: healthy"

sleep 5
bot_state="$(docker inspect -f '{{.State.Status}} {{.RestartCount}}' "$BOT_CONTAINER" 2>/dev/null || true)"
case "$bot_state" in
"running 0") say "  tg-bot-gateway: работает" ;;
*) die "tg-bot-gateway не работает стабильно (состояние: ${bot_state:-нет данных}). Журнал: docker logs --tail 50 $BOT_CONTAINER" ;;
esac

# ---------------------------------------------------------------------------
# 4. Проверки.
# ---------------------------------------------------------------------------

say ""
say "════ 4/4 Проверка"
logs="$(docker logs --since "$since" "$BILLING_CONTAINER" 2>&1 || true)"
if grep -qF '"msg":"billing: Platega enabled"' <<<"$logs"; then
	say "  ✓ billing-service: Platega включена ($(grep -F '"msg":"billing: Platega enabled"' <<<"$logs" | tail -n1 | python3 -I -c 'import json,sys; d=json.loads(sys.stdin.read()); print("api_base=%s, способ оплаты %s" % (d.get("api_base"), d.get("payment_method")))' 2>/dev/null || true))"
else
	grep -E 'Platega configuration is invalid|Platega client init failed' <<<"$logs" | tail -n 3 | sed 's/^/    /' >&2 || true
	die "billing-service не включил Platega (нет записи «billing: Platega enabled» в журнале)"
fi

code_local="$(curl -s --noproxy '*' -o /dev/null -m 10 -w '%{http_code}' -X POST -H 'Content-Type: application/json' --data '{}' "$BILLING_LOCAL/webhooks/platega" || true)"
if [ "$code_local" = 401 ]; then
	say "  ✓ колбэк в billing-service: запрос без ключей отклонён (401)"
else
	die "колбэк в billing-service ответил $code_local вместо 401"
fi

if [ -n "$PUBLIC_DOMAIN" ]; then
	code_ext="$(curl -s --noproxy '*' -o /dev/null -m 15 -w '%{http_code}' -X POST -H 'Content-Type: application/json' --data '{}' "https://$PUBLIC_DOMAIN/webhooks/platega" || true)"
	if [ "$code_ext" = 401 ]; then
		say "  ✓ https://$PUBLIC_DOMAIN/webhooks/platega доступен через nginx с доверенным сертификатом (401 без ключей)"
	else
		say "  ВНИМАНИЕ: https://$PUBLIC_DOMAIN/webhooks/platega ответил «${code_ext:-нет ответа}» вместо 401 —"
		say "  проверьте nginx (location = /webhooks/platega → 127.0.0.1:8082) и сертификат домена."
	fi
fi

say ""
say "Готово: Platega подключена, «Способ 1 - рекомендуемый» в боте принимает оплату."
say ""
say "Адрес колбэка для ЛК Platega (Настройки → Callback URLs):"
say "  https://${PUBLIC_DOMAIN:-<PUBLIC_DOMAIN>}/webhooks/platega"
say "Без колбэка оплата тоже подтвердится — воркер сверки опрашивает Platega каждую минуту;"
say "с колбэком подписка выдаётся через секунды после оплаты."
