#!/usr/bin/env bash
# Показать, что сейчас получает в подписке настоящий пользователь.
#
#   scripts/check_subscription_feed.sh [--keep SERVER_KEY]
#
# Запуск на Центре. Берёт ссылку подписки пользователя с действующим доступом,
# запрашивает её у оркестратора локально (127.0.0.1:8084) так, как это делают
# клиенты Xray (v2RayTun, Streisand) и Happ/Incy, и выводит:
#   - каждую строку подписки: протокол, адрес и название;
#   - что все адреса принадлежат серверу каскада (по умолчанию cas-main-1);
#   - что в подписке Happ/Incy нет профиля маршрутизации (.../routing/...):
#     такой профиль заставляет эти клиенты скачивать геофайлы.
# Ссылка (токен) пользователя не выводится. Ничего не меняет.

set +x
set -Eeuo pipefail
umask 077

readonly SCRIPT_NAME="check_subscription_feed.sh"
KEEP="cas-main-1"
PG_CONTAINER="vpn-platform-postgres"
FEED_LOCAL="${HV_FEED_LOCAL:-http://127.0.0.1:8084}"

say() { printf '%s\n' "$*" >&2; }
die() {
	say "ОШИБКА: $*"
	exit 1
}

while [ "$#" -gt 0 ]; do
	case "$1" in
	--keep)
		[ "$#" -ge 2 ] || die "Использование: $SCRIPT_NAME [--keep SERVER_KEY]"
		KEEP="$2"
		shift 2
		;;
	*) die "Использование: $SCRIPT_NAME [--keep SERVER_KEY]" ;;
	esac
done
[[ "$KEEP" =~ ^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$ ]] || die "--keep: неверный ключ сервера"
command -v python3 >/dev/null 2>&1 || die "нужен python3"
command -v curl >/dev/null 2>&1 || die "нужен curl"

psql_c() {
	docker exec -i "$PG_CONTAINER" sh -c 'exec psql -X -q -v ON_ERROR_STOP=1 -At -F "|" -U "$POSTGRES_USER" -d "$POSTGRES_DB" "$@"' psql "$@"
}

token="$(psql_c <<'SQL'
SELECT st.token
FROM subscription_tokens st
JOIN user_subscriptions us ON us.telegram_id = st.telegram_id
WHERE st.revoked_at IS NULL
  AND ((us.status IN ('active', 'trial') AND us.expires_at > now())
       OR (us.status = 'grace' AND us.grace_until > now()))
ORDER BY (us.status = 'active') DESC, us.expires_at DESC
LIMIT 1;
SQL
)"
[ -n "$token" ] || die "нет пользователя с действующим доступом — проверять нечего"

hosts="$(psql_c -v keep="$KEEP" <<'SQL'
SELECT DISTINCT lower(btrim(h)) FROM (
    SELECT public_host AS h FROM vpn_servers WHERE server_key = :'keep'
    UNION ALL SELECT address FROM vpn_reality_endpoints WHERE server_key = :'keep' AND enabled
    UNION ALL SELECT address FROM vpn_xhttp_endpoints WHERE server_key = :'keep' AND enabled
    UNION ALL SELECT address FROM vpn_hysteria_endpoints WHERE server_key = :'keep' AND enabled
    UNION ALL SELECT address FROM vpn_cdn_endpoints WHERE server_key = :'keep' AND enabled
) t WHERE btrim(h) <> '';
SQL
)"

tmp="$(mktemp -d)"
trap 'rm -rf -- "$tmp"' EXIT
# Адрес с токеном передаётся curl через stdin (-K -), а не аргументом команды.
code_x="$(printf 'url = "%s"\n' "$FEED_LOCAL/sub/$token?c=xray" | curl -s --noproxy '*' -m 15 -A 'v2rayTun/check' -o "$tmp/xray.b" -w '%{http_code}' -K - || true)"
code_h="$(printf 'url = "%s"\n' "$FEED_LOCAL/sub/$token?c=happ" | curl -s --noproxy '*' -m 15 -A 'Happ/check' -o "$tmp/happ.b" -w '%{http_code}' -K - || true)"
[ "$code_x" = 200 ] || die "оркестратор ответил $code_x на запрос подписки"
[ "$code_h" = 200 ] || die "оркестратор ответил $code_h на запрос подписки Happ"

KEEP="$KEEP" HOSTS="$hosts" TMPD="$tmp" python3 -I - <<'PY'
import base64, os, sys, urllib.parse

tmp = os.environ["TMPD"]
keep_hosts = {h.strip().lower() for h in os.environ["HOSTS"].splitlines() if h.strip()}

def decode(raw):
    raw = raw.strip()
    try:
        return base64.b64decode(raw + b"=" * (-len(raw) % 4)).decode("utf-8")
    except Exception:
        return raw.decode("utf-8", "replace")

ok = True
lines = [l for l in decode(open(os.path.join(tmp, "xray.b"), "rb").read()).splitlines() if "://" in l]
print("Строки подписки (%d):" % len(lines))
for l in lines:
    u = urllib.parse.urlsplit(l)
    host = (u.hostname or "").lower()
    name = urllib.parse.unquote(u.fragment)
    mark = "✓" if host in keep_hosts else "✗"
    if host not in keep_hosts:
        ok = False
    print("  %s %-10s %-28s %s" % (mark, u.scheme, host, name))
if not lines:
    ok = False
    print("  ✗ подписка пуста")

happ_lines = [l for l in decode(open(os.path.join(tmp, "happ.b"), "rb").read()).splitlines() if "://" in l]
routing = [l for l in happ_lines if "://routing/" in l or "://autorouting/" in l]
servers = [l for l in happ_lines if l not in routing]
bad = sorted({(urllib.parse.urlsplit(l).hostname or "").lower() for l in servers} - keep_hosts)
print("Подписка Happ/Incy:")
if servers and not bad:
    print("  ✓ строк серверов: %d, все — %s" % (len(servers), os.environ["KEEP"]))
else:
    ok = False
    print("  ✗ строк серверов: %d, чужие адреса: %s" % (len(servers), ", ".join(bad) or "—"))
if routing:
    ok = False
    for l in routing:
        print("  ✗ профиль маршрутизации: %s… — Happ/Incy будут качать геофайлы" % l[:40])
else:
    print("  ✓ профиля маршрутизации нет — Happ и Incy не качают геофайлы из-за подписки")

if ok:
    print("Итог: в подписке только сервер %s, профиля маршрутизации с геофайлами нет." % os.environ["KEEP"])
else:
    print("Итог: есть отклонения (отмечены ✗).")
    sys.exit(1)
PY
