#!/usr/bin/env bash
# Показать, что сейчас получают в подписке настоящие пользователи.
#
#   scripts/check_subscription_feed.sh
#
# Запуск на Центре. Берёт ссылки двух пользователей с действующим доступом —
# обычного и пробного, — запрашивает их у оркестратора локально
# (127.0.0.1:8084) так, как это делают клиенты Xray (v2RayTun, Streisand) и
# Happ/Incy, и проверяет:
#   - обычный пользователь получает по серверу на каждую страну, для которой
#     есть работающие серверы (включены в vpn_servers и имеют включённый
#     пул-айтем), и ничего лишнего;
#   - пробный — только сервер из TRIAL_SERVER оркестратора;
#   - в подписке Happ/Incy нет профиля маршрутизации (.../routing/...): такой
#     профиль заставляет эти клиенты скачивать геофайлы.
# Ссылки (токены) пользователей не выводятся. Ничего не меняет.

set +x
set -Eeuo pipefail
umask 077

PG_CONTAINER="vpn-platform-postgres"
ORCH_CONTAINER="vpn-platform-vpn-orchestrator-service"
FEED_LOCAL="${HV_FEED_LOCAL:-http://127.0.0.1:8084}"

die() {
	printf 'ОШИБКА: %s\n' "$*" >&2
	exit 1
}
[ "$#" -eq 0 ] || die "параметров нет (Использование: check_subscription_feed.sh)"
command -v python3 >/dev/null 2>&1 || die "нужен python3"

trial_server="$(docker inspect -f '{{range .Config.Env}}{{println .}}{{end}}' "$ORCH_CONTAINER" | sed -n 's/^TRIAL_SERVER=//p')" ||
	die "нет контейнера $ORCH_CONTAINER"

# Токены уходят в проверку через stdin, а не аргументом команды.
data="$(
	docker exec -i "$PG_CONTAINER" sh -c 'exec psql -X -q -v ON_ERROR_STOP=1 -At -U "$POSTGRES_USER" -d "$POSTGRES_DB"' <<'SQL'
WITH working AS (
    SELECT server_key, public_host FROM vpn_servers s
    WHERE enabled AND EXISTS (SELECT 1 FROM vpn_pool_items p WHERE p.server_key = s.server_key AND p.enabled)
), hosts AS (
    SELECT server_key, public_host AS host FROM working
    UNION SELECT server_key, address FROM vpn_reality_endpoints WHERE enabled
    UNION SELECT server_key, address FROM vpn_xhttp_endpoints WHERE enabled
    UNION SELECT server_key, address FROM vpn_hysteria_endpoints WHERE enabled
    UNION SELECT server_key, address FROM vpn_cdn_endpoints WHERE enabled
), tokens AS (
    SELECT us.status, st.token, us.expires_at
    FROM subscription_tokens st JOIN user_subscriptions us ON us.telegram_id = st.telegram_id
    WHERE st.revoked_at IS NULL AND us.status IN ('active', 'trial') AND us.expires_at > now() + interval '5 minutes'
)
SELECT json_build_object(
    'servers', (SELECT json_object_agg(server_key, list) FROM (
        SELECT w.server_key, json_agg(DISTINCT lower(btrim(h.host))) AS list
        FROM working w JOIN hosts h ON h.server_key = w.server_key AND btrim(h.host) <> ''
        GROUP BY w.server_key) t),
    'countries', (SELECT json_agg(list) FROM (
        SELECT json_agg(DISTINCT p.server_key) AS list
        FROM vpn_pool_items p JOIN working w ON w.server_key = p.server_key
        WHERE p.enabled GROUP BY p.country_code) c),
    'active', (SELECT token FROM tokens WHERE status = 'active' ORDER BY expires_at DESC LIMIT 1),
    'trial', (SELECT token FROM tokens WHERE status = 'trial' ORDER BY expires_at DESC LIMIT 1));
SQL
)" || die "не удалось прочитать серверы из базы"

printf '%s' "$data" | TRIAL="$trial_server" FEED="$FEED_LOCAL" python3 -I -c '
import base64, json, os, sys, urllib.parse, urllib.request

data = json.load(sys.stdin)
servers = {k: set(v) for k, v in (data["servers"] or {}).items()}
trial = os.environ["TRIAL"].strip()
opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
ok = True


def fetch(token, client, agent):
    url = "%s/sub/%s?c=%s" % (os.environ["FEED"], urllib.parse.quote(token, safe=""), client)
    with opener.open(urllib.request.Request(url, headers={"User-Agent": agent}), timeout=15) as r:
        raw = r.read().strip()
    try:
        text = base64.b64decode(raw + b"=" * (-len(raw) % 4)).decode("utf-8")
    except ValueError:
        text = raw.decode("utf-8", "replace")
    return [line for line in text.splitlines() if "://" in line]


def check(label, token, want):
    """want — список стран, страна — список серверов, любой из которых подходит."""
    global ok
    if not token:
        print("  %s: нет пользователя с таким доступом — пропущено" % label)
        return
    for client, agent in (("xray", "v2rayTun/check"), ("happ", "Happ/check")):
        try:
            lines = fetch(token, client, agent)
        except Exception as e:
            ok = False
            print("  ✗ %s, %s: подписка не получена (%s)" % (label, client, type(e).__name__))
            continue
        routing = [line for line in lines if "://routing/" in line or "://autorouting/" in line]
        links = [urllib.parse.urlsplit(line) for line in lines if line not in routing]
        hosts = {(u.hostname or "").lower() for u in links}
        problems = []
        if not links:
            problems.append("подписка пуста")
        extra = hosts - set().union(*[servers.get(s, set()) for group in want for s in group])
        if extra:
            problems.append("чужие адреса: " + ", ".join(sorted(extra)))
        for group in want:
            if not any(hosts & servers.get(s, set()) for s in group):
                problems.append("нет строк сервера " + " или ".join(group))
        if routing:
            problems.append("есть профиль маршрутизации — клиент будет качать геофайлы")
        if client == "xray":
            print("  %s — строк: %d" % (label, len(links)))
            for u in links:
                print("      %-10s %s" % (u.scheme, urllib.parse.unquote(u.fragment)))
        if problems:
            ok = False
            print("  ✗ %s, %s: %s" % (label, client, "; ".join(problems)))
        else:
            print("  ✓ %s, %s: %s" % (label, client, " + ".join("/".join(group) for group in want)))


print("Подписка (серверы в работе: %s):" % (", ".join(sorted(servers)) or "нет"))
if not servers:
    ok = False
    print("  ✗ нет ни одного включённого сервера с пул-айтемом")
else:
    check("обычный доступ", data["active"], sorted(sorted(group) for group in data["countries"]))
    if trial in servers:
        check("пробный доступ", data["trial"], [[trial]])
    else:
        print("  пробный доступ: TRIAL_SERVER=%s — не ключ сервера, сверка пропущена" % (trial or "(пусто)"))
sys.exit(0 if ok else 1)
' || die "в подписке есть отклонения (отмечены ✗)"
