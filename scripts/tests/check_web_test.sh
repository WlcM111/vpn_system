#!/usr/bin/env bash
# Тесты scripts/check_web.sh.
#
#   bash scripts/tests/check_web_test.sh
#
# Вместо docker, curl и openssl работают подставные команды: ответы берутся из
# состояния сценария (файл state), запросов наружу и к контейнерам нет.

set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
PASS=0
FAIL=0
WORK="$(mktemp -d)"
trap 'rm -rf -- "$WORK"' EXIT
mkdir -p "$WORK/bin"
SECRET=5ec7e75ec7e75ec7e75ec7e75ec7e75ec7e75ec7e75ec7e75ec7e75ec7e75ec7

cat >"$WORK/.env" <<'ENV'
PUBLIC_DOMAIN="main.example.com" # домен уведомлений
WEB_PUBLIC_URL='https://house.example.com'
MAIL_API_KEY='mail-key"$1'
MAIL_FROM='noreply@example.com'
ENV

cat >"$WORK/bin/docker" <<'PY'
#!/usr/bin/env python3
import json, os, sys
s = json.load(open(os.environ["STATE"]))
open(os.environ["STATE"] + ".argv", "a").write("docker " + " ".join(sys.argv[1:]) + "\n")
if sys.argv[1] == "inspect":
    name = sys.argv[-1].removeprefix("vpn-platform-")
    if "Health" in sys.argv[3]:
        print(s["health"])
    else:
        print("\n".join(f"{k}={v}" for k, v in s["env"].get(name, {}).items()))
elif sys.argv[1] == "exec":
    sql = sys.stdin.read()
    if not sql.lstrip().startswith("SELECT"):
        sys.exit("check_web.sh must only read: " + sql)
    if "schema_migrations" in sql:
        print("\n".join(s["migrations"]))
    elif "agent_version" in sql:
        sys.exit("no database") if s["stale_agents"] is None else print(s["stale_agents"])
    else:
        print(s["old_nodes"])
else:
    sys.exit("unexpected docker " + sys.argv[1])
PY

cat >"$WORK/bin/openssl" <<'PY'
#!/usr/bin/env python3
import json, os, sys
s = json.load(open(os.environ["STATE"]))
if sys.argv[1] == "s_client":
    print("cert" if s["cert"] else "")
elif not sys.stdin.read().strip():
    sys.exit(1)
elif "-enddate" in sys.argv:
    print("notAfter=" + s["cert"])
else:
    sys.exit(0 if s["cert_fresh"] else 1)
PY

cat >"$WORK/bin/curl" <<'PY'
#!/usr/bin/env python3
import json, os, sys
s = json.load(open(os.environ["STATE"]))
args = sys.argv[1:]
open(os.environ["STATE"] + ".argv", "a").write("curl " + " ".join(args) + "\n")
o = {"headers": [], "method": "GET"}
i = 0
while i < len(args):
    a = args[i]
    if a in ("-o", "-w", "-D", "-X", "-H", "-m", "-K", "--data", "--noproxy"):
        v = args[i + 1]
        i += 1
        if a == "-H":
            o["headers"].append(v)
        elif a == "-X":
            o["method"] = v
        else:
            o[a] = v
    elif a.startswith("http"):
        o["url"] = a
    i += 1
if "-K" in o:
    for line in sys.stdin.read().splitlines():
        k, _, v = line.partition(" = ")
        v = v.strip('"').replace('\\"', '"').replace("\\\\", "\\")
        if k == "header":
            o["headers"].append(v)
        elif k == "request":
            o["method"] = v
        else:
            o[k] = v
url = o["url"]
site = "https://house.example.com"
code, body, redirect = 404, "", ""
if url.startswith(site):
    path = url[len(site):]
    # Кабинет сервер отдаёт одной заготовкой: свой заголовок страница ставит в браузере.
    titles = {"/": "House VPN — VPN", "/login": "Вход", "/help": s["help"], "/help/apple-region": "Как сменить страну App Store",
              "/legal/offer": "Публичная оферта", "/app/connect": "Кабинет", "/app/devices": "Кабинет", "/connect": "Подключение"}
    if not s["site"]:
        code = 0
    elif path in titles:
        code, body = 200, f'<title>{titles[path]}</title><script src="/assets/index-A1_b2.js"></script>'
    elif path.startswith("/assets/"):
        code = 200
    elif path == "/go/bot":
        code, redirect = 302, "https://t.me/house_bot" + s["start"]
    elif path == "/api/me":
        code, body = 200, '{"signed_in":false}'
    elif path.startswith("/api/") and o["method"] == "POST":
        own = "X-House-Request: 1" in o["headers"] and "Origin: " + site in o["headers"]
        code = 401 if own and path == "/api/checkout" else 403
elif url == "http://house.example.com/login":
    code, redirect = 301, site + "/login"
elif url.startswith("https://api.smtp.bz/v1/"):
    if "Authorization: " + 'mail-key"$1' not in o["headers"]:
        sys.exit("the mail key is distorted")
    code = s["mail_domain"] if "/domain/" in url else s["mail"]
elif url.startswith("https://api.telegram.org/bot"):
    body = json.dumps({"ok": True, "result": {"username": s["bot"]}}) if s["bot"] else ""
elif url == "https://api.yookassa.ru/v3/me":
    code, body = s["shop"], json.dumps({"status": "enabled", "test": False, "fiscalization_enabled": s["receipts"]})
elif url == "https://main.example.com/webhooks/yookassa/hook-token" and o["method"] == "GET":
    code = 405
elif url == "https://main.example.com/webhooks/platega":
    code = 401
out = "" if o.get("-o") else body
if o.get("-D"):
    out = "\r\n".join(["HTTP/2 200", *s["headers"], "", ""])
w = o.get("-w", "").replace("\\n", "\n").replace("%{http_code}", f"{code:03d}").replace("%{redirect_url}", redirect)
sys.stdout.write(out + w)
PY
chmod +x "$WORK"/bin/*

# Состояние, при котором всё в порядке; сценарий меняет его выражением Python.
state() { # выражение над s
	STATE="$WORK/state" ROOT="$ROOT" SECRET="$SECRET" python3 -I - "$1" <<'PY'
import glob, json, os, sys
key = os.environ["SECRET"]
place = {"EXTRA_DEVICE_PRICE_RUB": "29", "EXTRA_DEVICE_BILLING": "monthly", "DEVICE_LIMIT_ENABLED": "true"}
s = {
    "health": "healthy", "site": True, "help": "Помощь", "cert": "Mar 28 10:00:00 2027 GMT", "cert_fresh": True,
    "headers": ["content-security-policy: default-src 'none'", "strict-transport-security: max-age=1",
                "x-content-type-options: nosniff", "Referrer-Policy: no-referrer"],
    "env": {
        "web-gateway": {"HOUSE_WEB_SECRET": key, "WEB_PUBLIC_URL": "https://house.example.com", "WEB_BOT_USERNAME": "house_bot", **place},
        "tg-bot-gateway": {"HOUSE_WEB_SECRET": key, "WEB_PUBLIC_URL": "https://house.example.com", "TELEGRAM_BOT_TOKEN": "1:bot-token",
                           "TG_HTTPS_PROXY": "http://user:proxy-pass@10.0.0.1:3128", "YOOKASSA_CHECKOUT_ENABLED": "true", **place},
        "billing-service": {"YOOKASSA_SHOP_ID": "100500", "YOOKASSA_SECRET_KEY": "shop-key", "YOOKASSA_WEBHOOK_TOKEN": "hook-token",
                            "YOOKASSA_CHECKOUT_ENABLED": "true", **place},
        "user-subscription-service": {"DEVICE_LIMIT_ENABLED": "true"}, "vpn-orchestrator-service": {"DEVICE_LIMIT_ENABLED": "true"},
    },
    "start": "?start=v_ZA",
    "migrations": [os.path.relpath(f, os.environ["ROOT"] + "/migrations") for f in glob.glob(os.environ["ROOT"] + "/migrations/*/*.sql")],
    "old_nodes": "", "stale_agents": "", "receipts": False, "mail": 200, "mail_domain": 200, "bot": "House_Bot", "shop": 200,
}
exec(sys.argv[1])
json.dump(s, open(os.environ["STATE"], "w"))
PY
	rm -f "$WORK/state.argv"
	STATE="$WORK/state" PATH="$WORK/bin:$PATH" HV_NGINX_DIR="$WORK/nginx" bash "$ROOT/scripts/check_web.sh" --env-file "$WORK/.env" >"$WORK/out" 2>&1
	rc=$?
}
expect() { # название, код возврата, строка, которая должна быть, [сколько отметок ✗]
	local bad_marks
	bad_marks="$(grep -c '✗ ' "$WORK/out")"
	[ "$2" = 0 ] || bad_marks=$((bad_marks - $(grep -c 'Есть отметки ✗' "$WORK/out")))
	if [ "$rc" = "$2" ] && grep -qF -- "$3" "$WORK/out" && [ "$bad_marks" = "${4:-0}" ]; then
		PASS=$((PASS + 1))
		printf 'PASS %s\n' "$1"
	else
		FAIL=$((FAIL + 1))
		printf 'FAIL %s: код %s, отметок ✗ %s\n' "$1" "$rc" "$bad_marks"
		sed 's/^/    /' "$WORK/out"
	fi
}

state 'pass'
expect "T1 всё в порядке" 0 "Готово: сайт работает."
if ! grep -qE "$SECRET|mail-key|bot-token|proxy-pass|shop-key|hook-token" "$WORK/out" "$WORK/state.argv"; then
	PASS=$((PASS + 1))
	echo "PASS T2 секретов нет ни в выводе, ни в аргументах команд"
else
	FAIL=$((FAIL + 1))
	echo "FAIL T2 секрет попал в вывод или аргументы"
fi
state 's["env"]["web-gateway"]["HOUSE_WEB_SECRET"] = "0" * 64'
expect "T3 разные ключи у сайта и бота" 1 "ключи сайта и бота различаются" 1
state 's["migrations"].remove("web-gateway/0001_web_auth.sql")'
expect "T4 не применена миграция" 1 "не применены миграции: web-gateway/0001_web_auth.sql" 1
state 's["site"] = False; s["health"] = "starting"'
expect "T5 сайт не отвечает: проверка доходит до конца" 1 "все узлы присылают полные данные" 18
state 's["env"]["billing-service"]["YOOKASSA_CHECKOUT_ENABLED"] = "false"'
expect "T6 ЮKassa выключена в биллинге" 1 "приём платежей выключен" 1
state 's["shop"] = 401'
expect "T7 ключи ЮKassa не подходят" 1 "ЮKassa не приняла ключи" 1
state 's["shop"] = 0; s["bot"] = ""; s["mail"] = 0'
expect "T8 провайдеры не ответили: это не ошибка сайта" 0 "ЮKassa не ответила с сервера"
state 's["mail"] = 401'
expect "T9 ключ smtp.bz не подходит" 1 "ключ не принят" 1
state 's["mail_domain"] = 404'
expect "T10 домен отправителя не найден" 0 "smtp.bz не показал домен example.com"
state 's["bot"] = "other_bot"'
expect "T11 токен другого бота" 1 "а токен принадлежит @other_bot" 1
state 's["old_nodes"] = "cas-main-1"'
expect "T12 прежний агент на узле" 0 "прежний агент или нет свежих данных: cas-main-1"
state 's["stale_agents"] = "cas-main-1 cas-main-2"'
expect "T12б агент, который рвёт соединения" 0 "агент старше 1.2.0: cas-main-1 cas-main-2."
state 's["stale_agents"] = None'
expect "T12в версия агента неизвестна" 0 "агент старше 1.2.0: (нет данных)."
state 's["cert_fresh"] = False'
expect "T13 сертификат скоро истечёт" 1 "сертификат истекает" 1
state 's["headers"].pop(0)'
expect "T14 нет защитного заголовка" 1 "нет заголовков: content-security-policy" 1

state 's["receipts"] = True'
expect "T15 магазин требует чеки" 0 "включены чеки по 54-ФЗ"

state 's["help"] = "Welcome to nginx!"'
expect "T16 по адресу открывается чужая страница" 1 "/help открывает не ту страницу" 1

state 's["start"] = ""'
expect "T17 ссылка на бота без источника" 1 "ссылка на бота /go/bot отвечает" 1
state 's["env"]["tg-bot-gateway"]["EXTRA_DEVICE_PRICE_RUB"] = "39"'
expect "T18 цена места в боте другая" 1 "цена места различается: биллинг — 29 ₽, monthly, бот — 39 ₽, monthly" 1
state 's["env"]["vpn-orchestrator-service"]["DEVICE_LIMIT_ENABLED"] = "false"'
expect "T19 предел устройств включён не везде" 1 "предел устройств включён не во всех сервисах" 1
state 'pass'
expect "T20 ссылки в журналах nginx: предупреждение" 0 "личные ссылки попадают в журналы nginx"
mkdir -p "$WORK/nginx/snippets" && touch "$WORK/nginx/snippets/house-vpn-links.conf"
state 'pass'
expect "T21 nginx поправлен" 0 "личные ссылки не пишутся в журналы nginx"

printf '\nPASS=%s FAIL=%s\n' "$PASS" "$FAIL"
[ "$FAIL" = 0 ]
