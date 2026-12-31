#!/usr/bin/env bash
# Тесты scripts/setup_web_nginx.sh и deploy/nginx/house-web.conf.template.
#
#   sudo bash scripts/tests/setup_web_nginx_test.sh
#
# Нужны root, nginx, openssl, curl и python3. Сценарии идут в отдельных
# сетевом и файловом пространствах имён: настоящие nginx, /etc/nginx и порты
# машины не затрагиваются. certbot подставной, запросов наружу нет.

set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
if [ "$(id -u)" != 0 ]; then
	echo "Нужен root: sudo bash $0" >&2
	exit 2
fi
for tool in nginx openssl curl python3 unshare ip; do
	command -v "$tool" >/dev/null 2>&1 || {
		echo "Нет $tool" >&2
		exit 2
	}
done
if [ "${IN_NAMESPACE:-0}" != 1 ]; then
	IN_NAMESPACE=1 exec unshare --net --mount --fork bash "$0"
fi
ip link set lo up

PASS=0
FAIL=0
ok() {
	PASS=$((PASS + 1))
	printf 'PASS %s\n' "$1"
}
bad() {
	FAIL=$((FAIL + 1))
	printf 'FAIL %s: %s\n' "$1" "$2"
}
check() { # название, условие…
	local t="$1"
	shift
	if "$@"; then ok "$t"; else bad "$t" "$(tail -4 "$BOX/out" 2>/dev/null | tr '\n' ' ')"; fi
}

BOX="$(mktemp -d)"
mkdir -p "$BOX"/{nginx/sites-available,nginx/sites-enabled,nginx/conf.d,log,le/live,le/renewal,www,bin,backups,scripts,deploy/nginx}
mkdir -p /etc/letsencrypt
cp /etc/hosts "$BOX/hosts"
echo "127.0.0.1 main.example.test sub.example.test house.example.test" >>"$BOX/hosts"
mount --bind "$BOX/hosts" /etc/hosts
mount --bind "$BOX/nginx" /etc/nginx
mount --bind "$BOX/log" /var/log/nginx
mount --bind "$BOX/le" /etc/letsencrypt
cp "$ROOT/scripts/setup_web_nginx.sh" "$BOX/scripts/"
cp "$ROOT/deploy/nginx/house-web.conf.template" "$BOX/deploy/nginx/"
printf 'PUBLIC_DOMAIN="main.example.test"\nWEB_PUBLIC_URL='\''https://house.example.test'\''\n' >"$BOX/.env"

self_signed() { # домен
	mkdir -p "/etc/letsencrypt/live/$1"
	openssl req -x509 -newkey rsa:2048 -nodes -days 90 -subj "/CN=$1" -addext "subjectAltName=DNS:$1" \
		-keyout "/etc/letsencrypt/live/$1/privkey.pem" -out "/etc/letsencrypt/live/$1/fullchain.pem" 2>/dev/null
}
self_signed main.example.test
printf 'account = 0123456789abcdef\n' >/etc/letsencrypt/renewal/main.example.test.conf

# nginx в том же устройстве, что на сервере: чужой сайт в sites-enabled/race-src.
cat >/etc/nginx/nginx.conf <<NGINX
user root;
worker_processes 1;
pid $BOX/nginx.pid;
error_log /var/log/nginx/error.log;
events { worker_connections 256; }
http {
	default_type application/octet-stream;
	include /etc/nginx/conf.d/*.conf;
	include /etc/nginx/sites-enabled/*;
}
NGINX
cat >/etc/nginx/sites-available/race-src <<'NGINX'
server {
    listen 80;
    server_name main.example.test sub.example.test;
    location /.well-known/acme-challenge/ { root /var/www/html; }
    location / { return 301 https://$host$request_uri; }
}
server {
    listen 443 ssl http2;
    server_name main.example.test;
    ssl_certificate /etc/letsencrypt/live/main.example.test/fullchain.pem;
    ssl_certificate_key /etc/letsencrypt/live/main.example.test/privkey.pem;
    ssl_session_cache shared:SSL:10m;
    location = / { default_type text/plain; return 200 "Service."; }
    location / { return 404; }
}
server {
    listen 443 ssl http2;
    server_name sub.example.test;
    ssl_certificate /etc/letsencrypt/live/main.example.test/fullchain.pem;
    ssl_certificate_key /etc/letsencrypt/live/main.example.test/privkey.pem;
    ssl_session_cache shared:SSL:10m;
    location / { return 418; }
}
NGINX
ln -s /etc/nginx/sites-available/race-src /etc/nginx/sites-enabled/race-src
race_sum="$(sha256sum /etc/nginx/sites-available/race-src)"

# systemctl машины про этот nginx ничего не знает.
printf '#!/bin/sh\nexit 1\n' >"$BOX/bin/systemctl"
cat >"$BOX/bin/certbot" <<'CERTBOT'
#!/usr/bin/env bash
printf '%s\n' "$*" >>"$BOX/certbot.log"
[ -e "$BOX/certbot.fail" ] && { echo "Challenge failed for domain" >&2; exit 1; }
# Как настоящий: проверка идёт по http с того же сервера.
mkdir -p "$BOX/www/.well-known/acme-challenge"
self_signed house.example.test
CERTBOT
# docker: контейнер сайта есть, пока не создан файл no-container.
printf '#!/bin/sh\n[ ! -e "$BOX/no-container" ]\n' >"$BOX/bin/docker"
chmod +x "$BOX/bin/"*
export BOX
export -f self_signed

# Контейнер сайта: отвечает 200 и возвращает заголовки, которые до него дошли.
cat >"$BOX/app.py" <<'PY'
import http.server, json
class H(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        body = json.dumps({k.lower(): v for k, v in self.headers.items()}).encode()
        self.send_response(200); self.send_header("Content-Length", str(len(body))); self.end_headers(); self.wfile.write(body)
    def log_message(self, *a): pass
http.server.ThreadingHTTPServer(("127.0.0.1", 8088), H).serve_forever()
PY
start_app() {
	python3 -I "$BOX/app.py" &
	APP=$!
	for _ in $(seq 1 50); do curl -s -o /dev/null --noproxy '*' http://127.0.0.1:8088/ && return; sleep 0.1; done
}
stop_app() {
	kill "$APP" 2>/dev/null
	wait "$APP" 2>/dev/null
}
run() {
	PATH="$BOX/bin:$PATH" HV_WEBROOT="$BOX/www" HV_BACKUP_ROOT="$BOX/backups" HV_CURL_INSECURE=1 \
		bash "$BOX/scripts/setup_web_nginx.sh" --env-file "$BOX/.env" "$@" >"$BOX/out" 2>&1
}
web() { curl -sk --noproxy '*' -m 5 "$@"; }
code() { web -o /dev/null -w '%{http_code}' "$@"; }
others_ok() {
	[ "$(code https://main.example.test/)" = 200 ] && [ "$(code https://sub.example.test/)" = 418 ] &&
		[ "$(sha256sum /etc/nginx/sites-available/race-src)" = "$race_sum" ]
}
finish() {
	stop_app
	nginx -s stop 2>/dev/null
	rm -rf "$BOX"
	printf '\nPASS=%d FAIL=%d\n' "$PASS" "$FAIL"
}
trap finish EXIT

start_app
nginx || exit 2

# N1: certbot отказал — сайта в nginx нет, остальное работает.
touch "$BOX/certbot.fail"
run
rc=$?
n1() { [ "$rc" = 1 ] && [ ! -e /etc/nginx/sites-enabled/house-web ] && [ ! -e /etc/nginx/sites-available/house-web ] && others_ok && nginx -t 2>/dev/null; }
check "N1 сертификат не выпустился: всё как было" n1
rm "$BOX/certbot.fail" "$BOX/certbot.log"

# N2: первая установка.
run
rc=$?
n2() { [ "$rc" = 0 ] && [ "$(code https://house.example.test/)" = 200 ] && others_ok && grep -q "остальные домены отвечают так же" "$BOX/out"; }
check "N2 сайт открыт, остальные домены не изменились" n2
n2b() {
	grep -q -- "certonly --webroot -w $BOX/www -d house.example.test --deploy-hook systemctl reload nginx --account 0123456789abcdef --non-interactive" "$BOX/certbot.log" &&
		! grep -q -- "--agree-tos" "$BOX/certbot.log"
}
check "N2b certbot: учётная запись сервера, перезагрузка при продлении, условия за владельца не принимаются" n2b

# N3: повторный запуск ничего не выпускает заново.
run
rc=$?
n3() { [ "$rc" = 0 ] && [ "$(wc -l <"$BOX/certbot.log")" = 1 ] && [ "$(code https://house.example.test/login)" = 200 ] && [ -n "$(ls -A "$BOX/backups")" ]; }
check "N3 повторный запуск: сертификат тот же, прежний файл сохранён" n3

# N4: переход с http и служебные адреса.
n4() {
	[ "$(web -o /dev/null -w '%{http_code} %{redirect_url}' 'http://house.example.test/app?x=1')" = "301 https://house.example.test/app?x=1" ] &&
		[ "$(code https://house.example.test/metrics)" = 404 ] && [ "$(code https://house.example.test/readyz)" = 404 ] &&
		[ "$(code https://house.example.test/livez)" = 404 ]
}
check "N4 http ведёт на https, служебные адреса снаружи закрыты" n4

# N5: адрес клиента подставляет nginx, присланный в запросе не проходит.
n5() {
	local headers
	headers="$(web -H 'X-Real-IP: 203.0.113.9' https://house.example.test/api/me)"
	[[ "$headers" == *'"x-real-ip": "127.0.0.1"'* && "$headers" != *203.0.113.9* && "$headers" == *'"host": "house.example.test"'* ]]
}
check "N5 X-Real-IP нельзя подделать" n5

# N6: код приглашения и другие параметры не попадают в журнал.
web -o /dev/null 'https://house.example.test/?ref=secret12'
n6() { grep -q '"GET /" 200' "$BOX/log/house-web.log" && ! grep -rq 'secret12' "$BOX/log"; }
check "N6 параметры адреса не пишутся в журнал" n6

# N7: частые запросы к API получают 429, страницы продолжают открываться.
n7() {
	local codes
	codes="$(seq 1 200 | xargs -P 40 -I{} curl -sk --noproxy '*' -o /dev/null -w '%{http_code}\n' https://house.example.test/api/me)"
	grep -q 429 <<<"$codes" && grep -q 200 <<<"$codes" && [ "$(code https://house.example.test/)" = 200 ]
}
check "N7 ограничение частоты запросов к API" n7

# N8: контейнер перезапускается — человек видит объяснение, API отвечает JSON.
stop_app
sleep 4
run
rc=$?
n8() {
	[ "$rc" = 0 ] && grep -q "контейнер сайта не отвечает" "$BOX/out" &&
		[ "$(code https://house.example.test/)" = 503 ] && web https://house.example.test/app | grep -q "Сайт обновляется" &&
		web https://house.example.test/api/me | python3 -c 'import json,sys; assert json.load(sys.stdin)["error"]["code"] == "unavailable"'
}
check "N8 контейнер недоступен: понятная страница и ответ API" n8

# N8b: первая установка — адрес готовится раньше, чем появится контейнер.
touch "$BOX/no-container"
run
rc=$?
rm -f "$BOX/no-container"
n8b() { [ "$rc" = 0 ] && grep -q "Сайт ещё не запущен: дальше bash" "$BOX/out" && ! grep -q "не отвечает" "$BOX/out"; }
check "N8b сайта ещё нет: адрес и сертификат готовы" n8b
start_app

# N9: файл сайта с ошибкой не ставится, прежний продолжает работать.
cp "$BOX/deploy/nginx/house-web.conf.template" "$BOX/template.ok"
sed -i 's/client_max_body_size 64k;/client_max_body_size;/' "$BOX/deploy/nginx/house-web.conf.template"
run
rc=$?
n9() { [ "$rc" = 1 ] && grep -q "всё возвращено на место" "$BOX/out" && [ "$(code https://house.example.test/)" = 200 ] && nginx -t 2>/dev/null && others_ok; }
check "N9 ошибка в файле сайта: возврат прежнего" n9
cp "$BOX/template.ok" "$BOX/deploy/nginx/house-web.conf.template"

# N10: --remove и возврат.
run --remove
rc=$?
n10() { [ "$rc" = 0 ] && [ ! -e /etc/nginx/sites-enabled/house-web ] && others_ok && [ -s /etc/letsencrypt/live/house.example.test/fullchain.pem ]; }
check "N10 --remove убирает только сайт" n10
run
rc=$?
n10b() { [ "$rc" = 0 ] && [ "$(code https://house.example.test/)" = 200 ]; }
check "N10b сайт возвращается одной командой" n10b
run --remove

# N11: домен уже описан в чужом файле — отказ.
printf 'server { listen 80; server_name x.example.test house.example.test; return 204; }\n' >/etc/nginx/conf.d/old.conf
nginx -s reload
run
rc=$?
n11() { [ "$rc" = 1 ] && grep -q "уже описан в /etc/nginx/conf.d/old.conf" "$BOX/out" && [ ! -e /etc/nginx/sites-enabled/house-web ]; }
check "N11 домен занят другим файлом: отказ" n11
# То же, когда файл подключён ссылкой из sites-enabled, как принято в Ubuntu.
mv /etc/nginx/conf.d/old.conf /etc/nginx/sites-available/old
ln -s /etc/nginx/sites-available/old /etc/nginx/sites-enabled/old
run
rc=$?
n11b() { [ "$rc" = 1 ] && grep -q "уже описан в /etc/nginx/sites-enabled/old" "$BOX/out" && [ ! -e /etc/nginx/sites-enabled/house-web ]; }
check "N11b домен занят файлом из sites-enabled: отказ" n11b
rm /etc/nginx/sites-enabled/old /etc/nginx/sites-available/old
nginx -s reload

# N12: без WEB_PUBLIC_URL скрипт объясняет, что запустить.
echo 'PUBLIC_DOMAIN="main.example.test"' >"$BOX/.env"
run
rc=$?
n12() { [ "$rc" = 1 ] && grep -q "setup_web_env.sh" "$BOX/out"; }
check "N12 нет WEB_PUBLIC_URL: подсказка" n12

[ "$FAIL" = 0 ]
