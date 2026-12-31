#!/usr/bin/env bash
# Тесты scripts/setup_sub_nginx.sh.
#
#   sudo bash scripts/tests/setup_sub_nginx_test.sh
#
# Нужны root, nginx, openssl, curl и python3. Всё идёт в отдельных сетевом и
# файловом пространствах имён: настоящие nginx, /etc/nginx и порты машины не
# затрагиваются.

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
check() { # название, условие…
	local t="$1"
	shift
	if "$@"; then
		PASS=$((PASS + 1))
		printf 'PASS %s\n' "$t"
	else
		FAIL=$((FAIL + 1))
		printf 'FAIL %s: %s\n' "$t" "$(tail -4 "$BOX/out" 2>/dev/null | tr '\n' ' ')"
	fi
}

BOX="$(mktemp -d)"
mkdir -p "$BOX"/{nginx/sites-available,nginx/sites-enabled,nginx/conf.d,log,tls,bin,backups}
mount --bind "$BOX/nginx" /etc/nginx
mount --bind "$BOX/log" /var/log/nginx
openssl req -x509 -newkey rsa:2048 -nodes -days 90 -subj "/CN=main.example.test" \
	-keyout "$BOX/tls/key.pem" -out "$BOX/tls/cert.pem" 2>/dev/null
# systemctl машины про этот nginx ничего не знает.
printf '#!/bin/sh\nexit 1\n' >"$BOX/bin/systemctl"
chmod +x "$BOX/bin/systemctl"
env_file() { # URL ссылок
	printf 'PUBLIC_DOMAIN="main.example.test"\nSUBSCRIPTION_PUBLIC_BASE_URL='\''%s'\''  # ссылки\nWEB_BOT_USERNAME="example_bot"\n' "$1" >"$BOX/.env"
}
env_file https://sub.example.test/sub/

cat >/etc/nginx/nginx.conf <<NGINX
user root;
worker_processes 1;
pid $BOX/nginx.pid;
error_log /var/log/nginx/error.log;
events { worker_connections 512; }
http {
	default_type application/octet-stream;
	access_log /var/log/nginx/access.log;
	include /etc/nginx/conf.d/*.conf;
	include /etc/nginx/sites-enabled/*;
}
NGINX
# То же устройство, что у файла на сервере, и скобки там, где они ничего не значат.
site() {
	cat <<NGINX
server {
    listen 80;
    server_name main.example.test sub.example.test;
    location / { return 301 https://\$host\$request_uri; }
}
server {
    listen 443 ssl;
    server_name main.example.test;
    ssl_certificate $BOX/tls/cert.pem;
    ssl_certificate_key $BOX/tls/key.pem;
    # скобка } в комментарии
    location = /payment-return { default_type text/plain; return 200 "Payment received. Return to Telegram."; }
    location = / { default_type application/json; return 200 '{"a": {"b": "}"'; }
    location /sub/ { return 418; }
    location / { return 404; }
}
server {
    listen 443 ssl;
    server_name sub.example.test;
    ssl_certificate $BOX/tls/cert.pem;
    ssl_certificate_key $BOX/tls/key.pem;
    location /sub/ {
        proxy_pass http://127.0.0.1:8084;
        proxy_set_header Host \$host;
        proxy_read_timeout 10s;
    }
    location /s/ {
        proxy_pass http://127.0.0.1:8084;
    }
    location = / { return 200 "VPN subscription service."; }
    location / { return 404; }
}
NGINX
}
put_site() {
	site >/etc/nginx/sites-available/race-src
	chmod 640 /etc/nginx/sites-available/race-src
	rm -rf /etc/nginx/conf.d/* /etc/nginx/snippets "$BOX/backups"
	mkdir -p "$BOX/backups"
	ln -sfn /etc/nginx/sites-available/race-src /etc/nginx/sites-enabled/race-src
}
put_site

cat >"$BOX/app.py" <<'PY'
import http.server
class H(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        code = 200 if self.path.endswith("good") else 404
        self.send_response(code); self.send_header("Content-Length", "2"); self.end_headers(); self.wfile.write(b"ok")
    def log_message(self, *a): pass
http.server.ThreadingHTTPServer(("127.0.0.1", 8084), H).serve_forever()
PY
python3 -I "$BOX/app.py" &
APP=$!
for _ in $(seq 1 50); do curl -s -o /dev/null --noproxy '*' http://127.0.0.1:8084/ && break || sleep 0.1; done

run() {
	PATH="$BOX/bin:$PATH" HV_BACKUP_ROOT="$BOX/backups" bash "$ROOT/scripts/setup_sub_nginx.sh" --env-file "$BOX/.env" "$@" >"$BOX/out" 2>&1
}
web() { # домен путь аргументы curl…
	local d="$1" p="$2"
	shift 2
	curl -sk --noproxy '*' -m 5 --resolve "$d:443:127.0.0.1" "$@" "https://$d$p"
}
code() { web "$1" "$2" -o /dev/null -w '%{http_code}'; }
finish() {
	kill "$APP" 2>/dev/null
	nginx -s stop 2>/dev/null
	umount /etc/nginx /var/log/nginx 2>/dev/null
	rm -rf "$BOX"
	printf '\nPASS=%d FAIL=%d\n' "$PASS" "$FAIL"
}
trap finish EXIT
nginx || exit 2
CONF=/etc/nginx/sites-available/race-src
sum() { sha256sum "$CONF" | cut -d' ' -f1; }
was="$(sum)"

web sub.example.test /sub/before-good -o /dev/null
web sub.example.test /s/before-good -o /dev/null
s0() { grep -q 'before-good' "$BOX/log/access.log"; }
check "S0 до изменений ссылки видны в журнале" s0

run --dry-run
rc=$?
s1() { [ "$rc" = 0 ] && [ "$(sum)" = "$was" ] && [ ! -e /etc/nginx/snippets/house-vpn-links.conf ] && grep -q '+.*include snippets/house-vpn-links.conf' "$BOX/out"; }
check "S1 --dry-run показывает и не меняет" s1

run
rc=$?
s2() { [ "$rc" = 0 ] && [ "$(grep -c 'include snippets/house-vpn-links.conf;' "$CONF")" = 2 ] && nginx -t 2>/dev/null && [ "$(stat -c %a "$CONF")" = 640 ] && [ -L /etc/nginx/sites-enabled/race-src ]; }
check "S2 обе ссылки поправлены, права файла прежние" s2
web sub.example.test /sub/secret-link-good -o /dev/null
web sub.example.test /s/secret-link-good -o /dev/null
sleep 0.3
s2b() { [ "$(code sub.example.test /sub/x-good)" = 200 ] && [ "$(code sub.example.test /s/x-good)" = 200 ] && [ "$(code sub.example.test /sub/x)" = 404 ] && ! grep -rq 'secret-link' "$BOX/log"; }
check "S2b ссылки работают и не пишутся в журналы" s2b
s2c() { [ "$(code main.example.test /sub/x)" = 418 ] && [ "$(web main.example.test /)" = '{"a": {"b": "}"' ] && [ "$(code sub.example.test /)" = 200 ] && [ "$(code main.example.test /nope)" = 404 ]; }
check "S2c чужие адреса и домены не затронуты" s2c
s2d() {
	local page
	page="$(web main.example.test /payment-return)"
	[[ "$page" == *"Вернитесь в Telegram"* && "$page" == *"https://t.me/example_bot"* && "$page" != *"Payment received"* ]] &&
		web main.example.test /payment-return -o /dev/null -D - | grep -qi '^content-type: text/html; charset=utf-8'
}
check "S2d страница после оплаты не обещает, что деньги получены" s2d

kill "$APP"
wait "$APP" 2>/dev/null
web sub.example.test /sub/secret-down -o /dev/null
sleep 0.3
s3() { ! grep -rq 'secret-down' "$BOX/log"; }
check "S3 сервис недоступен: ссылка не попадает и в журнал ошибок" s3
python3 -I "$BOX/app.py" &
APP=$!
for _ in $(seq 1 50); do curl -s -o /dev/null --noproxy '*' http://127.0.0.1:8084/ && break || sleep 0.1; done

s4() {
	local codes
	codes="$(seq 1 500 | xargs -P 50 -I{} curl -sk --noproxy '*' --resolve sub.example.test:443:127.0.0.1 -o /dev/null -w '%{http_code}\n' https://sub.example.test/sub/flood-good)"
	[ "$(grep -c 200 <<<"$codes")" -ge 200 ] && grep -q 429 <<<"$codes" && [ "$(code main.example.test /payment-return)" = 200 ]
}
check "S4 поток с одного адреса ограничен, первые 200 проходят" s4

now="$(sum)"
run
rc=$?
s5() { [ "$rc" = 0 ] && grep -q "менять нечего" "$BOX/out" && [ "$(sum)" = "$now" ] && [ "$(ls "$BOX/backups" | wc -l)" = 1 ]; }
check "S5 повторный запуск ничего не меняет" s5

# Зона с тем же именем уже занята: nginx изменения не примет.
put_site
printf 'limit_req_zone $binary_remote_addr zone=house_links:10m rate=1r/s;\nserver { listen 81; location / { limit_req zone=house_links; } }\n' >/etc/nginx/conf.d/a-other.conf
nginx -s reload
run
rc=$?
s6() { [ "$rc" = 1 ] && grep -q "всё возвращено на место" "$BOX/out" && [ "$(sum)" = "$was" ] && [ ! -e /etc/nginx/snippets/house-vpn-links.conf ] && [ ! -e /etc/nginx/conf.d/house-vpn-links.conf ] && nginx -t 2>/dev/null && [ "$(code sub.example.test /sub/x-good)" = 200 ]; }
check "S6 nginx не принял: прежние файлы на месте" s6
put_site
nginx -s reload

sed -i 's#location /sub/ {$#location /other/ {#; s#location /s/ {$#location /o/ {#' "$CONF"
changed="$(sum)"
run
rc=$?
s7() { [ "$rc" = 1 ] && grep -q "нет адресов /sub/ и /s/" "$BOX/out" && [ "$(sum)" = "$changed" ]; }
check "S7 файл устроен иначе: отказ без изменений" s7
put_site

env_file https://links.example.test/sub/
run
rc=$?
s8() { [ "$rc" = 1 ] && grep -q "не описан" "$BOX/out" && [ "$(sum)" = "$was" ]; }
check "S8 домена нет в nginx: отказ" s8

env_file https://sub.example.test/sub/
echo 'broken' >/etc/nginx/conf.d/broken.conf
run
rc=$?
s9() { [ "$rc" = 1 ] && grep -q "ещё до изменений" "$BOX/out" && [ "$(sum)" = "$was" ]; }
check "S9 nginx сломан до запуска: отказ" s9
rm /etc/nginx/conf.d/broken.conf

[ "$FAIL" = 0 ]
