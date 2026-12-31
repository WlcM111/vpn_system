#!/usr/bin/env bash
# Открыть сайт House VPN на Центре: файл сайта в nginx и сертификат.
#
#   scripts/setup_web_nginx.sh [--env-file PATH]           # поставить или обновить
#   scripts/setup_web_nginx.sh [--env-file PATH] --remove  # убрать сайт из nginx
#
# Запуск на Центре от root, после scripts/setup_web_env.sh и до
# scripts/center_rollout.sh: новый бот сразу даёт кнопки на сайт, и адрес должен
# открываться к этому моменту. Пока сайта нет, посетители видят страницу «Сайт
# обновляется». Повторный запуск безопасен.
#
# Что делает:
#   1. Берёт домен из WEB_PUBLIC_URL и сверяет его адрес с адресом
#      PUBLIC_DOMAIN: сертификат выпустится, только если домен ведёт сюда.
#   2. Ставит отдельный файл sites-available/house-web. Файлы остальных доменов
#      не открывает на запись. Если домен уже описан в другом файле — отказ.
#   3. Нет действующего сертификата — выпускает его через certbot (webroot
#      /var/www/html), как у остальных доменов сервера. Продлевает его штатный
#      таймер certbot и перезагружает nginx.
#   4. nginx -t перед каждой перезагрузкой. Проверка не прошла — прежние файлы
#      возвращаются на место.
#   5. Проверяет, что сайт отвечает, а остальные домены отвечают так же, как до
#      запуска.
#
# --remove убирает файл сайта (копия остаётся в каталоге резервных копий),
# сертификат и контейнер не трогает.

set +x
set -Eeuo pipefail
umask 022

if [ -z "${BASH_VERSINFO:-}" ] || [ "${BASH_VERSINFO[0]}" -lt 4 ]; then
	printf '%s\n' "ОШИБКА: нужен bash 4 или новее." >&2
	exit 1
fi

readonly SCRIPT_NAME="setup_web_nginx.sh"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
TEMPLATE="$REPO_ROOT/deploy/nginx/house-web.conf.template"
ENV_FILE="$REPO_ROOT/.env"
NGINX_DIR="${HV_NGINX_DIR:-/etc/nginx}"
LE_DIR="${HV_LE_DIR:-/etc/letsencrypt}"
WEBROOT="${HV_WEBROOT:-/var/www/html}"
BACKUP_ROOT="${HV_BACKUP_ROOT:-/root/house-vpn-backups}"
UPSTREAM="${HV_WEB_UPSTREAM:-127.0.0.1:8088}"
HTTPS_PORT="${HV_HTTPS_PORT:-443}"
SITE="$NGINX_DIR/sites-available/house-web"
LINK="$NGINX_DIR/sites-enabled/house-web"
HTTPS_MARK="# --- HTTPS: включается после выпуска сертификата ---"
REMOVE=0

say() { printf '%s\n' "$*" >&2; }
step() { printf '\n════ %s\n' "$*" >&2; }
die() {
	say ""
	say "ОШИБКА: $*"
	exit 1
}
usage() { say "Использование: $SCRIPT_NAME [--env-file PATH] [--remove]"; }
trap 'say ""; say "Прервано."; exit 130' INT TERM HUP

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
	--remove)
		REMOVE=1
		shift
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

[ "$(id -u)" = 0 ] || die "запустите от root"
for tool in nginx openssl curl; do
	command -v "$tool" >/dev/null 2>&1 || die "нужен $tool"
done
[ -f "$TEMPLATE" ] || die "нет $TEMPLATE"
[ -f "$ENV_FILE" ] || die "нет $ENV_FILE (укажите --env-file)"
[ -d "$NGINX_DIR/sites-available" ] && [ -d "$NGINX_DIR/sites-enabled" ] || die "в $NGINX_DIR нет sites-available и sites-enabled"

env_value() { # ключ → значение без кавычек; последнее вхождение, как у Compose
	sed -nE "s/^[[:space:]]*(export[[:space:]]+)?$1[[:space:]]*=[[:space:]]*//p" "$ENV_FILE" | tail -n 1 |
		sed -E "s/^'([^']*)'.*/\1/; s/^\"([^\"]*)\".*/\1/; s/[[:space:]]+#.*$//; s/[[:space:]]+$//"
}
SITE_URL="$(env_value WEB_PUBLIC_URL)"
[[ "$SITE_URL" =~ ^https://([a-z0-9]([a-z0-9.-]*[a-z0-9])?)$ ]] ||
	die "в $ENV_FILE нет WEB_PUBLIC_URL вида https://house.race-src.com. Сначала: bash $SCRIPT_DIR/setup_web_env.sh"
DOMAIN="${BASH_REMATCH[1]}"
MAIN_DOMAIN="$(env_value PUBLIC_DOMAIN)"

reload_nginx() {
	if command -v systemctl >/dev/null 2>&1 && systemctl is-active --quiet nginx 2>/dev/null; then
		systemctl reload nginx
	else
		nginx -s reload
	fi
}

# Как отвечают остальные домены этого nginx: «домен код» по строке на домен.
other_domains() {
	nginx -T 2>/dev/null | sed -nE 's/^[[:space:]]*server_name[[:space:]]+([^;]+);.*/\1/p' | tr ' ' '\n' |
		grep -E '^[a-z0-9.-]+\.[a-z]+$' | grep -vxF "$DOMAIN" | sort -u |
		while IFS= read -r name; do
			printf '%s %s\n' "$name" "$(curl -sk --noproxy '*' -m 10 -o /dev/null -w '%{http_code}' \
				--resolve "$name:$HTTPS_PORT:127.0.0.1" "https://$name:$HTTPS_PORT/" 2>/dev/null || true)"
		done
}

STAMP="$(date +%Y%m%d-%H%M%S)"
BACKUP="$BACKUP_ROOT/nginx-web-$STAMP"
HAD_SITE=0
HAD_LINK=0
[ -e "$SITE" ] && HAD_SITE=1
{ [ -L "$LINK" ] || [ -e "$LINK" ]; } && HAD_LINK=1
backup_site() {
	[ "$HAD_SITE" = 1 ] || return 0
	mkdir -p -- "$BACKUP"
	chmod 700 -- "$BACKUP_ROOT" "$BACKUP"
	cp -p -- "$SITE" "$BACKUP/house-web"
}
restore_site() {
	if [ "$HAD_SITE" = 1 ]; then cp -p -- "$BACKUP/house-web" "$SITE"; else rm -f -- "$SITE"; fi
	[ "$HAD_LINK" = 1 ] || rm -f -- "$LINK"
}

nginx -t >/dev/null 2>&1 || die "nginx -t не проходит ещё до изменений — сначала исправьте конфигурацию: nginx -t"

if [ "$REMOVE" = 1 ]; then
	if [ "$HAD_SITE" = 0 ] && [ "$HAD_LINK" = 0 ]; then
		say "Сайта $DOMAIN в nginx нет — менять нечего."
		exit 0
	fi
	backup_site
	rm -f -- "$LINK" "$SITE"
	if ! nginx -t >/dev/null 2>&1; then
		restore_site
		[ "$HAD_LINK" = 1 ] && ln -sfn "$SITE" "$LINK"
		die "без файла сайта nginx -t не проходит — всё возвращено на место"
	fi
	reload_nginx
	say "Сайт $DOMAIN убран из nginx. Копия файла: $BACKUP/house-web. Вернуть: bash $SCRIPT_DIR/$SCRIPT_NAME"
	exit 0
fi

# ---------------------------------------------------------------------------
step "1/4 Домен $DOMAIN"
# ---------------------------------------------------------------------------
# Домена может не быть в DNS — это не ошибка скрипта, а повод предупредить.
addresses() { (getent ahostsv4 "$1" 2>/dev/null || true) | awk '{ print $1 }' | sort -u | tr '\n' ' '; }
site_ip="$(addresses "$DOMAIN")"
main_ip="$(addresses "${MAIN_DOMAIN:-$DOMAIN}")"
if [ -z "$site_ip" ]; then
	say "  ! домен $DOMAIN не находится в DNS: сертификат для него не выпустится"
elif [ "$site_ip" != "$main_ip" ]; then
	say "  ! $DOMAIN ведёт на ${site_ip% }, а $MAIN_DOMAIN — на ${main_ip% }. Если это не один сервер, исправьте A-запись."
else
	say "  ✓ $DOMAIN ведёт на тот же адрес, что и $MAIN_DOMAIN: ${site_ip% }"
fi
if getent ahostsv6 "$DOMAIN" 2>/dev/null | awk '{ print $1 }' | grep -v '^::ffff:' | grep -q ':'; then
	say "  ! у $DOMAIN есть IPv6-адрес, а сайты этого сервера слушают только IPv4: уберите AAAA-запись, иначе у части людей сайт не откроется"
fi

taken="$(grep -RlE "server_name[^;]*[[:space:]]${DOMAIN//./\\.}[[:space:];]" "$NGINX_DIR/sites-enabled" "$NGINX_DIR/conf.d" 2>/dev/null | grep -vxF "$LINK" || true)"
[ -z "$taken" ] || die "домен $DOMAIN уже описан в $taken — уберите его оттуда и запустите скрипт снова"
before="$(other_domains)"

# ---------------------------------------------------------------------------
step "2/4 Файл сайта"
# ---------------------------------------------------------------------------
render() { # http — только порт 80; full — вместе с HTTPS
	sed -e "s/__DOMAIN__/$DOMAIN/g" -e "s/__UPSTREAM__/$UPSTREAM/g" "$TEMPLATE" |
		if [ "$1" = http ]; then awk -v mark="$HTTPS_MARK" '$0 == mark { exit } { print }'; else cat; fi
}
backup_site
install_site() { # http|full
	local log
	render "$1" >"$SITE.new"
	chmod 644 -- "$SITE.new"
	mv -f -- "$SITE.new" "$SITE"
	ln -sfn "$SITE" "$LINK"
	if ! log="$(nginx -t 2>&1)"; then
		restore_site
		say "$log"
		nginx -t >/dev/null 2>&1 || die "nginx -t не проходит и после возврата файлов — проверьте конфигурацию"
		die "nginx не принял файл сайта — всё возвращено на место, остальные домены не затронуты"
	fi
	reload_nginx
}
CERT="$LE_DIR/live/$DOMAIN/fullchain.pem"
# Сутки запаса: сертификат, который вот-вот истечёт, выпускается заново.
have_cert() { [ -s "$CERT" ] && openssl x509 -in "$CERT" -noout -checkend 86400 >/dev/null 2>&1; }

if have_cert; then
	say "  сертификат уже есть, действует до $(openssl x509 -in "$CERT" -noout -enddate | cut -d= -f2)"
else
	# ---------------------------------------------------------------------------
	step "3/4 Сертификат"
	# ---------------------------------------------------------------------------
	command -v certbot >/dev/null 2>&1 || die "нужен certbot: apt-get install -y certbot"
	install_site http
	mkdir -p -- "$WEBROOT"
	args=(certonly --webroot -w "$WEBROOT" -d "$DOMAIN" --deploy-hook "systemctl reload nginx")
	# Учётная запись Let's Encrypt на сервере уже есть — берём ту же, что у
	# основного домена. Если её нет, certbot сам спросит почту и согласие с
	# условиями: за владельца скрипт их не принимает.
	account="$(sed -n 's/^account = //p' "$LE_DIR/renewal/$MAIN_DOMAIN.conf" 2>/dev/null | head -n 1 || true)"
	if [ -n "$account" ]; then args+=(--account "$account" --non-interactive); fi
	if ! certbot "${args[@]}"; then
		restore_site
		reload_nginx
		die "сертификат не выпущен (причина выше). Сайт из nginx убран, остальные домены не затронуты. Проверьте, что $DOMAIN ведёт на этот сервер и порт 80 открыт, и запустите скрипт снова."
	fi
	have_cert || die "certbot завершился успешно, но $CERT не найден"
	say "  ✓ сертификат выпущен, действует до $(openssl x509 -in "$CERT" -noout -enddate | cut -d= -f2)"
fi
install_site full
say "  ✓ $SITE"

# ---------------------------------------------------------------------------
step "4/4 Проверка"
# ---------------------------------------------------------------------------
code=""
for _ in $(seq 1 10); do
	code="$(curl -s --noproxy '*' -m 10 -o /dev/null -w '%{http_code}' ${HV_CURL_INSECURE:+-k} \
		--resolve "$DOMAIN:$HTTPS_PORT:127.0.0.1" "https://$DOMAIN:$HTTPS_PORT/" 2>/dev/null || true)"
	[ "$code" = 200 ] && break
	sleep 1
done
case "$code" in
200) say "  ✓ $SITE_URL отвечает 200" ;;
503)
	if docker inspect vpn-platform-web-gateway >/dev/null 2>&1; then
		say "  ! nginx работает, но контейнер сайта не отвечает: docker logs --tail 40 vpn-platform-web-gateway"
	else
		say "  ✓ адрес и сертификат готовы. Сайт ещё не запущен: дальше bash $SCRIPT_DIR/center_rollout.sh"
	fi
	;;
*) die "$SITE_URL отвечает «${code:-нет ответа}». Журналы: /var/log/nginx/error.log, docker logs vpn-platform-web-gateway" ;;
esac
after="$(other_domains)"
if [ "$before" = "$after" ]; then
	say "  ✓ остальные домены отвечают так же, как до запуска: $(printf '%s' "$after" | tr '\n' ',' | sed 's/,/, /g')"
else
	say "  ! ответы остальных доменов изменились."
	say "    было:  $(printf '%s' "$before" | tr '\n' ',' | sed 's/,/, /g')"
	say "    стало: $(printf '%s' "$after" | tr '\n' ',' | sed 's/,/, /g')"
	say "    убрать сайт: bash $SCRIPT_DIR/$SCRIPT_NAME --remove"
	exit 1
fi
say ""
say "Готово: $SITE_URL"
