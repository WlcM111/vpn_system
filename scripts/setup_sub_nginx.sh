#!/usr/bin/env bash
# Поправить nginx Центра там, где он отдаёт личные ссылки и страницу после оплаты.
#
#   scripts/setup_sub_nginx.sh [--env-file PATH]            # поправить
#   scripts/setup_sub_nginx.sh [--env-file PATH] --dry-run  # показать и ничего не менять
#
# Запуск на Центре от root. Повторный запуск безопасен.
#
# Что меняет — только в файле, где описан домен ссылок подписки:
#   1. Адреса /sub/… и /s/… больше не попадают в журналы nginx. Такой адрес и
#      есть доступ к VPN: кто прочитал журнал, тот им и пользуется.
#   2. С одного IP — не больше 20 обращений к ссылкам в секунду (запас — 200
#      подряд). Приложениям этого хватает с избытком, а засыпать сервис
#      запросами с одного адреса больше нельзя.
#   3. Страница /payment-return, куда ЮKassa возвращает человека, больше не
#      утверждает «Payment received»: возврат в браузер ещё не значит, что
#      деньги пришли.
#
# Перед изменением сохраняет копию файла, после — проверяет nginx -t и ответы
# всех доменов. Что-то не так — возвращает прежний файл.

set +x
set -Eeuo pipefail
umask 022

if [ -z "${BASH_VERSINFO:-}" ] || [ "${BASH_VERSINFO[0]}" -lt 4 ]; then
	printf '%s\n' "ОШИБКА: нужен bash 4 или новее." >&2
	exit 1
fi

readonly SCRIPT_NAME="setup_sub_nginx.sh"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
ENV_FILE="$REPO_ROOT/.env"
NGINX_DIR="${HV_NGINX_DIR:-/etc/nginx}"
BACKUP_ROOT="${HV_BACKUP_ROOT:-/root/house-vpn-backups}"
HTTPS_PORT="${HV_HTTPS_PORT:-443}"
ACCESS_LOG="${HV_ACCESS_LOG:-/var/log/nginx/access.log}"
ZONE_FILE="$NGINX_DIR/conf.d/house-vpn-links.conf"
SNIPPET="$NGINX_DIR/snippets/house-vpn-links.conf"
DRY_RUN=0

say() { printf '%s\n' "$*" >&2; }
die() {
	say ""
	say "ОШИБКА: $*"
	exit 1
}
usage() { say "Использование: $SCRIPT_NAME [--env-file PATH] [--dry-run]"; }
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
	--dry-run)
		DRY_RUN=1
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
for tool in nginx curl python3; do
	command -v "$tool" >/dev/null 2>&1 || die "нужен $tool"
done
[ -f "$ENV_FILE" ] || die "нет $ENV_FILE (укажите --env-file)"

env_value() { # ключ → значение без кавычек; последнее вхождение, как у Compose
	sed -nE "s/^[[:space:]]*(export[[:space:]]+)?$1[[:space:]]*=[[:space:]]*//p" "$ENV_FILE" | tail -n 1 |
		sed -E "s/^'([^']*)'.*/\1/; s/^\"([^\"]*)\".*/\1/; s/[[:space:]]+#.*$//; s/[[:space:]]+$//"
}
SUB_URL="$(env_value SUBSCRIPTION_PUBLIC_BASE_URL)"
[[ "$SUB_URL" =~ ^https://([a-z0-9]([a-z0-9.-]*[a-z0-9])?)(/|$) ]] ||
	die "в $ENV_FILE нет SUBSCRIPTION_PUBLIC_BASE_URL вида https://sub.example.com/sub/"
DOMAIN="${BASH_REMATCH[1]}"
BOT="$(env_value WEB_BOT_USERNAME)"
[[ "$BOT" =~ ^[A-Za-z0-9_]{5,32}$ ]] || BOT=""

nginx -t >/dev/null 2>&1 || die "nginx -t не проходит ещё до изменений — сначала исправьте конфигурацию: nginx -t"
CONF="$(grep -RlE "server_name[^;]*[[:space:]]${DOMAIN//./\\.}[[:space:];]" "$NGINX_DIR/sites-enabled" "$NGINX_DIR/conf.d" 2>/dev/null || true)"
[ -n "$CONF" ] || die "домен $DOMAIN не описан в $NGINX_DIR/sites-enabled"
[ "$(printf '%s\n' "$CONF" | wc -l)" -eq 1 ] || die "домен $DOMAIN описан в нескольких файлах: $(printf '%s' "$CONF" | tr '\n' ' ')"
CONF="$(readlink -f -- "$CONF")"

NEW="$(mktemp)"
trap 'rm -f -- "$NEW"' EXIT
# Разбирает файл по скобкам и вставляет в адреса ссылок одну строку include.
DOMAIN="$DOMAIN" BOT="$BOT" python3 -I - "$CONF" >"$NEW" <<'PY' || die "файл $CONF устроен иначе, чем ожидалось — не изменён"
import os, re, sys

text = open(sys.argv[1], encoding="utf-8").read()
domain, bot = os.environ["DOMAIN"], os.environ["BOT"]
include = "include snippets/house-vpn-links.conf;"


def block_end(start):
    """Позиция после скобки, закрывающей блок, который открывается в start."""
    depth, i, quote = 0, start, ""
    while i < len(text):
        c = text[i]
        if quote:
            if c == "\\":
                i += 1
            elif c == quote:
                quote = ""
        elif c in "'\"":
            quote = c
        elif c == "#":
            i = text.find("\n", i)
            if i < 0:
                break
        elif c == "{":
            depth += 1
        elif c == "}":
            depth -= 1
            if depth == 0:
                return i + 1
        i += 1
    sys.exit("скобки не сходятся")


edits, found = [], 0
for m in re.finditer(r"^[ \t]*server\s*\{", text, re.M):
    body = text[m.end():block_end(m.end() - 1)]
    names = re.search(r"^\s*server_name\s+([^;]+);", body, re.M)
    if not names or domain not in names.group(1).split() or not re.search(r"^\s*listen\s+[^;]*ssl", body, re.M):
        continue
    for loc in re.finditer(r"^([ \t]*)location\s+(\^~\s+)?/(sub|s)/\s*\{[ \t]*\n", body, re.M):
        found += 1
        at = m.end() + loc.end()
        if include not in text[at:block_end(m.end() + loc.start() + loc.group(0).rindex("{"))]:
            edits.append((at, at, loc.group(1) + "    " + include + "\n"))
if not found:
    sys.exit("в описании %s нет адресов /sub/ и /s/" % domain)

link = ""
if bot:
    link = '<p style="margin:16px 0 0"><a style="color:#4a1fd0" href="https://t.me/%s">Открыть бота</a></p>' % bot
page = (
    '<!doctype html><html lang="ru"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">'
    '<title>Вернитесь в Telegram</title><body style="box-sizing:border-box;margin:0;min-height:100vh;display:grid;'
    'place-content:center;padding:16px;background:#211247;color:#1a0f36;font:20px/1.5 system-ui,sans-serif">'
    '<main style="max-width:420px;padding:32px;border-radius:32px;background:#f1ebff">'
    '<h1 style="margin:0 0 8px;font-size:32px;line-height:1.15">Вернитесь в Telegram</h1>'
    '<p style="margin:0">Если оплата прошла, бот сам пришлёт сообщение и откроет доступ. Обычно это занимает меньше минуты.</p>'
    + link + "</main></body></html>"
)
for m in re.finditer(r'location = /payment-return \{ default_type text/plain; return 200 "Payment received[^"]*"; \}', text):
    edits.append((m.start(), m.end(), 'location = /payment-return { default_type "text/html; charset=utf-8"; return 200 \'%s\'; }' % page))

for start, end, new in sorted(edits, reverse=True):
    text = text[:start] + new + text[end:]
sys.stdout.write(text)
PY

zone='# Ссылки подписки House VPN: предел обращений с одного адреса (scripts/setup_sub_nginx.sh).
limit_req_zone $binary_remote_addr zone=house_links:10m rate=20r/s;'
snippet='# Адрес здесь — личная ссылка человека: в журналы он не пишется
# (scripts/setup_sub_nginx.sh).
access_log off;
error_log /var/log/nginx/error.log crit;
limit_req zone=house_links burst=200 nodelay;
limit_req_status 429;'
same() { [ -f "$1" ] && [ "$(cat -- "$1")" = "$2" ]; }
if cmp -s -- "$NEW" "$CONF" && same "$ZONE_FILE" "$zone" && same "$SNIPPET" "$snippet"; then
	say "✓ $CONF уже поправлен — менять нечего"
	exit 0
fi
say "Изменения в $CONF:"
diff -U1 -- "$CONF" "$NEW" | tail -n +3 | cut -c1-140 >&2 || true
if [ "$DRY_RUN" = 1 ]; then
	say ""
	say "Режим --dry-run: ничего не изменено."
	exit 0
fi

reload_nginx() {
	if command -v systemctl >/dev/null 2>&1 && systemctl is-active --quiet nginx 2>/dev/null; then
		systemctl reload nginx
	else
		nginx -s reload
	fi
}
code_of() { # домен путь → код ответа с этого же сервера
	curl -sk --noproxy '*' -m 15 -o /dev/null -w '%{http_code}' --resolve "$1:$HTTPS_PORT:127.0.0.1" "https://$1:$HTTPS_PORT$2" 2>/dev/null || true
}
answers() { # «домен код» для главной страницы каждого домена и для чужой ссылки
	nginx -T 2>/dev/null | sed -nE 's/^[[:space:]]*server_name[[:space:]]+([^;]+);.*/\1/p' | tr ' ' '\n' |
		grep -E '^[a-z0-9.-]+\.[a-z]+$' | sort -u | while IFS= read -r name; do printf '%s %s\n' "$name" "$(code_of "$name" /)"; done
	printf 'ссылки %s %s\n' "$(code_of "$DOMAIN" "/sub/$PROBE")" "$(code_of "$DOMAIN" "/s/$PROBE")"
}
PROBE="check-$(date +%s)-$$"
before="$(answers)"

BACKUP="$BACKUP_ROOT/nginx-links-$(date +%Y%m%d-%H%M%S)"
mkdir -p -- "$BACKUP" "$NGINX_DIR/snippets" "$NGINX_DIR/conf.d"
chmod 700 -- "$BACKUP_ROOT" "$BACKUP"
cp -p -- "$CONF" "$BACKUP/site.conf"
for f in "$ZONE_FILE" "$SNIPPET"; do
	if [ -f "$f" ]; then cp -p -- "$f" "$BACKUP/$(basename -- "$(dirname -- "$f")").conf"; fi
done
restore() {
	cp -p -- "$BACKUP/site.conf" "$CONF"
	if [ -f "$BACKUP/conf.d.conf" ]; then cp -p -- "$BACKUP/conf.d.conf" "$ZONE_FILE"; else rm -f -- "$ZONE_FILE"; fi
	if [ -f "$BACKUP/snippets.conf" ]; then cp -p -- "$BACKUP/snippets.conf" "$SNIPPET"; else rm -f -- "$SNIPPET"; fi
}

printf '%s\n' "$zone" >"$ZONE_FILE"
printf '%s\n' "$snippet" >"$SNIPPET"
# Содержимое — в тот же файл: права и владелец остаются прежними.
cat -- "$NEW" >"$CONF"
if ! log="$(nginx -t 2>&1)"; then
	restore
	say "$log"
	die "nginx не принял изменения — всё возвращено на место"
fi
reload_nginx
sleep 1

PROBE="$PROBE-after"
after="$(answers)"
if [ "$before" != "$after" ]; then
	restore
	reload_nginx
	say "было:  $(printf '%s' "$before" | tr '\n' ',')"
	say "стало: $(printf '%s' "$after" | tr '\n' ',')"
	die "ответы доменов изменились — прежние файлы возвращены"
fi
if grep -qsF -- "$PROBE" "$ACCESS_LOG" "${ACCESS_LOG%/*}/error.log"; then
	die "пробная ссылка всё ещё попала в журнал. Копия прежнего файла: $BACKUP/site.conf"
fi
say ""
say "✓ домены отвечают как раньше, личные ссылки в журналы не пишутся. Копия прежнего файла: $BACKUP/site.conf"
if grep -qsE '"(GET|HEAD) /(sub|s)/' "$ACCESS_LOG"; then
	say "  В старом журнале $ACCESS_LOG ссылки ещё есть: он удалится по обычной ротации."
fi
