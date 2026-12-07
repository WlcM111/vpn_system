#!/usr/bin/env bash
# Снять раздачу геофайлов с Центра (geo.race-src.com).
#
#   scripts/remove_geo_distribution.sh [--domain geo.race-src.com] [--dry-run]
#
# Запуск на Центре от root. Клиенты получают геофайлы по стандартным адресам
# (deploy/routing/routing-manifest.json больше не ссылается на зеркало),
# поэтому зеркало на Центре не нужно.
#
# Что делает:
#   1. nginx: снимает файлы сайта, у которого все server_name — домен зеркала
#      (sites-enabled/geo и sites-available/geo). Если домен обслуживается в
#      одном файле с другими сайтами — отказ без изменений. После правки —
#      nginx -t и reload; при ошибке проверки файлы возвращаются на место.
#   2. Сертификат Let's Encrypt этого домена (certbot delete). Сертификат,
#      выписанный на несколько доменов, не трогается.
#   3. Сами геофайлы — каталог /var/www/geo (location /geo/ сайта зеркала),
#      если на него больше не ссылается ни один конфиг nginx.
#   4. Задания, которые обновляли зеркало: юниты systemd, задания cron и
#      скрипты в /usr/local/{bin,sbin}, где упоминается домен зеркала,
#      /var/www/geo, geoip.dat или geosite.dat (двоичные файлы не
#      рассматриваются). Юниты и таймеры выключаются.
#   5. Проверяет результат.
#
# Копии снятых конфигов, юнитов и скриптов — в /root/house-vpn-backups/geo-*/.
# Не трогает: другие сайты и их сертификаты, /var/www/html (ACME других
# доменов), DNS-записи.

set +x
set -Eeuo pipefail
umask 077

if [ -z "${BASH_VERSINFO:-}" ] || [ "${BASH_VERSINFO[0]}" -lt 4 ]; then
	printf '%s\n' "ОШИБКА: нужен bash 4 или новее." >&2
	exit 1
fi

readonly SCRIPT_NAME="remove_geo_distribution.sh"
DOMAIN="geo.race-src.com"
DRY_RUN=0
NGINX_DIR="${HV_NGINX_DIR:-/etc/nginx}"
WWW_GEO_DIR="${HV_WWW_GEO_DIR:-/var/www/geo}"
LE_DIR="${HV_LE_DIR:-/etc/letsencrypt}"
SYSTEMD_DIR="${HV_SYSTEMD_DIR:-/etc/systemd/system}"
CRON_ROOT="${HV_CRON_ROOT:-/etc}"
SPOOL_DIR="${HV_SPOOL_DIR:-/var/spool/cron/crontabs}"
LOCAL_DIR="${HV_LOCAL_DIR:-/usr/local}"
BACKUP_ROOT="${HV_BACKUP_ROOT:-/root/house-vpn-backups}"

say() { printf '%s\n' "$*" >&2; }
die() {
	say "ОШИБКА: $*"
	exit 1
}
usage() {
	say "Использование: $SCRIPT_NAME [--domain ДОМЕН] [--dry-run]"
}

while [ "$#" -gt 0 ]; do
	case "$1" in
	--domain)
		[ "$#" -ge 2 ] || { usage; exit 2; }
		DOMAIN="$2"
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

[[ "$DOMAIN" =~ ^[a-z0-9]([a-z0-9-]*[a-z0-9])?(\.[a-z0-9]([a-z0-9-]*[a-z0-9])?)+$ ]] || die "--domain: неверное имя"
[ "$(id -u)" = 0 ] || die "запустите от root"
command -v nginx >/dev/null 2>&1 || die "нет nginx"

STAMP="$(date +%Y%m%d-%H%M%S)"
BACKUP_DIR="$BACKUP_ROOT/geo-$STAMP"
DOMAIN_RE="${DOMAIN//./\\.}"
PATTERN="($DOMAIN_RE|${WWW_GEO_DIR//./\\.}|geoip\\.dat|geosite\\.dat)"

act() { # описание команда... — выполнить (или только показать при --dry-run)
	local what="$1"
	shift
	if [ "$DRY_RUN" = 1 ]; then
		say "  [--dry-run] $what"
		return 0
	fi
	"$@"
	say "  $what"
}
backup() { # путь → копия в каталог резервных копий (с сохранением пути)
	[ "$DRY_RUN" = 1 ] && return 0
	local src="$1" dst
	dst="$BACKUP_DIR$(dirname -- "$src")"
	mkdir -p -- "$dst"
	chmod 700 -- "$BACKUP_ROOT"
	cp -a -- "$src" "$dst/"
}

server_names() { # файл → все значения server_name по одному в строке
	awk '
		/^[[:space:]]*server_name[[:space:]]/ {
			line = $0
			sub(/^[[:space:]]*server_name[[:space:]]+/, "", line)
			sub(/;.*/, "", line)
			n = split(line, a, /[[:space:]]+/)
			for (i = 1; i <= n; i++) if (a[i] != "") print a[i]
		}' "$1"
}

# ---------------------------------------------------------------------------
# 1. Сайт зеркала в nginx.
# ---------------------------------------------------------------------------

say "════ nginx: сайт $DOMAIN"
declare -a SITE_FILES=()
declare -A SEEN=()
for f in "$NGINX_DIR"/sites-enabled/* "$NGINX_DIR"/sites-available/* "$NGINX_DIR"/conf.d/*.conf; do
	[ -e "$f" ] || [ -L "$f" ] || continue
	target="$f"
	[ -L "$f" ] && target="$(readlink -f -- "$f" 2>/dev/null || true)"
	[ -n "$target" ] && [ -f "$target" ] || continue
	names="$(server_names "$target")"
	grep -qxF "$DOMAIN" <<<"$names" || continue
	if grep -qvxF "$DOMAIN" <<<"$names"; then
		die "$target обслуживает $DOMAIN вместе с другими доменами ($(tr '\n' ' ' <<<"$names")) — правка вручную, ничего не изменено"
	fi
	if [ -z "${SEEN[$f]:-}" ]; then
		SITE_FILES+=("$f")
		SEEN[$f]=1
	fi
	if [ "$target" != "$f" ] && [ -z "${SEEN[$target]:-}" ]; then
		SITE_FILES+=("$target")
		SEEN[$target]=1
	fi
done

if [ "${#SITE_FILES[@]}" -eq 0 ]; then
	say "  сайта $DOMAIN в nginx нет"
else
	for f in "${SITE_FILES[@]}"; do
		backup "$f"
		act "снят $f" rm -f -- "$f"
	done
	if [ "$DRY_RUN" = 0 ]; then
		if ! nginx -t >/dev/null 2>&1; then
			say "  nginx -t не прошёл — возвращаю файлы:"
			nginx -t 2>&1 | sed 's/^/    /' >&2 || true
			for f in "${SITE_FILES[@]}"; do
				cp -a -- "$BACKUP_DIR$f" "$f"
			done
			nginx -t >/dev/null 2>&1 || die "nginx -t не проходит и после возврата файлов — проверьте конфигурацию"
			die "конфигурация nginx без сайта зеркала не проходит проверку — ничего не изменено"
		fi
		if command -v systemctl >/dev/null 2>&1 && systemctl is-active --quiet nginx; then
			systemctl reload nginx
		else
			nginx -s reload
		fi
		say "  nginx перечитал конфигурацию"
	fi
fi

# ---------------------------------------------------------------------------
# 2. Сертификат домена зеркала.
# ---------------------------------------------------------------------------

say "════ Сертификат $DOMAIN"
if command -v certbot >/dev/null 2>&1; then
	declare -a CERTS=()
	cur_name=""
	while IFS= read -r line; do
		case "$line" in
		*"Certificate Name:"*) cur_name="$(awk -F': ' '{print $2}' <<<"$line" | tr -d '[:space:]')" ;;
		*"Domains:"*)
			doms="$(awk -F': ' '{print $2}' <<<"$line")"
			# shellcheck disable=SC2086 # список доменов разбивается по пробелам намеренно
			set -- $doms
			if [ "$#" -eq 1 ] && [ "$1" = "$DOMAIN" ]; then
				CERTS+=("$cur_name")
			elif printf '%s\n' "$@" | grep -qxF "$DOMAIN"; then
				say "  ВНИМАНИЕ: $DOMAIN входит в сертификат $cur_name вместе с другими доменами ($doms) — он не удаляется"
			fi
			;;
		esac
	done < <(certbot certificates 2>/dev/null || true)
	if [ "${#CERTS[@]}" -eq 0 ]; then
		say "  сертификата только для $DOMAIN нет"
	fi
	for c in "${CERTS[@]}"; do
		act "удалён сертификат $c" certbot delete --cert-name "$c" --non-interactive --quiet
	done
else
	say "  certbot не установлен — пропуск"
fi

# ---------------------------------------------------------------------------
# 3. Геофайлы.
# ---------------------------------------------------------------------------

say "════ Геофайлы $WWW_GEO_DIR"
if [ -e "$WWW_GEO_DIR" ]; then
	if grep -rqsF -- "$WWW_GEO_DIR" "$NGINX_DIR" 2>/dev/null ||
		{ [ "$DRY_RUN" = 0 ] && nginx -T 2>/dev/null | grep -qE 'location[[:space:]]+/geo/'; }; then
		say "  на $WWW_GEO_DIR ещё ссылается конфигурация nginx — каталог оставлен"
	else
		size="$(du -sh -- "$WWW_GEO_DIR" 2>/dev/null | awk '{print $1}')"
		act "удалён $WWW_GEO_DIR (${size:-?})" rm -rf -- "$WWW_GEO_DIR"
	fi
else
	say "  каталога нет"
fi

# ---------------------------------------------------------------------------
# 4. Задания, обновлявшие зеркало.
# ---------------------------------------------------------------------------

say "════ Задания обновления геофайлов"
found_jobs=0

# Скрипты, которые пишут или скачивают геофайлы. Юниты и задания cron, которые
# их вызывают, сами геофайлы могут не упоминать — их ищем по пути скрипта.
declare -a GEO_SCRIPTS=()
for d in "$LOCAL_DIR/bin" "$LOCAL_DIR/sbin"; do
	[ -d "$d" ] || continue
	for f in "$d"/*; do
		[ -f "$f" ] && [ ! -L "$f" ] || continue
		grep -qIE -- "$PATTERN" "$f" && GEO_SCRIPTS+=("$f")
	done
done
JOB_PATTERN="$PATTERN"
for f in "${GEO_SCRIPTS[@]}"; do
	JOB_PATTERN="${JOB_PATTERN%)}|$(printf '%s' "$f" | sed 's/[][\\.*^$+?(){}|]/\\&/g'))"
done

declare -A UNITS=()
for f in "$SYSTEMD_DIR"/*.service "$SYSTEMD_DIR"/*.timer; do
	[ -f "$f" ] && [ ! -L "$f" ] || continue
	grep -qIE -- "$JOB_PATTERN" "$f" || continue
	UNITS[$(basename -- "$f")]="$f"
	base="$(basename -- "$f")"
	base="${base%.*}"
	for twin in "$SYSTEMD_DIR/$base.timer" "$SYSTEMD_DIR/$base.service"; do
		[ -f "$twin" ] && UNITS[$(basename -- "$twin")]="$twin"
	done
done
for unit in "${!UNITS[@]}"; do
	found_jobs=1
	f="${UNITS[$unit]}"
	backup "$f"
	if [ "$DRY_RUN" = 0 ]; then
		systemctl disable --now "$unit" >/dev/null 2>&1 || true
	fi
	act "снят юнит $unit" rm -f -- "$f"
done
if [ "${#UNITS[@]}" -gt 0 ] && [ "$DRY_RUN" = 0 ]; then
	systemctl daemon-reload >/dev/null 2>&1 || true
fi

for d in cron.d cron.hourly cron.daily cron.weekly cron.monthly; do
	for f in "$CRON_ROOT/$d"/*; do
		[ -f "$f" ] || continue
		grep -qIE -- "$JOB_PATTERN" "$f" || continue
		found_jobs=1
		backup "$f"
		act "снято задание $f" rm -f -- "$f"
	done
done

drop_crontab_lines() { # файл — убрать строки заданий геофайлов, права и владелец прежние
	local file="$1" tmp
	tmp="$(mktemp "$(dirname -- "$file")/.crontab.XXXXXX")"
	grep -vE -- "$JOB_PATTERN" "$file" >"$tmp" || true
	chmod --reference="$file" -- "$tmp"
	chown --reference="$file" -- "$tmp"
	mv -f -- "$tmp" "$file"
}
if [ -f "$CRON_ROOT/crontab" ] && grep -qIE -- "$JOB_PATTERN" "$CRON_ROOT/crontab"; then
	found_jobs=1
	backup "$CRON_ROOT/crontab"
	act "из $CRON_ROOT/crontab убраны строки обновления геофайлов" drop_crontab_lines "$CRON_ROOT/crontab"
fi

if [ -d "$SPOOL_DIR" ]; then
	for f in "$SPOOL_DIR"/*; do
		[ -f "$f" ] || continue
		grep -qIE -- "$JOB_PATTERN" "$f" || continue
		found_jobs=1
		user="$(basename -- "$f")"
		backup "$f"
		if command -v crontab >/dev/null 2>&1; then
			# Через crontab(1): cron перечитывает таблицу сам.
			if [ "$DRY_RUN" = 0 ]; then
				{ crontab -u "$user" -l 2>/dev/null || true; } | { grep -vE -- "$JOB_PATTERN" || true; } | crontab -u "$user" -
			fi
			if [ "$DRY_RUN" = 1 ]; then
				say "  [--dry-run] из crontab пользователя $user убраны строки обновления геофайлов"
			else
				say "  из crontab пользователя $user убраны строки обновления геофайлов"
			fi
		else
			act "из crontab пользователя $user убраны строки обновления геофайлов" drop_crontab_lines "$f"
		fi
	done
fi

for f in "${GEO_SCRIPTS[@]}"; do
	found_jobs=1
	backup "$f"
	act "снят скрипт $f" rm -f -- "$f"
done
[ "$found_jobs" = 1 ] || say "  заданий нет"

# ---------------------------------------------------------------------------
# 5. Проверка.
# ---------------------------------------------------------------------------

if [ "$DRY_RUN" = 1 ]; then
	say ""
	say "Проверка завершена (--dry-run): ничего не изменено."
	exit 0
fi

say "════ Проверка"
problems=0
if nginx -T 2>/dev/null | grep -qE "server_name[^;]*[[:space:]]${DOMAIN_RE}[[:space:];]"; then
	say "  ✗ в конфигурации nginx остался $DOMAIN"
	problems=1
else
	say "  ✓ в конфигурации nginx нет $DOMAIN"
fi
if [ -e "$WWW_GEO_DIR" ]; then
	say "  ✗ каталог $WWW_GEO_DIR на месте"
	problems=1
else
	say "  ✓ геофайлов на диске нет"
fi
if [ -e "$LE_DIR/renewal/$DOMAIN.conf" ] || [ -e "$LE_DIR/live/$DOMAIN" ]; then
	say "  ✗ сертификат $DOMAIN на месте"
	problems=1
else
	say "  ✓ сертификата $DOMAIN нет"
fi
if command -v curl >/dev/null 2>&1; then
	# Без прокси из окружения: через прокси --resolve не действует, и ответ
	# пришёл бы не от nginx Центра.
	code="$(curl -sk --noproxy '*' -o /dev/null -m 10 -w '%{http_code}' --resolve "$DOMAIN:443:127.0.0.1" "https://$DOMAIN/geo/geoip.dat" 2>/dev/null || true)"
	if [ "$code" = 200 ]; then
		say "  ✗ https://$DOMAIN/geo/geoip.dat всё ещё отдаётся (HTTP 200)"
		problems=1
	else
		say "  ✓ https://$DOMAIN/geo/geoip.dat не отдаётся (ответ: ${code:-нет})"
	fi
fi
[ -d "$BACKUP_DIR" ] && say "Копии снятых файлов: $BACKUP_DIR"
[ "$problems" = 0 ] || die "раздача геофайлов снята не полностью (см. выше)"
say "Готово: раздача геофайлов снята."
