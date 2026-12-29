#!/usr/bin/env bash
# Дописать в .env проекта всё, что нужно сайту, боту и ЮKassa после обновления.
#
# Запуск (из корня репозитория или откуда угодно):
#
#   ./scripts/setup_web_env.sh                 # .env в корне репозитория
#   ./scripts/setup_web_env.sh --env-file PATH # другой файл
#
# Скрипт интерактивный: вставляйте его отдельной командой. Уже заданные
# значения он не трогает, поэтому повторный запуск безопасен.
#
# Что делает:
#   - создаёт сам: HOUSE_WEB_SECRET — общий ключ сайта и бота (32 случайных
#     байта). Готовый ключ не меняется: со сменой закрылись бы все сеансы;
#   - подставляет значения по умолчанию: WEB_PUBLIC_URL, WEB_BOT_USERNAME,
#     WEB_TRIAL_NETWORK_LIMIT, MAIL_API_BASE, MAIL_FROM_NAME, TRIAL_DAYS;
#   - спрашивает то, чего не знает: ключ API smtp.bz (ввод скрыт), адрес
#     отправителя писем (Enter — noreply@ на домене сайта) и, если их нет,
#     контакты поддержки;
#   - включает приём платежей ЮKassa в боте (YOOKASSA_CHECKOUT_ENABLED=true),
#     если заданы ключи магазина;
#   - проверяет ключ smtp.bz и домен отправителя запросами на чтение. Писем не
#     отправляет. Нет связи с smtp.bz — предупреждает и продолжает;
#   - собирает новый .env во временном файле, не меняя остальные строки,
#     проверяет его настоящим парсером Docker Compose, делает копию
#     .env.bak-ГГГГММДД-ЧЧММСС и атомарно заменяет .env.
#
# Чего НЕ делает: не выводит секреты и не передаёт их в аргументах команд, не
# перезапускает сервисы, не выполняет миграции. Ctrl+C или Ctrl+D на любом
# шаге — выход без изменений.

set +x
set -Eeuo pipefail
umask 077

if [ -z "${BASH_VERSINFO:-}" ] || [ "${BASH_VERSINFO[0]}" -lt 4 ]; then
	printf '%s\n' "ОШИБКА: нужен bash 4 или новее (на сервере Ubuntu он есть)." >&2
	exit 1
fi

readonly SCRIPT_NAME="setup_web_env.sh"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
COMPOSE_FILE="$REPO_ROOT/deploy/docker-compose.dev.yml"
ENV_FILE="$REPO_ROOT/.env"
NOCHANGE_MSG="Файл .env не изменён."

# Порядок ключей — порядок строк в новом разделе .env.
MANAGED_KEYS=(WEB_PUBLIC_URL WEB_BOT_USERNAME WEB_TRIAL_NETWORK_LIMIT HOUSE_WEB_SECRET
	MAIL_API_BASE MAIL_API_KEY MAIL_FROM MAIL_FROM_NAME
	SUPPORT_EMAIL SUPPORT_TELEGRAM TRIAL_DAYS YOOKASSA_CHECKOUT_ENABLED)
# Эти ключи скрипт только читает.
READ_KEYS=(YOOKASSA_SHOP_ID YOOKASSA_SECRET_KEY YOOKASSA_WEBHOOK_TOKEN PUBLIC_DOMAIN)

TMP_FILE=""
LOCK_DIR=""
LOCK_FD_OPEN=0
TTY_ECHO_OFF=0

say() { printf '%s\n' "$*" >&2; }
die() {
	say "ОШИБКА: $*"
	exit 1
}
cleanup() {
	if [ "$TTY_ECHO_OFF" = 1 ] && [ -t 0 ]; then
		stty echo 2>/dev/null || true
	fi
	if [ -n "$TMP_FILE" ]; then
		rm -f -- "$TMP_FILE" "$TMP_FILE.err"
	fi
	if [ "$LOCK_FD_OPEN" = 1 ]; then
		exec 9>&- || true
	fi
	if [ -n "$LOCK_DIR" ] && [ -d "$LOCK_DIR" ]; then
		rmdir -- "$LOCK_DIR" 2>/dev/null || true
	fi
}
trap cleanup EXIT
trap 'say ""; say "Прервано. $NOCHANGE_MSG"; exit 130' INT TERM HUP

usage() {
	say "Использование: $SCRIPT_NAME [--env-file PATH]"
	say "Секреты в аргументах не принимаются — скрипт спросит их сам."
}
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

# ---------------------------------------------------------------------------
# Файл и блокировка.
# ---------------------------------------------------------------------------

if [ -L "$ENV_FILE" ]; then
	target="$(readlink -f -- "$ENV_FILE" 2>/dev/null || true)"
	[ -n "$target" ] && [ -f "$target" ] || die "$ENV_FILE — символическая ссылка на несуществующий файл"
	ENV_FILE="$target"
fi
[ -f "$ENV_FILE" ] || die "файл $ENV_FILE не найден. Если .env в другом месте, укажите --env-file ПУТЬ"
ENV_DIR="$(cd "$(dirname -- "$ENV_FILE")" && pwd)"
ENV_FILE="$ENV_DIR/$(basename -- "$ENV_FILE")"
[ -r "$ENV_FILE" ] && [ -w "$ENV_FILE" ] || die "нет права чтения или записи $ENV_FILE"
[ -w "$ENV_DIR" ] || die "нет права записи в каталог $ENV_DIR (нужно для атомарной замены .env)"

if command -v flock >/dev/null 2>&1; then
	exec 9>"$ENV_DIR/.env.lock"
	LOCK_FD_OPEN=1
	flock -n 9 || die "этот .env уже настраивает другой скрипт (занят $ENV_DIR/.env.lock)"
elif mkdir -- "$ENV_DIR/.env.lock.d" 2>/dev/null; then
	LOCK_DIR="$ENV_DIR/.env.lock.d"
else
	die "этот .env уже настраивает другой скрипт (существует $ENV_DIR/.env.lock.d; если это не так — удалите каталог)"
fi

# ---------------------------------------------------------------------------
# Текущие значения.
# ---------------------------------------------------------------------------

declare -A KEY_RE=() CURRENT=() NEW=() HOW=()
for k in "${MANAGED_KEYS[@]}" "${READ_KEYS[@]}"; do
	KEY_RE[$k]="^[[:space:]]*(export[[:space:]]+)?${k}[[:space:]]*=(.*)\$"
done

# unquote_value — значение строки KEY=VALUE в простом виде dotenv: снимает
# кавычки и комментарий после пробела у значений без кавычек.
unquote_value() {
	local v="$1"
	v="${v#"${v%%[![:space:]]*}"}"
	if [[ "$v" == \'* ]]; then
		v="${v#\'}"
		v="${v%%\'*}"
	elif [[ "$v" == \"* ]]; then
		v="${v#\"}"
		v="${v%%\"*}"
	else
		v="${v%%[[:space:]]#*}"
		v="${v%"${v##*[![:space:]]}"}"
	fi
	printf '%s' "$v"
}
while IFS= read -r line || [ -n "$line" ]; do
	for k in "${!KEY_RE[@]}"; do
		re="${KEY_RE[$k]}"
		if [[ "$line" =~ $re ]]; then
			CURRENT[$k]="$(unquote_value "${BASH_REMATCH[2]}")"
		fi
	done
done <"$ENV_FILE"

# ---------------------------------------------------------------------------
# Проверки значений — те же, что делает сервис при запуске.
# ---------------------------------------------------------------------------

# Символы, которые нельзя однозначно записать в .env в одинарных кавычках.
safe_chars() { [[ "$1" != *"'"* && "$1" != *\\* && ! "$1" =~ [[:cntrl:]] ]]; }
valid_site() { [[ "$1" =~ ^https://[a-zA-Z0-9.-]+$ ]]; }
valid_bot() { [[ "$1" =~ ^[A-Za-z][A-Za-z0-9_]{3,31}$ ]]; }
valid_telegram() { valid_bot "${1#@}"; }
valid_secret() { [[ "$1" =~ ^[0-9a-fA-F]{64}$ ]]; }
valid_key() { [ -n "$1" ] && [ "${#1}" -le 512 ] && safe_chars "$1" && [[ ! "$1" =~ [[:space:]] ]]; }
valid_email() { [ "${#1}" -le 254 ] && [[ "$1" =~ ^[A-Za-z0-9._%+-]+@([A-Za-z0-9-]+\.)+[A-Za-z]{2,}$ ]]; }
valid_name() { [ -n "$1" ] && [ "${#1}" -le 60 ] && safe_chars "$1" && [[ "$1" != *[\<\>\"]* ]]; }
valid_api() { [[ "$1" =~ ^https://[a-zA-Z0-9./-]+$ ]]; }
valid_count() { [[ "$1" =~ ^[1-9][0-9]{0,4}$ ]]; }

# keep KEY VALIDATOR — оставляет верное текущее значение; 1 — значения нет.
keep() {
	local key="$1" validator="$2" cur="${CURRENT[$1]:-}"
	[ -n "$cur" ] || return 1
	"$validator" "$cur" || die "$key в .env задан, но сервис его не примет. Исправьте строку и запустите скрипт снова. $NOCHANGE_MSG"
	NEW[$key]="$cur"
	HOW[$key]="уже задано"
}
# fill KEY VALIDATOR DEFAULT — значение по умолчанию, если своего нет.
fill() {
	keep "$1" "$2" && return 0
	NEW[$1]="$3"
	HOW[$1]="добавлено: $3"
}
# ask KEY PROMPT HIDDEN VALIDATOR HINT [DEFAULT] — спрашивает, если значения нет.
ask() {
	local key="$1" prompt="$2" hidden="$3" validator="$4" hint="$5" default="${6:-}" value
	keep "$key" "$validator" && return 0
	for _ in 1 2 3; do
		[ -t 0 ] && printf '%s%s: ' "$prompt" "${default:+ (Enter — $default)}" >&2
		if [ "$hidden" = 1 ]; then
			[ -t 0 ] && TTY_ECHO_OFF=1
			IFS= read -r -s value || {
				say ""
				say "Ввод прерван (Ctrl+D). $NOCHANGE_MSG"
				exit 130
			}
			TTY_ECHO_OFF=0
			[ -t 0 ] && say ""
		else
			IFS= read -r value || {
				say ""
				say "Ввод прерван (Ctrl+D). $NOCHANGE_MSG"
				exit 130
			}
		fi
		# Пробелы по краям — почти всегда хвост копирования.
		value="${value#"${value%%[![:space:]]*}"}"
		value="${value%"${value##*[![:space:]]}"}"
		value="${value:-$default}"
		if "$validator" "$value"; then
			NEW[$key]="$value"
			if [ "$hidden" = 1 ]; then HOW[$key]="добавлено (не показывается)"; else HOW[$key]="добавлено: $value"; fi
			return 0
		fi
		say "  $hint"
	done
	die "$key: три неудачные попытки ввода. $NOCHANGE_MSG"
}

say "Настройка сайта в $ENV_FILE"
say "Значения секретов не выводятся. Ctrl+C — выход без изменений."
say ""

fill WEB_PUBLIC_URL valid_site "https://house.race-src.com"
fill WEB_BOT_USERNAME valid_bot "vpn_house_bot"
fill WEB_TRIAL_NETWORK_LIMIT valid_count 30
fill MAIL_API_BASE valid_api "https://api.smtp.bz/v1"
fill MAIL_FROM_NAME valid_name "House VPN"
if ! keep HOUSE_WEB_SECRET valid_secret; then
	NEW[HOUSE_WEB_SECRET]="$(od -An -tx1 -N32 /dev/urandom | tr -d ' \n')"
	valid_secret "${NEW[HOUSE_WEB_SECRET]}" || die "не удалось создать случайный ключ из /dev/urandom"
	HOW[HOUSE_WEB_SECRET]="создано (не показывается)"
fi

# Сайт и бот обещают ровно семь дней: с другим сроком сайт не запустится.
if [ -n "${CURRENT[TRIAL_DAYS]:-}" ] && [ "${CURRENT[TRIAL_DAYS]}" != 7 ]; then
	die "TRIAL_DAYS=${CURRENT[TRIAL_DAYS]}, а пробный период должен быть 7 дней. Исправьте строку и запустите скрипт снова. $NOCHANGE_MSG"
fi
fill TRIAL_DAYS valid_count 7

ask MAIL_API_KEY "Ключ API smtp.bz из личного кабинета (ввод скрыт)" 1 valid_key \
	"Ключ не может быть пустым и содержать пробелы, кавычку ' или обратную косую черту."
# Записи SPF и DKIM для smtp.bz стоят на домене сайта, а не на race-src.com
# (проверено 28.12.2026), поэтому по умолчанию письма идут с него.
ask MAIL_FROM "Адрес отправителя писем на домене, подтверждённом в smtp.bz" 0 valid_email \
	"Нужен адрес вида noreply@house.race-src.com." "noreply@${NEW[WEB_PUBLIC_URL]#https://}"
ask SUPPORT_EMAIL "Почта поддержки — её увидят на сайте" 0 valid_email "Нужен адрес вида support@race-src.com."
ask SUPPORT_TELEGRAM "Имя поддержки в Telegram" 0 valid_telegram "Нужно имя вида @name: латинские буквы, цифры и подчёркивания."

# ЮKassa: включается, когда есть чем платить.
missing_shop=()
for k in YOOKASSA_SHOP_ID YOOKASSA_SECRET_KEY YOOKASSA_WEBHOOK_TOKEN; do
	case "${CURRENT[$k]:-}" in '' | change_me) missing_shop+=("$k") ;; esac
done
if [ "${#missing_shop[@]}" -gt 0 ]; then
	NEW[YOOKASSA_CHECKOUT_ENABLED]="${CURRENT[YOOKASSA_CHECKOUT_ENABLED]:-false}"
	HOW[YOOKASSA_CHECKOUT_ENABLED]="не включено: в .env нет ${missing_shop[*]}"
elif [[ "${CURRENT[YOOKASSA_CHECKOUT_ENABLED]:-}" =~ ^(true|1|yes)$ ]]; then
	NEW[YOOKASSA_CHECKOUT_ENABLED]="${CURRENT[YOOKASSA_CHECKOUT_ENABLED]}"
	HOW[YOOKASSA_CHECKOUT_ENABLED]="уже включено"
else
	NEW[YOOKASSA_CHECKOUT_ENABLED]=true
	HOW[YOOKASSA_CHECKOUT_ENABLED]="включено: true"
fi

# ---------------------------------------------------------------------------
# Проверка почты запросами на чтение. Ключ идёт через stdin, а не в аргументах.
# ---------------------------------------------------------------------------

mail_get() { # путь → код ответа; 000 — связи нет
	printf 'header = "Authorization: %s"\nurl = "%s%s"\n' "${NEW[MAIL_API_KEY]//\"/\\\"}" "${NEW[MAIL_API_BASE]}" "$1" |
		curl -s -o /dev/null -m 15 -w '%{http_code}' -K - 2>/dev/null || true
}
if [ "${HV_SKIP_MAIL_CHECK:-0}" = 1 ] || ! command -v curl >/dev/null 2>&1; then
	say "  ! проверка smtp.bz пропущена"
else
	case "$(mail_get /user)" in
	200)
		say "  ✓ smtp.bz принял ключ"
		domain="${NEW[MAIL_FROM]#*@}"
		case "$(mail_get "/user/domain/$domain")" in
		200) say "  ✓ домен $domain есть в кабинете smtp.bz" ;;
		*) say "  ! smtp.bz не показал домен $domain. Проверьте, что он добавлен и подтверждён: с чужого домена письма не уйдут." ;;
		esac
		;;
	401 | 403) die "smtp.bz не принял ключ. Скопируйте ключ API в личном кабинете ещё раз. $NOCHANGE_MSG" ;;
	*) say "  ! smtp.bz сейчас не отвечает, ключ не проверен. Проверить позже: scripts/check_web.sh" ;;
	esac
fi

# ---------------------------------------------------------------------------
# Сборка нового файла во временном файле рядом с .env.
# ---------------------------------------------------------------------------

changed=0
for k in "${MANAGED_KEYS[@]}"; do
	[ "${NEW[$k]}" = "${CURRENT[$k]:-}" ] || changed=1
done
report() {
	say ""
	for k in "${MANAGED_KEYS[@]}"; do say "  $k — ${HOW[$k]}"; done
}
if [ "$changed" = 0 ]; then
	report
	say ""
	say "Всё уже настроено. $NOCHANGE_MSG"
	exit 0
fi

TMP_FILE="$(mktemp "$ENV_DIR/.env.tmp.XXXXXX")"
declare -A WRITTEN=()
while IFS= read -r line || [ -n "$line" ]; do
	own=""
	for k in "${MANAGED_KEYS[@]}"; do
		re="${KEY_RE[$k]}"
		if [[ "$line" =~ $re ]]; then
			own="$k"
			break
		fi
	done
	if [ -z "$own" ] || [ "${NEW[$own]}" = "${CURRENT[$own]:-}" ]; then
		# Чужая строка или строка без изменений остаётся как есть.
		printf '%s\n' "$line" >>"$TMP_FILE"
		[ -z "$own" ] || WRITTEN[$own]=1
	elif [ -z "${WRITTEN[$own]:-}" ]; then
		printf "%s='%s'\n" "$own" "${NEW[$own]}" >>"$TMP_FILE"
		WRITTEN[$own]=1
	fi
done <"$ENV_FILE"

rest=()
for k in "${MANAGED_KEYS[@]}"; do
	[ -n "${WRITTEN[$k]:-}" ] || rest+=("$k")
done
if [ "${#rest[@]}" -gt 0 ]; then
	{
		printf '\n# Сайт House VPN, почта и ЮKassa, записано %s\n' "$SCRIPT_NAME"
		for k in "${rest[@]}"; do printf "%s='%s'\n" "$k" "${NEW[$k]}"; done
	} >>"$TMP_FILE"
fi

# ---------------------------------------------------------------------------
# Проверка настоящим парсером Docker Compose (до замены .env).
# ---------------------------------------------------------------------------

compose_check() {
	if ! command -v docker >/dev/null 2>&1 || ! docker compose version >/dev/null 2>&1 || ! command -v python3 >/dev/null 2>&1; then
		say "  ! нет docker compose или python3 — проверка парсером Compose пропущена"
		return 0
	fi
	# Ожидаемые значения передаются через окружение дочернего процесса, а не в
	# аргументах: список процессов виден всем пользователям сервера.
	local expected=() k
	for k in "${MANAGED_KEYS[@]}"; do expected+=("WANT_$k=${NEW[$k]}"); done
	env -i PATH="$PATH" HOME="${HOME:-/root}" ${DOCKER_HOST:+DOCKER_HOST="$DOCKER_HOST"} \
		docker compose --env-file "$TMP_FILE" -f "$COMPOSE_FILE" config --format json 2>"$TMP_FILE.err" |
		(
			for k in "${expected[@]}"; do export "${k?}"; done
			exec python3 -I -c '
import json, os, sys
try:
    services = json.load(sys.stdin)["services"]
except Exception:
    sys.exit("Docker Compose не разобрал новый .env")
where = {
    "web-gateway": ["WEB_PUBLIC_URL", "WEB_BOT_USERNAME", "WEB_TRIAL_NETWORK_LIMIT", "HOUSE_WEB_SECRET", "MAIL_API_BASE",
                    "MAIL_API_KEY", "MAIL_FROM", "MAIL_FROM_NAME", "SUPPORT_EMAIL", "SUPPORT_TELEGRAM", "TRIAL_DAYS"],
    "tg-bot-gateway": ["WEB_PUBLIC_URL", "HOUSE_WEB_SECRET", "SUPPORT_EMAIL", "SUPPORT_TELEGRAM", "YOOKASSA_CHECKOUT_ENABLED"],
    "billing-service": ["YOOKASSA_CHECKOUT_ENABLED"],
    "user-subscription-service": ["TRIAL_DAYS"],
}
for service, keys in where.items():
    env = services[service].get("environment") or {}
    for key in keys:
        # В выводе config буквальный «$» экранирован как «$$».
        got = str(env.get(key) if env.get(key) is not None else "").replace("$$", "$")
        if got != os.environ["WANT_" + key]:
            sys.exit(f"{service} получил бы другое значение {key}")
'
		) || return 1
}
if ! compose_check; then
	[ -s "$TMP_FILE.err" ] && sed -n '1,3p' "$TMP_FILE.err" >&2
	die "проверка Docker Compose не прошла. $NOCHANGE_MSG"
fi
rm -f -- "$TMP_FILE.err"

# ---------------------------------------------------------------------------
# Права, резервная копия, атомарная замена.
# ---------------------------------------------------------------------------

file_mode() { stat -c '%a' -- "$1" 2>/dev/null || stat -f '%Lp' -- "$1"; }
file_owner() { stat -c '%u:%g' -- "$1" 2>/dev/null || stat -f '%u:%g' -- "$1"; }

mode="$(file_mode "$ENV_FILE")"
# Чтение группой сохраняем (группа деплоя), чтение всеми — никогда.
case "${mode: -2:1}" in
4 | 5 | 6 | 7) chmod 640 -- "$TMP_FILE" ;;
*) chmod 600 -- "$TMP_FILE" ;;
esac
if [ "$(id -u)" = 0 ]; then
	chown "$(file_owner "$ENV_FILE")" -- "$TMP_FILE"
fi
backup="$ENV_DIR/.env.bak-$(date +%Y%m%d-%H%M%S)"
n=1
while [ -e "$backup" ]; do
	backup="${backup%-r*}-r$n"
	n=$((n + 1))
done
cp -p -- "$ENV_FILE" "$backup"
chmod 600 -- "$backup"
sync 2>/dev/null || true
mv -f -- "$TMP_FILE" "$ENV_FILE"
TMP_FILE=""
sync 2>/dev/null || true

report
say ""
say "Готово: $ENV_FILE обновлён, прежний — $backup"
say "Сервисы не перезапущены. Дальше: bash scripts/setup_web_nginx.sh"
