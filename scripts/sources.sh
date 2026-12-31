#!/usr/bin/env bash
# Откуда приходят люди: метки для ссылок и отчёт.
#
#   ./scripts/sources.sh add tgads "Реклама в канале про технику"
#   ./scripts/sources.sh list
#   ./scripts/sources.sh report          # пришедшие за 30 дней
#   ./scripts/sources.sh report 7        # за 7 дней; report all — за всё время
#   ./scripts/sources.sh who 123456789   # номер аккаунта, @имя или почта
#
# Для каждой площадки заведите свою метку и ставьте её ссылку. Одна метка — две
# ссылки, на бота и на сайт:
#
#   https://t.me/<бот>?start=s_tgads      https://<сайт>/?from=tgads
#
# Точно известно только то, что назвала ссылка или браузер. Telegram не сообщает,
# откуда человек перешёл в бот, поэтому приход без метки так и записан — «без
# метки». Подробнее — docs/sources.md. Секреты не нужны и не выводятся.

set +x
set -Eeuo pipefail

readonly SCRIPT_NAME="sources.sh"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
ENV_FILE="$REPO_ROOT/.env"
PG_CONTAINER=""

say() { printf '%s\n' "$*" >&2; }
die() {
	say "ОШИБКА: $*"
	exit 1
}
usage() {
	say "Использование:"
	say "  $SCRIPT_NAME add КОД \"НАЗВАНИЕ\"   завести метку или переименовать её; печатает ссылки"
	say "  $SCRIPT_NAME list                 все метки и их ссылки"
	say "  $SCRIPT_NAME report [ДНЕЙ|all]    сколько людей пришло откуда и сколько заплатили (по умолчанию 30 дней)"
	say "  $SCRIPT_NAME who КТО              откуда пришёл человек: номер аккаунта, @имя или почта"
	say "КОД: латиница, цифры, _ и -, до 32 знаков. Общее: [--env-file PATH] [--postgres-container ИМЯ]"
}

COMMAND="${1:-}"
[ "$#" -eq 0 ] || shift
ARGS=()
while [ "$#" -gt 0 ]; do
	case "$1" in
	--postgres-container | --env-file)
		[ "$#" -ge 2 ] || {
			usage
			exit 2
		}
		if [ "$1" = --env-file ]; then ENV_FILE="$2"; else PG_CONTAINER="$2"; fi
		shift 2
		;;
	*)
		ARGS+=("$1")
		shift
		;;
	esac
done
case "$COMMAND/${#ARGS[@]}" in
add/2 | list/0 | report/0 | report/1 | who/1) ;;
-h/* | --help/*)
	usage
	exit 0
	;;
*)
	usage
	exit 2
	;;
esac
command -v docker >/dev/null 2>&1 || die "нужен docker"

# База — через сокет внутри контейнера: пароль не нужен.
if [ -z "$PG_CONTAINER" ]; then
	found="$(docker ps \
		--filter "label=com.docker.compose.service=postgres" \
		--filter "label=com.docker.compose.project.working_dir=$REPO_ROOT/deploy" \
		--format '{{.Names}}')"
	[ -n "$found" ] && [ "$(printf '%s\n' "$found" | wc -l)" -eq 1 ] ||
		die "не найден ровно один запущенный контейнер postgres этого проекта. Укажите --postgres-container ИМЯ."
	PG_CONTAINER="$found"
fi
psql_run() { # SQL со stdin; аргументы — переменные и ключи psql
	# shellcheck disable=SC2016 # переменные раскрывает оболочка контейнера
	docker exec -i "$PG_CONTAINER" sh -c \
		'exec psql -X -q -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "${POSTGRES_DB:-$POSTGRES_USER}" "$@"' psql "$@"
}
[ "$(printf "SELECT to_regclass('account_sources') IS NOT NULL;\n" | psql_run -At)" = t ] ||
	die "в базе нет таблицы account_sources: сначала обновите сервисы (docs/sources.md)"

env_value() { # ключ → значение без кавычек; последнее вхождение, как у Compose
	[ -f "$ENV_FILE" ] || return 0
	sed -nE "s/^[[:space:]]*(export[[:space:]]+)?$1[[:space:]]*=[[:space:]]*//p" "$ENV_FILE" | tail -n 1 |
		sed -E "s/^'([^']*)'.*/\1/; s/^\"([^\"]*)\".*/\1/; s/[[:space:]]+#.*$//; s/[[:space:]]+$//"
}
links() { # код
	local bot site
	bot="$(env_value WEB_BOT_USERNAME)"
	site="$(env_value WEB_PUBLIC_URL)"
	printf '  в бот:   https://t.me/%s?start=s_%s\n' "${bot:-vpn_house_bot}" "$1"
	[ -z "$site" ] || printf '  на сайт: %s/?from=%s\n' "${site%/}" "$1"
}

# Общая часть отчётов: у объединённых аккаунтов верен самый ранний приход.
readonly CAME="
WITH came AS (
    SELECT DISTINCT ON (COALESCE(a.merged_into, a.account_id))
           COALESCE(a.merged_into, a.account_id) AS account_id, s.kind, s.source, s.campaign, s.channel, s.first_at
    FROM account_sources s JOIN accounts a ON a.account_id = s.account_id
    WHERE s.is_first
    ORDER BY COALESCE(a.merged_into, a.account_id), s.first_at, s.id
)"
readonly KIND="CASE kind WHEN 'link' THEN 'метка' WHEN 'referral' THEN 'приглашение друга' WHEN 'utm' THEN 'реклама (utm)' WHEN 'site' THEN 'другой сайт'
     WHEN 'direct' THEN 'без метки' WHEN 'other' THEN 'прочие метки' ELSE 'до начала учёта' END"

case "$COMMAND" in
add)
	CODE="$(printf '%s' "${ARGS[0]}" | tr '[:upper:]' '[:lower:]')"
	TITLE="${ARGS[1]}"
	[[ "$CODE" =~ ^[a-z0-9][a-z0-9_-]{0,31}$ ]] || die "код: латиница, цифры, _ и -, до 32 знаков, начинается с буквы или цифры. Например: tgads"
	# С этих букв начинаются служебные параметры ссылок на бота.
	case "$CODE" in ref_* | v_* | s_*) die "код не должен начинаться с ref_, v_ или s_: это служебные приставки" ;; esac
	[ -n "$TITLE" ] && [ "${#TITLE}" -le 100 ] || die "название — от 1 до 100 знаков"
	psql_run -v code="$CODE" -v title="$TITLE" <<'SQL'
INSERT INTO traffic_sources (code, title) VALUES (:'code', :'title') ON CONFLICT (code) DO UPDATE SET title = EXCLUDED.title;
SQL
	printf 'Метка «%s» — %s:\n' "$CODE" "$TITLE"
	links "$CODE"
	;;
list)
	rows="$(psql_run -At -F ' ' <<'SQL'
SELECT code, title FROM traffic_sources ORDER BY created_at, code;
SQL
	)"
	[ -n "$rows" ] || {
		say "Меток нет. Завести: $SCRIPT_NAME add КОД \"НАЗВАНИЕ\""
		exit 0
	}
	while IFS=' ' read -r code title; do
		printf '%s — %s\n' "$code" "$title"
		links "$code"
	done <<<"$rows"
	;;
report)
	DAYS="${ARGS[0]:-30}"
	case "$DAYS" in
	all) DAYS=36500 ;;
	*) [[ "$DAYS" =~ ^[1-9][0-9]{0,4}$ ]] || die "сколько дней — целым числом или all" ;;
	esac
	psql_run -v days="$DAYS" <<SQL
\pset footer off
\pset null '—'
\echo 'Кто пришёл за период. Пробный, оплаты и выручка — их же, за всё время:'
$CAME, money AS (
    SELECT COALESCE(a.merged_into, a.account_id) AS account_id, sum(m.rub) AS rub
    FROM (
        SELECT telegram_id, amount_value AS rub FROM payments WHERE status = 'succeeded' AND currency = 'RUB'
        UNION ALL SELECT telegram_id, 0 FROM crypto_invoices WHERE paid_at IS NOT NULL
    ) m JOIN accounts a ON a.account_id = m.telegram_id
    GROUP BY 1
), people AS (
    SELECT c.kind, CASE WHEN c.kind = 'referral' THEN '' ELSE c.source END AS source, count(*) AS people,
           count(*) FILTER (WHERE c.channel = 'bot') AS bot, count(*) FILTER (WHERE c.channel = 'site') AS site,
           count(*) FILTER (WHERE us.trial_used) AS trial, count(m.account_id) AS paid, COALESCE(sum(m.rub), 0) AS rub
    FROM came c LEFT JOIN user_subscriptions us ON us.telegram_id = c.account_id LEFT JOIN money m ON m.account_id = c.account_id
    WHERE c.first_at > now() - make_interval(days => :days)
    GROUP BY 1, 2
), visits AS (
    SELECT kind, CASE WHEN kind = 'referral' THEN '' ELSE source END AS source, sum(visits) AS n
    FROM source_visits WHERE day > (now() - make_interval(days => :days))::date
    GROUP BY 1, 2
)
SELECT $KIND AS "откуда", source || COALESCE(' — ' || t.title, '') AS "что именно", n AS "посетителей сайта",
       COALESCE(people, 0) AS "аккаунтов", COALESCE(bot, 0) AS "из них в бот", COALESCE(site, 0) AS "на сайт",
       COALESCE(trial, 0) AS "пробный", COALESCE(paid, 0) AS "оплатили", COALESCE(rub, 0) AS "выручка, ₽",
       CASE WHEN people > 0 THEN round(100.0 * paid / people) || '%' END AS "доля оплативших"
FROM people FULL JOIN visits USING (kind, source)
LEFT JOIN traffic_sources t ON kind = 'link' AND t.code = source
ORDER BY COALESCE(people, 0) DESC, COALESCE(n, 0) DESC, 1, 2;
SQL
	;;
who)
	[[ "${ARGS[0]}" =~ ^@?[A-Za-z0-9._%+@-]{1,254}$ ]] || die "«${ARGS[0]}» — не номер, не @имя и не почта"
	account="$(psql_run -At -v who="${ARGS[0]}" <<'SQL'
SELECT string_agg(DISTINCT COALESCE(a.merged_into, a.account_id)::text, ' ') FROM accounts a
LEFT JOIN telegram_users u ON u.telegram_id = a.telegram_id
WHERE a.account_id::text = :'who' OR a.telegram_id::text = :'who' OR lower(a.email) = lower(:'who')
   OR lower(u.username) = lower(ltrim(:'who', '@'));
SQL
	)"
	[ -n "$account" ] || die "аккаунт «${ARGS[0]}» не найден"
	[[ "$account" != *" "* ]] || die "«${ARGS[0]}» подходит нескольким аккаунтам: $account. Укажите номер."
	psql_run -v id="$account" <<SQL
\pset footer off
\echo 'Аккаунт' :id
SELECT CASE WHEN row_number() OVER (ORDER BY NOT s.is_first, s.first_at, s.id) = 1 THEN 'пришёл отсюда' ELSE 'переходил позже' END AS " ",
       $KIND AS "откуда", s.source || COALESCE(' — ' || t.title, '') AS "что именно", s.campaign AS "кампания",
       CASE s.channel WHEN 'bot' THEN 'бот' ELSE 'сайт' END AS "куда", s.page AS "страница",
       to_char(s.first_at AT TIME ZONE INTERVAL '03:00', 'DD.MM.YYYY HH24:MI') AS "когда (МСК)", s.touches AS "раз"
FROM account_sources s JOIN accounts a ON a.account_id = s.account_id
LEFT JOIN traffic_sources t ON s.kind = 'link' AND t.code = s.source
WHERE COALESCE(a.merged_into, a.account_id) = :id
ORDER BY NOT s.is_first, s.first_at, s.id;
SQL
	;;
esac
