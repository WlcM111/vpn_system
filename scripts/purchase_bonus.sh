#!/usr/bin/env bash
# Бонус за покупку: дополнительные дни к оплаченному тарифу.
#
#   ./scripts/purchase_bonus.sh status
#   ./scripts/purchase_bonus.sh on --campaign newyear-2027 --title "Новогодняя акция" --until 2027-01-03
#   ./scripts/purchase_bonus.sh off
#
# Базовый режим — ничего не указывать: +30 дней к любому тарифу. Свой бонус для
# тарифа задаёт его параметр: --plan-30, --plan-90, --plan-180, --plan-360.
# Значение — одно из четырёх: 30, 90, 180 или 360 дней. Например, 90 дней к
# тарифу на полгода и 180 к годовому:
#
#   ./scripts/purchase_bonus.sh on … --plan-180 90 --plan-360 180
#
# Кому: всем, кто купил или продлил подписку на сайте или в боте, пока акция
# действует. Один бонус на аккаунт за кампанию; --every-purchase — за каждую
# покупку. Дни начисляет user-subscription-service в одной транзакции с оплатой,
# повтор уведомления провайдера второй раз их не прибавит.
#
# --until — последний день акции, включительно, по московскому времени. Повторный
# запуск on меняет условия с этого момента; уже начисленные дни не трогает.
# Подробнее — docs/purchase-bonus.md. Секреты не нужны и не выводятся.

set +x
set -Eeuo pipefail

readonly SCRIPT_NAME="purchase_bonus.sh"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

CAMPAIGN=""
TITLE=""
UNTIL=""
P30=30
P90=30
P180=30
P360=30
ONCE=true
DRY_RUN=0
PG_CONTAINER=""

say() { printf '%s\n' "$*" >&2; }
die() {
	say "ОШИБКА: $*"
	exit 1
}
usage() {
	say "Использование:"
	say "  $SCRIPT_NAME status"
	say "  $SCRIPT_NAME on --campaign КЛЮЧ --title НАЗВАНИЕ --until ГГГГ-ММ-ДД"
	say "      [--plan-30 ДНИ] [--plan-90 ДНИ] [--plan-180 ДНИ] [--plan-360 ДНИ]   ДНИ: 30, 90, 180 или 360; без них — 30"
	say "      [--every-purchase]   бонус за каждую покупку, а не один на аккаунт"
	say "  $SCRIPT_NAME off"
	say "Общее: [--dry-run] — показать и ничего не менять; [--postgres-container ИМЯ]"
}

[ "$#" -ge 1 ] || {
	usage
	exit 2
}
COMMAND="$1"
shift
case "$COMMAND" in
status | on | off) ;;
-h | --help)
	usage
	exit 0
	;;
*)
	usage
	exit 2
	;;
esac

while [ "$#" -gt 0 ]; do
	case "$1" in
	--campaign | --title | --until | --plan-30 | --plan-90 | --plan-180 | --plan-360 | --postgres-container)
		[ "$#" -ge 2 ] || {
			usage
			exit 2
		}
		case "$1" in
		--campaign) CAMPAIGN="$2" ;;
		--title) TITLE="$2" ;;
		--until) UNTIL="$2" ;;
		--plan-30) P30="$2" ;;
		--plan-90) P90="$2" ;;
		--plan-180) P180="$2" ;;
		--plan-360) P360="$2" ;;
		--postgres-container) PG_CONTAINER="$2" ;;
		esac
		shift 2
		;;
	--every-purchase)
		ONCE=false
		shift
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

if [ "$COMMAND" = on ]; then
	[[ "$CAMPAIGN" =~ ^[a-z0-9][a-z0-9._-]{0,47}$ ]] || die "--campaign: строчные латинские буквы, цифры и . _ - (до 48 символов), например newyear-2027"
	[ -n "$TITLE" ] || die "нужно --title: это название увидят пользователи, например «Новогодняя акция»"
	[[ "$UNTIL" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] || die "--until: последний день акции в виде ГГГГ-ММ-ДД, например 2027-01-03"
	for d in "$P30" "$P90" "$P180" "$P360"; do
		case "$d" in
		30 | 90 | 180 | 360) ;;
		*) die "бонус для тарифа — 30, 90, 180 или 360 дней, а указано «$d»" ;;
		esac
	done
fi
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
psql_run() { # SQL со stdin; переменные psql — аргументами
	# shellcheck disable=SC2016 # переменные раскрывает оболочка контейнера
	docker exec -i "$PG_CONTAINER" sh -c \
		'exec psql -X -q -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "${POSTGRES_DB:-$POSTGRES_USER}" "$@"' psql \
		-v campaign="$CAMPAIGN" -v title="$TITLE" -v until="$UNTIL" -v once="$ONCE" \
		-v p30="$P30" -v p90="$P90" -v p180="$P180" -v p360="$P360" "$@"
}

[ "$(printf "SELECT to_regclass('purchase_bonuses') IS NOT NULL;\n" | psql_run -At)" = t ] ||
	die "в базе нет таблицы purchase_bonuses: сначала обновите сервисы (docs/purchase-bonus.md)"

# Московское время — смещением: базы часовых поясов может не быть. Акция
# заканчивается в полночь, а показывается последняя её минута.
current() {
	psql_run -At <<'SQL'
SELECT format(E'«%s» (%s), до %s по Москве\n  тариф  30 дней → +%s\n  тариф  90 дней → +%s\n  тариф 180 дней → +%s\n  тариф 360 дней → +%s\n  %s',
              title, campaign, to_char((ends_at - interval '1 second') AT TIME ZONE INTERVAL '03:00', 'DD.MM.YYYY HH24:MI'),
              monthly_days, quarterly_days, semiannual_days, annual_days,
              CASE WHEN once_per_account THEN 'один бонус на аккаунт' ELSE 'бонус за каждую покупку' END)
FROM purchase_bonuses WHERE starts_at <= now() AND now() < ends_at;
SQL
}

confirm() { # вопрос
	if [ -t 0 ]; then printf '%s Введите «да»: ' "$1" >&2; fi
	local answer=""
	IFS= read -r answer || true
	case "$answer" in
	да | Да | ДА) ;;
	*) die "не подтверждено — ничего не изменено" ;;
	esac
}

NOW_ACTIVE="$(current)" || die "не удалось прочитать условия акции"

case "$COMMAND" in
status)
	if [ -n "$NOW_ACTIVE" ]; then
		say "Сейчас действует $NOW_ACTIVE"
	else
		say "Сейчас акции нет."
	fi
	say ""
	psql_run >&2 <<'SQL'
\pset footer off
\pset null '—'
\echo 'Начислено по акциям:'
SELECT split_part(g.business_key, ':', 1) AS "кампания", count(DISTINCT g.telegram_id) AS "аккаунтов",
       count(*) AS "бонусов", sum(g.duration_days) AS "дней",
       to_char(max(g.granted_at) AT TIME ZONE INTERVAL '03:00', 'DD.MM.YYYY HH24:MI') AS "последний (МСК)"
FROM subscription_grants g WHERE g.source = 'promo'
GROUP BY 1 ORDER BY max(g.granted_at) DESC;
\echo 'Условия, последние изменения:'
SELECT campaign AS "кампания", to_char(starts_at AT TIME ZONE INTERVAL '03:00', 'DD.MM.YYYY HH24:MI') AS "с (МСК)",
       to_char((ends_at - interval '1 second') AT TIME ZONE INTERVAL '03:00', 'DD.MM.YYYY HH24:MI') AS "до (МСК)",
       monthly_days AS "30 →", quarterly_days AS "90 →", semiannual_days AS "180 →", annual_days AS "360 →",
       CASE WHEN once_per_account THEN 'один на аккаунт' ELSE 'за каждую покупку' END AS "сколько раз"
FROM purchase_bonuses ORDER BY starts_at DESC LIMIT 10;
SQL
	;;
off)
	[ -n "$NOW_ACTIVE" ] || {
		say "Сейчас акции нет — выключать нечего."
		exit 0
	}
	say "Сейчас действует $NOW_ACTIVE"
	if [ "$DRY_RUN" = 1 ]; then
		say "Режим --dry-run: ничего не изменено."
		exit 0
	fi
	confirm "Закончить акцию сейчас?"
	psql_run <<'SQL'
UPDATE purchase_bonuses SET ends_at = now() WHERE starts_at <= now() AND now() < ends_at;
SQL
	say "Акция закончена, баннер исчезнет с сайта в течение 15 секунд. Начисленные дни остаются у"
	say "пользователей. Заказы, оформленные до этого момента и в ближайшие 15 минут (человек мог уже"
	say "открыть страницу с акцией), получат бонус после оплаты."
	;;
on)
	valid="$(psql_run -At <<'SQL'
SELECT CASE WHEN :'until'::date < (now() AT TIME ZONE INTERVAL '03:00')::date THEN 'past'
            WHEN :'until'::date > (now() AT TIME ZONE INTERVAL '03:00')::date + 366 THEN 'far' ELSE 'ok' END;
SQL
	)" || die "дата «$UNTIL» не существует"
	[ "$valid" != past ] || die "день $UNTIL уже прошёл"
	[ "$valid" != far ] || die "до $UNTIL больше года — проверьте дату"

	say "Акция «$TITLE» ($CAMPAIGN): с этого момента и до ${UNTIL:8:2}.${UNTIL:5:2}.${UNTIL:0:4} включительно по Москве"
	say "  тариф  30 дней → +$P30, всего $((30 + P30))"
	say "  тариф  90 дней → +$P90, всего $((90 + P90))"
	say "  тариф 180 дней → +$P180, всего $((180 + P180))"
	say "  тариф 360 дней → +$P360, всего $((360 + P360))"
	if [ "$ONCE" = true ]; then
		say "  один бонус на аккаунт за всю акцию"
	else
		say "  бонус за каждую покупку. Шесть покупок самого короткого тарифа дадут $((6 * (30 + P30))) дней —"
		say "  проверьте, что это не дешевле длинного."
	fi
	if [ -n "$NOW_ACTIVE" ]; then
		say ""
		say "Заменит действующую: $NOW_ACTIVE"
	fi
	if [ "$DRY_RUN" = 1 ]; then
		say "Режим --dry-run: ничего не изменено."
		exit 0
	fi
	say ""
	confirm "Включить?"
	psql_run <<'SQL' || die "база не приняла условия — ничего не изменено (название: до 60 символов, без знаков разметки и скобок)"
BEGIN;
LOCK TABLE purchase_bonuses IN EXCLUSIVE MODE;
UPDATE purchase_bonuses SET ends_at = now() WHERE starts_at <= now() AND now() < ends_at;
INSERT INTO purchase_bonuses (campaign, title, starts_at, ends_at,
                              monthly_days, quarterly_days, semiannual_days, annual_days, once_per_account)
VALUES (:'campaign', :'title', now(), (:'until'::date + 1)::timestamp AT TIME ZONE INTERVAL '03:00',
        :p30, :p90, :p180, :p360, :'once'::boolean);
COMMIT;
SQL
	say "Акция включена: бонус начисляется с первой следующей оплаты. Баннер появится на сайте в течение"
	say "15 секунд, строка в боте — сразу. Проверить: $SCRIPT_NAME status"
	;;
esac
