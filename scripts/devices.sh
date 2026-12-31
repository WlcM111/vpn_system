#!/usr/bin/env bash
# Устройства подписок: сводка, устройства одного человека, срок общего ключа.
#
#   ./scripts/devices.sh status
#   ./scripts/devices.sh show 123456789        # номер аккаунта, @имя или почта
#   ./scripts/devices.sh deadline 2027-02-15   # до какого дня работает общий ключ
#
# Общий ключ — тот, которым раньше пользовались все устройства человека. Пока он
# работает, приложения успевают обновить подписку и получить свои ключи. Срок
# можно продлить, пока он не вышел; сдвинуть раньше — тоже.
#
# Отключают, возвращают и убирают устройства сами владельцы — в боте и на сайте.
# Правила — docs/devices.md. Секреты не нужны, личные ссылки не выводятся.

set +x
set -Eeuo pipefail

readonly SCRIPT_NAME="devices.sh"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
PG_CONTAINER=""

say() { printf '%s\n' "$*" >&2; }
die() {
	say "ОШИБКА: $*"
	exit 1
}
usage() {
	say "Использование:"
	say "  $SCRIPT_NAME status                 сводка по всем"
	say "  $SCRIPT_NAME show КТО               устройства человека: номер аккаунта, @имя или почта"
	say "  $SCRIPT_NAME deadline ГГГГ-ММ-ДД    последний день прежнего общего ключа"
	say "Общее: [--postgres-container ИМЯ]"
}

COMMAND="${1:-}"
[ "$#" -eq 0 ] || shift
ARG=""
case "$COMMAND" in
status) ;;
show | deadline)
	[ "$#" -ge 1 ] || {
		usage
		exit 2
	}
	ARG="$1"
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
while [ "$#" -gt 0 ]; do
	case "$1" in
	--postgres-container)
		[ "$#" -ge 2 ] || {
			usage
			exit 2
		}
		PG_CONTAINER="$2"
		shift 2
		;;
	*)
		usage
		exit 2
		;;
	esac
done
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
[ "$(printf "SELECT to_regclass('subscription_devices') IS NOT NULL;\n" | psql_run -At)" = t ] ||
	die "в базе нет таблицы subscription_devices: сначала обновите сервисы (docs/devices.md)"

case "$COMMAND" in
status)
	psql_run >&2 <<'SQL'
\pset footer off
\pset null '—'
SELECT CASE WHEN shared_until > now()
            THEN 'Общий ключ работает до ' || to_char((shared_until - interval '1 second') AT TIME ZONE INTERVAL '03:00', 'DD.MM.YYYY HH24:MI') || ' по Москве.'
            ELSE 'Срок общего ключа вышел ' || to_char(shared_until AT TIME ZONE INTERVAL '03:00', 'DD.MM.YYYY') || '.' END ||
       ' Им ещё пользуются: ' || (
           SELECT count(*) FROM subscription_devices
           WHERE kind = 'shared' AND status = 'active' AND last_traffic_at > now() - interval '7 days') || ' (трафик за 7 дней)' AS line
FROM subscription_device_policy WHERE id = 1 \gset
\echo :line
\echo
\echo 'Устройства:'
SELECT CASE status WHEN 'active' THEN 'подключено' WHEN 'waiting' THEN 'ждёт места' WHEN 'blocked' THEN 'отключено владельцем' END AS "состояние",
       count(*) AS "сколько", count(DISTINCT account_id) AS "аккаунтов"
FROM subscription_devices WHERE kind = 'app' AND status <> 'retired' GROUP BY status ORDER BY min(array_position(ARRAY['active', 'waiting', 'blocked'], status));
\echo 'Сколько устройств подключено у одного аккаунта:'
SELECT n AS "устройств", count(*) AS "аккаунтов" FROM (
    SELECT count(*) AS n FROM subscription_devices WHERE kind = 'app' AND status = 'active' GROUP BY account_id) t
GROUP BY n ORDER BY n;
\echo 'Платные места (сверх пяти):'
SELECT count(*) AS "мест", count(DISTINCT account_id) AS "аккаунтов", count(*) FILTER (WHERE renew) AS "войдут в следующую оплату"
FROM subscription_device_places WHERE paid_until > now();
\echo 'За 7 дней:'
SELECT count(*) FILTER (WHERE action = 'connected') AS "подключений", count(*) FILTER (WHERE action = 'disconnected') AS "отключений",
       count(*) FILTER (WHERE action = 'restored') AS "возвращений", count(*) FILTER (WHERE action = 'limit_notice') AS "писем «мест нет»",
       count(*) FILTER (WHERE action = 'place_paid') AS "оплат мест и тарифов с местами"
FROM subscription_device_log WHERE at > now() - interval '7 days';
SQL
	;;
show)
	[[ "$ARG" =~ ^@?[A-Za-z0-9._%+@-]{1,254}$ ]] || die "«$ARG» — не номер, не @имя и не почта"
	account="$(psql_run -At -v who="$ARG" <<'SQL'
SELECT string_agg(DISTINCT COALESCE(a.merged_into, a.account_id)::text, ' ') FROM accounts a
LEFT JOIN telegram_users u ON u.telegram_id = a.telegram_id
WHERE a.account_id::text = :'who' OR a.telegram_id::text = :'who' OR lower(a.email) = lower(:'who')
   OR lower(u.username) = lower(ltrim(:'who', '@'));
SQL
	)"
	[ -n "$account" ] || die "аккаунт «$ARG» не найден"
	[[ "$account" != *" "* ]] || die "«$ARG» подходит нескольким аккаунтам: $account. Укажите номер."
	psql_run -v id="$account" >&2 <<'SQL'
\pset footer off
\pset null '—'
SELECT format('Аккаунт %s%s%s. Подписка: %s%s. Мест: 5%s.', a.account_id,
              COALESCE(' (@' || NULLIF(u.username, '') || ')', ''), COALESCE(', ' || a.email, ''), COALESCE(s.status, 'none'),
              COALESCE(' до ' || to_char(s.expires_at AT TIME ZONE INTERVAL '03:00', 'DD.MM.YYYY HH24:MI'), ''),
              COALESCE((SELECT ' + ' || count(*) || ' платных' FROM subscription_device_places p
                        WHERE p.account_id = a.account_id AND p.paid_until > now() HAVING count(*) > 0), '')) AS line
FROM accounts a LEFT JOIN telegram_users u ON u.telegram_id = a.telegram_id
LEFT JOIN user_subscriptions s ON s.telegram_id = a.account_id
WHERE a.account_id = :id \gset
\echo :line
\echo
\echo 'Устройства (время — московское):'
SELECT id AS "№", CASE WHEN kind = 'shared' THEN 'прежний общий ключ' ELSE COALESCE(NULLIF(concat_ws(' ', NULLIF(model, ''), NULLIF(os, ''), NULLIF(os_version, '')), ''), 'без названия') END AS "устройство",
       NULLIF(concat_ws(' ', NULLIF(app, ''), NULLIF(app_version, '')), '') AS "приложение", upper(left(hwid_hash, 4)) AS "код",
       CASE status WHEN 'active' THEN 'подключено' WHEN 'waiting' THEN 'ждёт места' WHEN 'blocked' THEN 'отключено' ELSE 'отслужил' END
           || CASE status_reason WHEN 'limit' THEN ': мест нет' WHEN 'displaced' THEN ': место кончилось' WHEN 'rotated' THEN ': ссылка перевыпущена'
                                 WHEN 'trial_used' THEN ': пробный уже был' WHEN 'deadline' THEN ': вышел срок' ELSE '' END AS "состояние",
       to_char(added_at AT TIME ZONE INTERVAL '03:00', 'DD.MM.YY HH24:MI') AS "добавлено",
       to_char(last_seen_at AT TIME ZONE INTERVAL '03:00', 'DD.MM.YY HH24:MI') AS "обновляло подписку",
       to_char(last_traffic_at AT TIME ZONE INTERVAL '03:00', 'DD.MM.YY HH24:MI') AS "трафик"
FROM subscription_devices WHERE account_id = :id ORDER BY status <> 'active', added_at NULLS LAST, id;
\echo 'Платные места:'
SELECT id AS "№", to_char(paid_until AT TIME ZONE INTERVAL '03:00', 'DD.MM.YY HH24:MI') AS "оплачено до",
       CASE WHEN renew THEN 'да' ELSE 'нет, убрано' END AS "войдёт в следующую оплату", created_payment_id AS "первый платёж"
FROM subscription_device_places WHERE account_id = :id AND paid_until > now() - interval '30 days' ORDER BY paid_until, id;
\echo 'Последние действия:'
SELECT to_char(at AT TIME ZONE INTERVAL '03:00', 'DD.MM.YY HH24:MI') AS "когда", action AS "что", device_id AS "устройство", actor AS "откуда", details AS "подробности"
FROM subscription_device_log WHERE account_id = :id ORDER BY at DESC, id DESC LIMIT 15;
SQL
	;;
deadline)
	[[ "$ARG" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] || die "день — в виде ГГГГ-ММ-ДД, например 2027-02-15"
	verdict="$(psql_run -At -v day="$ARG" <<'SQL'
SELECT CASE WHEN shared_until <= now() THEN 'over'
            WHEN :'day'::date <= (now() AT TIME ZONE INTERVAL '03:00')::date THEN 'past'
            WHEN :'day'::date > (now() AT TIME ZONE INTERVAL '03:00')::date + 366 THEN 'far' ELSE 'ok' END
FROM subscription_device_policy WHERE id = 1;
SQL
	)" || die "дата «$ARG» не существует"
	case "$verdict" in
	ok) ;;
	over) die "срок уже вышел, общие ключи отключены: сменой даты их не вернуть. Людям нужно обновить подписку в приложении." ;;
	past) die "нужен день не раньше завтрашнего" ;;
	far) die "до $ARG больше года — проверьте дату" ;;
	*) die "не удалось прочитать срок" ;;
	esac
	psql_run -v day="$ARG" <<'SQL'
UPDATE subscription_device_policy SET shared_until = (:'day'::date + 1)::timestamp AT TIME ZONE INTERVAL '03:00' WHERE id = 1;
SQL
	say "Общий ключ работает по ${ARG:8:2}.${ARG:5:2}.${ARG:0:4} включительно (по Москве). Перезапускать ничего не нужно."
	;;
esac
