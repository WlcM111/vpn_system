#!/usr/bin/env bash
# Сообщение всем пользователям бота.
#
# 1. Пробное сообщение — себе. Без него рассылка не начнётся:
#      ./scripts/broadcast.sh --name news-2027-01 --message-file scripts/broadcasts/news-2027-01.html \
#          --site-button "🌐 Открыть сайт" --until 2027-01-10 --test @ваше_имя
# 2. Всем — та же команда без --test:
#      ./scripts/broadcast.sh --name news-2027-01 --message-file … --site-button … --until 2027-01-10
# 3. Ход и итог:
#      ./scripts/broadcast.sh --name news-2027-01 --status
#    Остановить:
#      ./scripts/broadcast.sh --name news-2027-01 --stop
#
# Получатели — все, кто хоть раз писал боту (telegram_users). Скрипт записывает
# их в базу, а отправляет бот: до 20 сообщений в секунду, с продолжением после
# перезапуска. Одному человеку — не больше одного сообщения за рассылку, сколько
# раз ни запускай: повторный запуск добавит только тех, кто появился позже, и
# продолжит остановленное. После --until ничего не отправляется.
#
# Текст — HTML Telegram: <b>, <i>, <a href="…">; до 3500 знаков. Кнопки под ним:
# --buy-button открывает выбор тарифа, --site-button — сайт.
#
# Сообщение об акции (scripts/purchase_bonus.sh) берёт её условия из базы: в
# тексте пишут {promo_days} и {promo_until}. Пока акция не включена, такая
# рассылка не начнётся; --until не нужен — последний день тот же, что у акции.
# Подробнее — docs/broadcast.md. Секреты не нужны и не выводятся.

set +x
set -Eeuo pipefail
umask 077

readonly SCRIPT_NAME="broadcast.sh"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

NAME=""
MESSAGE_FILE=""
MESSAGE=""
BUTTON=""
SITE_BUTTON=""
UNTIL=""
TEST=""
MODE=send
DRY_RUN=0
PG_CONTAINER=""
TEST_TIMEOUT="${BROADCAST_TEST_TIMEOUT:-60}"
POLL="${BROADCAST_POLL:-5}"

say() { printf '%s\n' "$*" >&2; }
die() {
	say "ОШИБКА: $*"
	exit 1
}
usage() {
	say "Использование:"
	say "  $SCRIPT_NAME --name ИМЯ --message-file ФАЙЛ --until ГГГГ-ММ-ДД [--buy-button ТЕКСТ] [--site-button ТЕКСТ] --test @имя|TELEGRAM_ID"
	say "  $SCRIPT_NAME --name ИМЯ --message-file ФАЙЛ --until ГГГГ-ММ-ДД [--buy-button ТЕКСТ] [--site-button ТЕКСТ] [--dry-run]"
	say "  $SCRIPT_NAME --name ИМЯ --status | --stop"
	say "ИМЯ — строчные латинские буквы, цифры и . _ - (до 48 символов). Одно имя — одна рассылка."
}

while [ "$#" -gt 0 ]; do
	case "$1" in
	--name | --message-file | --buy-button | --site-button | --until | --test | --postgres-container)
		[ "$#" -ge 2 ] || {
			usage
			exit 2
		}
		case "$1" in
		--name) NAME="$2" ;;
		--message-file) MESSAGE_FILE="$2" ;;
		--buy-button) BUTTON="$2" ;;
		--site-button) SITE_BUTTON="$2" ;;
		--until) UNTIL="$2" ;;
		--test) TEST="$2" MODE=test ;;
		--postgres-container) PG_CONTAINER="$2" ;;
		esac
		shift 2
		;;
	--status | --stop)
		MODE="${1#--}"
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

[[ "$NAME" =~ ^[a-z0-9][a-z0-9._-]{0,47}$ ]] || {
	usage
	die "неверное или пустое --name"
}
command -v docker >/dev/null 2>&1 || die "нужен docker"

if [ "$MODE" = send ] || [ "$MODE" = test ]; then
	[ -f "$MESSAGE_FILE" ] && [ -r "$MESSAGE_FILE" ] || die "нет файла с текстом: ${MESSAGE_FILE:-(--message-file не указан)}"
	command -v python3 >/dev/null 2>&1 || die "нужен python3"
	MESSAGE="$(cat -- "$MESSAGE_FILE")"
	# У сообщения об акции срок известен: он берётся из её условий.
	[[ "$UNTIL" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ || (-z "$UNTIL" && "$MESSAGE" == *'{promo_'*) ]] ||
		die "--until: последний день, когда сообщение ещё нужно, в виде ГГГГ-ММ-ДД"
	printf '%s' "$MESSAGE" | python3 -I -c '
import sys
raw = sys.stdin.buffer.read()
try:
    text = raw.decode("utf-8")
except UnicodeDecodeError:
    sys.exit("текст не в UTF-8")
if not text.strip():
    sys.exit("текст пустой")
if len(text) > 3500:
    sys.exit(f"текст длиннее 3500 знаков: {len(text)}")
' || die "сообщение не прошло проверку"
	[ "${#BUTTON}" -le 60 ] || die "--buy-button длиннее 60 знаков"
	[ "${#SITE_BUTTON}" -le 60 ] || die "--site-button длиннее 60 знаков"
fi
if [ "$MODE" = test ] && ! [[ "$TEST" =~ ^@?[A-Za-z][A-Za-z0-9_]{3,31}$ || "$TEST" =~ ^[0-9]{1,16}$ ]]; then
	die "--test: имя в Telegram (@имя) или числовой Telegram ID"
fi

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
STAMP="$(date -u +%Y%m%dt%H%M%S)-$$" # пробных сообщений в одну секунду может быть несколько
psql_run() { # SQL со stdin; переменные psql — аргументами
	# shellcheck disable=SC2016 # переменные раскрывает оболочка контейнера
	docker exec -i "$PG_CONTAINER" sh -c \
		'exec psql -X -q -At -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "${POSTGRES_DB:-$POSTGRES_USER}" "$@"' psql \
		-v name="$NAME" -v message="$MESSAGE" -v button="$BUTTON" -v site_button="$SITE_BUTTON" \
		-v until="$UNTIL" -v test="$TEST" -v stamp="$STAMP" "$@"
}

[ "$(printf "SELECT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = to_regclass('bot_broadcasts') AND attname = 'site_button');\n" | psql_run)" = t ] ||
	die "база не готова к рассылке: сначала обновите сервисы (docs/broadcast.md)"

# ход: состояние|всего|отправлено|недоступны|ответ потерян|срок вышел|осталось|ошибка
progress() { # имя рассылки
	psql_run -v which="$1" <<'SQL'
SELECT b.status, count(r.*),
       count(*) FILTER (WHERE r.status = 'sent'), count(*) FILTER (WHERE r.status = 'rejected'),
       count(*) FILTER (WHERE r.status = 'uncertain'), count(*) FILTER (WHERE r.status = 'expired'),
       count(*) FILTER (WHERE r.status IN ('pending', 'sending')), b.error
FROM bot_broadcasts b LEFT JOIN bot_broadcast_recipients r ON r.broadcast = b.name
WHERE b.name = :'which' GROUP BY b.name;
SQL
}
report() { # строка progress
	IFS='|' read -r state total sent rejected uncertain expired left error <<<"$1"
	case "$state" in
	active) say "Рассылка идёт." ;;
	stopped) say "Рассылка остановлена${error:+: само сообщение не отправляется ($error)}." ;;
	"done") say "Рассылка закончена." ;;
	esac
	say "  всего получателей:          $total"
	say "  отправлено:                 $sent"
	say "  недоступны (бот отключён):  $rejected"
	[ "$uncertain" = 0 ] || say "  ответ Telegram потерян:     $uncertain (могло дойти, повтора не будет)"
	[ "$expired" = 0 ] || say "  не успели до срока:         $expired"
	say "  осталось:                   $left"
}

if [ "$MODE" = status ]; then
	line="$(progress "$NAME")"
	[ -n "$line" ] || die "рассылки «$NAME» нет"
	report "$line"
	exit 0
fi
if [ "$MODE" = stop ]; then
	stopped="$(printf "UPDATE bot_broadcasts SET status = 'stopped', updated_at = now() WHERE name = :'name' AND status = 'active' RETURNING 1;\n" | psql_run)"
	[ -n "$stopped" ] || die "рассылка «$NAME» сейчас не идёт"
	say "Остановлено. Продолжить — та же команда, что для отправки."
	report "$(progress "$NAME")"
	exit 0
fi

# Условия акции подставляются в текст из базы: сообщение не разойдётся с тем, что
# видно на сайте и что начислится после оплаты.
if [[ "$MESSAGE" == *'{promo_'* ]]; then
	terms="$(
		psql_run <<'SQL'
SELECT to_char(last_day, 'FMDD') || chr(160) || (ARRAY['января', 'февраля', 'марта', 'апреля', 'мая', 'июня',
           'июля', 'августа', 'сентября', 'октября', 'ноября', 'декабря'])[extract(month FROM last_day)::int],
       CASE WHEN low = high THEN low || chr(160) || 'дней' ELSE 'от ' || low || ' до ' || high || chr(160) || 'дней' END,
       last_day
FROM (SELECT ((ends_at - interval '1 second') AT TIME ZONE INTERVAL '03:00')::date AS last_day,
             LEAST(monthly_days, quarterly_days, semiannual_days, annual_days) AS low,
             GREATEST(monthly_days, quarterly_days, semiannual_days, annual_days) AS high
      FROM purchase_bonuses WHERE starts_at <= now() AND now() < ends_at) t;
SQL
	)" || die "не удалось прочитать условия акции"
	[ -n "$terms" ] || die "в тексте — условия акции, а она не включена. Сначала включите её: scripts/purchase_bonus.sh on …"
	IFS='|' read -r promo_until promo_days promo_last <<<"$terms"
	MESSAGE="${MESSAGE//'{promo_until}'/"$promo_until"}"
	MESSAGE="${MESSAGE//'{promo_days}'/"$promo_days"}"
	[[ "$MESSAGE" != *'{promo_'* ]] || die "в тексте неизвестная подстановка: есть только {promo_until} и {promo_days}"
	UNTIL="${UNTIL:-$promo_last}"
	[[ ! "$UNTIL" > "$promo_last" ]] || die "акция закончится раньше: её последний день — $promo_last"
fi

valid="$(printf "SELECT :'until'::date >= (now() AT TIME ZONE INTERVAL '03:00')::date;\n" | psql_run)" || die "дата «$UNTIL» не существует"
[ "$valid" = t ] || die "день $UNTIL уже прошёл"

say "Сообщение:"
say "-----"
say "$MESSAGE"
[ -z "$BUTTON" ] || say "[ $BUTTON ]"
[ -z "$SITE_BUTTON" ] || say "[ $SITE_BUTTON ]"
say "-----"
say "Последний день отправки: ${UNTIL:8:2}.${UNTIL:5:2}.${UNTIL:0:4}, по Москве."

if [ "$MODE" = test ]; then
	chat="$(
		psql_run <<'SQL'
SELECT telegram_id FROM telegram_users
WHERE telegram_id::text = :'test' OR lower(username) = lower(ltrim(:'test', '@'))
ORDER BY last_seen_at DESC NULLS LAST LIMIT 1;
SQL
	)"
	[ -n "$chat" ] || die "бот не знает $TEST: напишите ему /start из этого аккаунта и повторите"
	test_name="$NAME:test:$STAMP"
	psql_run -v which="$test_name" -v chat="$chat" <<'SQL'
BEGIN;
INSERT INTO bot_broadcasts (name, message, buy_button, site_button, expires_at)
VALUES (:'which', :'message', :'button', :'site_button', now() + interval '10 minutes');
INSERT INTO bot_broadcast_recipients (broadcast, telegram_id) VALUES (:'which', :chat);
COMMIT;
SQL
	say "Пробное сообщение для $TEST поставлено, жду отправки…"
	deadline=$((SECONDS + TEST_TIMEOUT))
	while :; do
		line="$(progress "$test_name")"
		IFS='|' read -r state _ sent rejected uncertain _ _ error <<<"$line"
		[ "$state" = active ] || break
		[ "$SECONDS" -lt "$deadline" ] ||
			die "бот не взял сообщение за $TEST_TIMEOUT с. Обновлён ли он и запущен ли? Журнал: docker logs vpn-platform-tg-bot-gateway --tail 50"
		sleep 1
	done
	if [ "$sent" = 1 ]; then
		say "Отправлено. Проверьте сообщение и кнопки в чате с ботом, затем запустите ту же команду без --test."
		exit 0
	fi
	[ -z "$error" ] || die "само сообщение не отправляется: $error"
	[ "$rejected" = 0 ] || die "Telegram отказал: этот аккаунт отключил бота"
	die "ответ Telegram потерян: проверьте чат и при необходимости повторите пробную отправку (${uncertain:-0})"
fi

# Сначала пробное сообщение: ошибка в тексте или кнопке обнаружится на нём.
tested="$(
	psql_run <<'SQL'
SELECT count(*) FROM bot_broadcasts b JOIN bot_broadcast_recipients r ON r.broadcast = b.name
WHERE b.name LIKE replace(:'name', '_', '\_') || ':test:%' AND r.status = 'sent'
  AND b.message = :'message' AND b.buy_button = :'button' AND b.site_button = :'site_button';
SQL
)"
[ "$tested" -gt 0 ] || [ "$DRY_RUN" = 1 ] ||
	die "этот текст ещё не проверен. Отправьте его себе: добавьте к команде --test @ваше_имя"

counts="$(
	psql_run <<'SQL'
SELECT count(*), count(*) FILTER (WHERE EXISTS (
           SELECT 1 FROM bot_broadcast_recipients r
           WHERE r.broadcast = :'name' AND r.telegram_id = u.telegram_id AND r.status <> 'pending')),
       COALESCE((SELECT status FROM bot_broadcasts WHERE name = :'name'), '')
FROM telegram_users u;
SQL
)"
IFS='|' read -r all already state <<<"$counts"
todo=$((all - already))
say "Пользователей бота: $all. Получат сообщение: $todo${state:+ (уже обработано: $already)}."
[ "$tested" -gt 0 ] || say "Этот текст ещё не проверен: перед рассылкой нужен --test @ваше_имя."
if [ "$DRY_RUN" = 1 ]; then
	say "Режим --dry-run: ничего не отправлено."
	exit 0
fi
[ "$todo" -gt 0 ] || {
	say "Отправлять некому."
	exit 0
}

if [ -t 0 ]; then printf 'Чтобы отправить сообщение %s получателям, введите число %s: ' "$todo" "$todo" >&2; fi
answer=""
IFS= read -r answer || true
[ "$answer" = "$todo" ] || die "введено «$answer», ожидалось $todo — ничего не отправлено"

psql_run <<'SQL'
BEGIN;
INSERT INTO bot_broadcasts (name, message, buy_button, site_button, expires_at)
VALUES (:'name', :'message', :'button', :'site_button', (:'until'::date + 1)::timestamp AT TIME ZONE INTERVAL '03:00')
ON CONFLICT (name) DO UPDATE
SET message = EXCLUDED.message, buy_button = EXCLUDED.buy_button, site_button = EXCLUDED.site_button,
    expires_at = EXCLUDED.expires_at, status = 'active', error = '', updated_at = now();
INSERT INTO bot_broadcast_recipients (broadcast, telegram_id)
SELECT :'name', telegram_id FROM telegram_users
ON CONFLICT (broadcast, telegram_id) DO NOTHING;
COMMIT;
SQL
say "Рассылка началась. Окно можно закрыть: отправляет бот. Ход — $SCRIPT_NAME --name $NAME --status"
while :; do
	sleep "$POLL"
	line="$(progress "$NAME")"
	IFS='|' read -r state total sent rejected _ _ left _ <<<"$line"
	say "  отправлено $sent, недоступны $rejected, осталось $left из $total"
	[ "$state" = active ] || break
done
say ""
report "$line"
[ "$state" = "done" ] || exit 3
