#!/usr/bin/env bash
# Сообщение всем пользователям бота.
#
# 1. Пробное сообщение — себе. Без него рассылка не начнётся:
#      ./scripts/broadcast.sh --name newyear-2027 --message-file scripts/broadcasts/newyear-2027.html \
#          --buy-button "🎁 Выбрать тариф" --until 2027-01-03 --test @ваше_имя
# 2. Всем — та же команда без --test:
#      ./scripts/broadcast.sh --name newyear-2027 --message-file … --buy-button … --until 2027-01-03
# 3. Ход и итог:
#      ./scripts/broadcast.sh --name newyear-2027 --status
#    Остановить:
#      ./scripts/broadcast.sh --name newyear-2027 --stop
#
# Получатели — все, кто хоть раз писал боту (telegram_users). Скрипт записывает
# их в базу, а отправляет бот: до 20 сообщений в секунду, с продолжением после
# перезапуска. Одному человеку — не больше одного сообщения за рассылку, сколько
# раз ни запускай: повторный запуск добавит только тех, кто появился позже, и
# продолжит остановленное. После --until ничего не отправляется.
#
# Текст — HTML Telegram: <b>, <i>, <a href="…">; до 3500 знаков. --buy-button —
# кнопка под сообщением, которая открывает выбор тарифа.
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
	say "  $SCRIPT_NAME --name ИМЯ --message-file ФАЙЛ --until ГГГГ-ММ-ДД [--buy-button ТЕКСТ] --test @имя|TELEGRAM_ID"
	say "  $SCRIPT_NAME --name ИМЯ --message-file ФАЙЛ --until ГГГГ-ММ-ДД [--buy-button ТЕКСТ] [--dry-run]"
	say "  $SCRIPT_NAME --name ИМЯ --status | --stop"
	say "ИМЯ — строчные латинские буквы, цифры и . _ - (до 48 символов). Одно имя — одна рассылка."
}

while [ "$#" -gt 0 ]; do
	case "$1" in
	--name | --message-file | --buy-button | --until | --test | --postgres-container)
		[ "$#" -ge 2 ] || {
			usage
			exit 2
		}
		case "$1" in
		--name) NAME="$2" ;;
		--message-file) MESSAGE_FILE="$2" ;;
		--buy-button) BUTTON="$2" ;;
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
	[[ "$UNTIL" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] || die "--until: последний день, когда сообщение ещё нужно, в виде ГГГГ-ММ-ДД"
	command -v python3 >/dev/null 2>&1 || die "нужен python3"
	MESSAGE="$(cat -- "$MESSAGE_FILE")"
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
		-v name="$NAME" -v message="$MESSAGE" -v button="$BUTTON" -v until="$UNTIL" -v test="$TEST" -v stamp="$STAMP" "$@"
}

[ "$(printf "SELECT to_regclass('bot_broadcast_recipients') IS NOT NULL;\n" | psql_run)" = t ] ||
	die "в базе нет таблиц рассылки: сначала обновите сервисы (docs/broadcast.md)"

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
	stopped) say "Рассылка остановлена${error:+: Telegram не принял сообщение ($error)}." ;;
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

valid="$(printf "SELECT :'until'::date >= (now() AT TIME ZONE INTERVAL '03:00')::date;\n" | psql_run)" || die "дата «$UNTIL» не существует"
[ "$valid" = t ] || die "день $UNTIL уже прошёл"

say "Сообщение:"
say "-----"
say "$MESSAGE"
[ -z "$BUTTON" ] || say "[ $BUTTON ]"
say "-----"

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
INSERT INTO bot_broadcasts (name, message, buy_button, expires_at)
VALUES (:'which', :'message', :'button', now() + interval '10 minutes');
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
		say "Отправлено. Проверьте сообщение и кнопку в чате с ботом, затем запустите ту же команду без --test."
		exit 0
	fi
	[ -z "$error" ] || die "Telegram не принял сообщение: $error"
	[ "$rejected" = 0 ] || die "Telegram отказал: этот аккаунт отключил бота"
	die "ответ Telegram потерян: проверьте чат и при необходимости повторите пробную отправку (${uncertain:-0})"
fi

# Сначала пробное сообщение: ошибка в тексте или кнопке обнаружится на нём.
tested="$(
	psql_run <<'SQL'
SELECT count(*) FROM bot_broadcasts b JOIN bot_broadcast_recipients r ON r.broadcast = b.name
WHERE b.name LIKE replace(:'name', '_', '\_') || ':test:%' AND r.status = 'sent'
  AND b.message = :'message' AND b.buy_button = :'button';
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
INSERT INTO bot_broadcasts (name, message, buy_button, expires_at)
VALUES (:'name', :'message', :'button', (:'until'::date + 1)::timestamp AT TIME ZONE INTERVAL '03:00')
ON CONFLICT (name) DO UPDATE
SET message = EXCLUDED.message, buy_button = EXCLUDED.buy_button, expires_at = EXCLUDED.expires_at,
    status = 'active', error = '', updated_at = now();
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
