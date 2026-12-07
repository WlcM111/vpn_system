#!/usr/bin/env bash
# Тестовый платёж через Platega — весь путь оплаты на настоящем счёте.
#
#   scripts/platega_test_payment.sh [--plan monthly_30d] [--timeout-min 25]
#
# Запуск на Центре от root после scripts/connect_platega.sh. Скрипт
# интерактивный: вставляйте его отдельной командой, последней строкой блока.
#
# Тестового режима у Platega нет, поэтому платёж настоящий: по тарифу
# monthly_30d — сумма из PLAN_MONTHLY_PRICE_RUB (89 ₽), покупатель получает
# 30 дней подписки, как при обычной покупке.
#
# Что делает:
#   1. Спрашивает Telegram ID или @username покупателя (он должен хотя бы раз
#      открыть бота) и показывает его текущую подписку.
#   2. Проверяет, что Platega включена в billing-service.
#   3. Отправляет в billing.commands ту же команду, что бот после выбора
#      тарифа и «Способ 1 - рекомендуемый». billing создаёт счёт в Platega, бот
#      присылает покупателю ссылку на оплату; ссылка печатается и здесь.
#   4. Ждёт оплату и показывает каждый шаг: счёт создан → оплачен → подписка
#      продлена → доступ отправлен на ноду; пришёл ли колбэк Platega.

set +x
set -Eeuo pipefail
umask 077

if [ -z "${BASH_VERSINFO:-}" ] || [ "${BASH_VERSINFO[0]}" -lt 4 ]; then
	printf '%s\n' "ОШИБКА: нужен bash 4 или новее." >&2
	exit 1
fi

readonly SCRIPT_NAME="platega_test_payment.sh"
PLAN="monthly_30d"
TIMEOUT_MIN=25
PG_CONTAINER="vpn-platform-postgres"
KAFKA_CONTAINER="vpn-platform-kafka"
BILLING_CONTAINER="vpn-platform-billing-service"
BILLING_LOCAL="${HV_BILLING_LOCAL:-http://127.0.0.1:8082}"
TZ_NAME="Europe/Moscow"

say() { printf '%s\n' "$*" >&2; }
die() {
	say "ОШИБКА: $*"
	exit 1
}
usage() {
	say "Использование: $SCRIPT_NAME [--plan monthly_30d|quarterly_90d|semiannual_180d|annual_360d] [--timeout-min 25]"
}
trap 'say ""; say "Прервано. Счёт, если он создан, остаётся у покупателя в боте."; exit 130' INT TERM HUP

while [ "$#" -gt 0 ]; do
	case "$1" in
	--plan)
		[ "$#" -ge 2 ] || { usage; exit 2; }
		PLAN="$2"
		shift 2
		;;
	--timeout-min)
		[ "$#" -ge 2 ] || { usage; exit 2; }
		TIMEOUT_MIN="$2"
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

case "$PLAN" in
monthly_30d) PRICE_VAR=PLAN_MONTHLY_PRICE_RUB ;;
quarterly_90d) PRICE_VAR=PLAN_QUARTERLY_PRICE_RUB ;;
semiannual_180d) PRICE_VAR=PLAN_SEMIANNUAL_PRICE_RUB ;;
annual_360d) PRICE_VAR=PLAN_ANNUAL_PRICE_RUB ;;
*) usage; die "неизвестный тариф $PLAN" ;;
esac
[[ "$TIMEOUT_MIN" =~ ^[0-9]{1,3}$ ]] && [ "$TIMEOUT_MIN" -ge 1 ] || die "--timeout-min: целое число минут"
command -v docker >/dev/null 2>&1 || die "нужен docker"
command -v curl >/dev/null 2>&1 || die "нужен curl"
for c in "$PG_CONTAINER" "$KAFKA_CONTAINER" "$BILLING_CONTAINER"; do
	[ "$(docker inspect -f '{{.State.Running}}' "$c" 2>/dev/null || true)" = true ] || die "контейнер $c не запущен"
done

psql_c() {
	docker exec -i "$PG_CONTAINER" sh -c 'exec psql -X -q -v ON_ERROR_STOP=1 -At -F "|" -U "$POSTGRES_USER" -d "$POSTGRES_DB" "$@"' psql "$@"
}

# ---------------------------------------------------------------------------
# 1. Покупатель.
# ---------------------------------------------------------------------------

# Текст, вставленный после команды запуска, иначе ушёл бы в ответ на вопрос.
if [ -t 0 ]; then
	while IFS= read -r -t 0.3 _; do :; done
fi

say "════ 1/4 Покупатель"
ans=""
for _ in 1 2 3; do
	[ -t 0 ] && printf '%s' "Telegram ID или @username покупателя (тот, кто будет платить): " >&2
	IFS= read -r ans || die "ввод прерван"
	ans="${ans#"${ans%%[![:space:]]*}"}"
	ans="${ans%"${ans##*[![:space:]]}"}"
	ans="${ans#@}"
	if [[ "$ans" =~ ^[0-9]{1,19}$ ]] || [[ "$ans" =~ ^[A-Za-z0-9_]{4,32}$ ]]; then
		break
	fi
	say "  Нужен числовой Telegram ID или ник из латинских букв, цифр и _."
	ans=""
done
[ -n "$ans" ] || die "покупатель не указан"

if [[ "$ans" =~ ^[0-9]+$ ]]; then
	where="tu.telegram_id = :'v'::bigint"
else
	where="lower(tu.username) = lower(:'v')"
fi
buyer="$(psql_c -v v="$ans" <<SQL
SELECT tu.telegram_id, COALESCE(tu.username, ''), COALESCE(us.status, 'none'),
       COALESCE(to_char(us.expires_at AT TIME ZONE '$TZ_NAME', 'DD.MM.YYYY HH24:MI'), '—')
FROM telegram_users tu
LEFT JOIN user_subscriptions us ON us.telegram_id = tu.telegram_id
WHERE $where
ORDER BY tu.last_seen_at DESC NULLS LAST
LIMIT 2;
SQL
)"
[ -n "$buyer" ] || die "пользователь «$ans» не найден: пусть сначала откроет бота (/start), затем запустите скрипт ещё раз"
[ "$(wc -l <<<"$buyer")" -eq 1 ] || die "ник «$ans» найден у нескольких пользователей — укажите числовой Telegram ID"
IFS='|' read -r TG USERNAME SUB_STATUS SUB_UNTIL <<<"$buyer"
say "  Покупатель: $TG${USERNAME:+ (@$USERNAME)}; подписка: $SUB_STATUS, до $SUB_UNTIL МСК"

# ---------------------------------------------------------------------------
# 2. Platega включена?
# ---------------------------------------------------------------------------

say ""
say "════ 2/4 Platega в billing-service"
code="$(curl -s --noproxy '*' -o /dev/null -m 10 -w '%{http_code}' -X POST -H 'Content-Type: application/json' --data '{}' "$BILLING_LOCAL/webhooks/platega" || true)"
case "$code" in
401) say "  ✓ включена" ;;
503) die "Platega в billing-service выключена — сначала выполните scripts/connect_platega.sh" ;;
*) die "billing-service ответил «${code:-нет ответа}» на проверку колбэка — он запущен?" ;;
esac
PRICE="$(docker exec "$BILLING_CONTAINER" printenv "$PRICE_VAR" 2>/dev/null || true)"
PRICE="${PRICE:-?}"

# ---------------------------------------------------------------------------
# 3. Счёт — той же командой, что отправляет бот.
# ---------------------------------------------------------------------------

say ""
say "════ 3/4 Счёт на оплату"
# Открытый счёт этого покупателя billing не дублирует, а присылает ссылку
# повторно (если ей осталось жить больше 2 минут) — тогда следим за ним.
existing="$(psql_c -v tg="$TG" -v plan="$PLAN" <<'SQL'
SELECT order_id FROM payments
WHERE telegram_id = :'tg'::bigint AND provider = 'platega'
  AND (status IN ('local_creating', 'provider_creating')
       OR (status = 'pending' AND plan_code = :'plan' AND confirmation_url <> ''
           AND expires_at > now() + interval '2 minutes'))
ORDER BY created_at DESC
LIMIT 1;
SQL
)"
CMD_ID="$(cat /proc/sys/kernel/random/uuid)"
ORDER_ID="${existing:-$CMD_ID}"
[ -n "$existing" ] && say "  У покупателя уже есть неоплаченный счёт — billing пришлёт его ссылку повторно."

# Ровно та команда, что публикует бот (internal/tg_bot_gateway/handlers_payment.go):
# ключ — Telegram ID, тело — CreateSubscriptionCheckoutCommand.
json="$(printf '{"type":"billing.create_subscription_checkout","command_id":"%s","telegram_id":%s,"plan_code":"%s","return_url":"https://t.me/vpn_house_bot","payment_provider":"platega"}' "$CMD_ID" "$TG" "$PLAN")"
printf '%s|%s\n' "$TG" "$json" | docker exec -i "$KAFKA_CONTAINER" /opt/kafka/bin/kafka-console-producer.sh \
	--bootstrap-server kafka:9092 --topic billing.commands \
	--property parse.key=true --property key.separator='|' >/dev/null 2>&1 ||
	die "не удалось отправить команду в Kafka (billing.commands)"
say "  Команда отправлена (command_id $CMD_ID), тариф $PLAN, сумма $PRICE ₽"

# ---------------------------------------------------------------------------
# 4. Ожидание оплаты.
# ---------------------------------------------------------------------------

order_row() {
	psql_c -v o="$ORDER_ID" <<SQL
SELECT status, confirmation_url, payment_id,
       COALESCE(to_char(expires_at AT TIME ZONE '$TZ_NAME', 'HH24:MI'), ''),
       COALESCE(to_char(paid_at AT TIME ZONE '$TZ_NAME', 'DD.MM.YYYY HH24:MI:SS'), ''),
       replace(replace(last_error, E'\n', ' '), '|', '/'),
       replace(review_reason, '|', '/'),
       amount_value
FROM payments WHERE order_id = :'o';
SQL
}

say ""
say "════ 4/4 Оплата (ожидание до $TIMEOUT_MIN мин)"
deadline=$(($(date +%s) + TIMEOUT_MIN * 60))
last=""
status=""
PAYMENT_ID=""
while :; do
	row="$(order_row || true)"
	IFS='|' read -r status url pid until paid_at last_error review amount <<<"$row"
	status="${status:-нет}"
	if [ "$status" != "$last" ]; then
		case "$status" in
		нет) say "  … ждём, пока billing примет команду" ;;
		local_creating | provider_creating) say "  … счёт создаётся в Platega" ;;
		pending)
			say "  ✓ Счёт создан: $amount ₽, ссылка действует до $until МСК"
			say ""
			say "    ОПЛАТИТЕ ПО ССЫЛКЕ (она же пришла покупателю в бот):"
			say "    $url"
			say ""
			say "  … ждём подтверждения оплаты от Platega"
			;;
		succeeded)
			PAYMENT_ID="$pid"
			say "  ✓ Оплата подтверждена: $paid_at МСК, транзакция $pid"
			break
			;;
		create_failed) die "Platega отказала в создании счёта: ${last_error:-причина не записана}" ;;
		create_unknown) die "исход создания счёта неизвестен (таймаут или ошибка Platega): ${last_error:-—}. Счёт по этому заказу повторно не создаётся; запустите скрипт ещё раз" ;;
		canceled) die "счёт отменён или истёк без оплаты (Platega: CANCELED). Запустите скрипт ещё раз и оплатите в течение 15 минут" ;;
		review_required) die "заказ требует ручной проверки: ${review:-—} (см. docs/payments-platega.md, «Ручные действия»)" ;;
		*) die "заказ в статусе $status: ${review:-${last_error:-—}}" ;;
		esac
		last="$status"
	fi
	[ "$(date +%s)" -lt "$deadline" ] || die "оплата не подтверждена за $TIMEOUT_MIN мин (статус: $status). Если оплата прошла, воркер сверки подтвердит её сам — проверьте позже: SELECT status FROM payments WHERE order_id = '$ORDER_ID';"
	sleep 3
done

# Колбэк Platega.
callbacks="$(psql_c -v p="$PAYMENT_ID" <<SQL
SELECT event_type, to_char(received_at AT TIME ZONE '$TZ_NAME', 'HH24:MI:SS')
FROM billing_webhook_events WHERE provider = 'platega' AND payment_id = :'p'
ORDER BY received_at;
SQL
)"
if [ -n "$callbacks" ]; then
	while IFS='|' read -r ev at; do say "  ✓ Колбэк Platega: $ev в $at МСК"; done <<<"$callbacks"
else
	# Домен Центра — из анонса внешнего листенера Kafka (EXTERNAL://домен:19092),
	# как в connect_platega.sh.
	dom="$(docker inspect -f '{{range .Config.Env}}{{println .}}{{end}}' "$KAFKA_CONTAINER" 2>/dev/null |
		sed -n 's/^KAFKA_ADVERTISED_LISTENERS=//p' | tr ',' '\n' |
		sed -n 's#^ *EXTERNAL://\(.*\):[0-9][0-9]*$#\1#p' | head -n1 || true)"
	say "  ! Колбэк Platega не приходил — оплату подтвердил воркер сверки. Укажите в ЛК Platega"
	say "    (Настройки → Callback URLs) адрес https://${dom:-<домен Центра>}/webhooks/platega."
fi

# Начисление подписки (user-subscription-service) — по payment_id ровно один раз.
grant=""
for _ in $(seq 1 45); do
	grant="$(psql_c -v tg="$TG" -v p="$PAYMENT_ID" <<SQL
SELECT g.duration_days, to_char(g.effective_until AT TIME ZONE '$TZ_NAME', 'DD.MM.YYYY HH24:MI'),
       us.status, to_char(us.expires_at AT TIME ZONE '$TZ_NAME', 'DD.MM.YYYY HH24:MI')
FROM subscription_grants g
JOIN user_subscriptions us ON us.telegram_id = g.telegram_id
WHERE g.telegram_id = :'tg'::bigint AND g.source = 'paid' AND g.business_key = :'p';
SQL
)"
	[ -n "$grant" ] && break
	sleep 2
done
[ -n "$grant" ] || die "оплата подтверждена, но подписка за 90 с не начислена — проверьте user-subscription-service (docker logs vpn-platform-user-subscription-service)"
IFS='|' read -r g_days g_until s_status s_until <<<"$grant"
say "  ✓ Подписка продлена на $g_days дн. (начисление до $g_until МСК): статус $s_status, действует до $s_until МСК"

# Доступ на нодах (оркестратор → node agent → отчёт о синхронизации).
sync=""
for _ in $(seq 1 45); do
	sync="$(psql_c -v tg="$TG" -v o="$ORDER_ID" <<'SQL'
SELECT r.node_id, r.success, replace(r.error, '|', '/')
FROM vpn_node_sync_results r
WHERE r.telegram_id = :'tg'::bigint
  AND r.created_at >= (SELECT paid_at FROM payments WHERE order_id = :'o')
ORDER BY r.id DESC
LIMIT 5;
SQL
)"
	[ -n "$sync" ] && break
	sleep 2
done
sync_state=none
if [ -n "$sync" ]; then
	sync_state=ok
	while IFS='|' read -r node ok err; do
		if [ "$ok" = t ]; then
			say "  ✓ Доступ применён на ноде $node"
		else
			say "  ✗ Нода $node: ${err:-ошибка без текста}"
			sync_state=fail
		fi
	done <<<"$sync"
else
	say "  ! Отчёт ноды о синхронизации за 90 с не пришёл — доступ досинхронизирует сверка оркестратора (до 10 мин)."
fi

say ""
case "$sync_state" in
ok) say "Тестовый платёж прошёл: Platega → billing → подписка → нода." ;;
none) say "Тестовый платёж прошёл: Platega → billing → подписка. Отчёта ноды не дождались — см. строку «!» выше." ;;
*) die "оплата прошла и подписка продлена, но нода сообщила об ошибке (см. «✗» выше)." ;;
esac
