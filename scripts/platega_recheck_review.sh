#!/usr/bin/env bash
# Вернуть заказы Platega из ручной проверки на сверку и дождаться решения.
#
#   scripts/platega_recheck_review.sh [--reason amount_mismatch] [--wait-sec 180] [--dry-run]
#
# Это команда из docs/payments-platega.md («Ручные действия») для всех
# заказов review_required с одной причиной:
#   1. Проверяет, что billing-service здоров и запущен после последнего
#      изменения проверки (internal/billing/platega/machine.go): иначе старая
#      проверка снова отправит заказы на ручную проверку.
#   2. Показывает заказы и статус каждой транзакции у Platega (только GET) —
#      что с заказом сделает воркер сверки.
#   3. Возвращает заказы на сверку (status='pending', next_check_at=now()).
#   4. Ждёт решения воркера и начисления подписки, показывает итог: заказы,
#      подписки покупателей, сообщения бота.
#
# Подписку выдаёт обычный путь (billing → user-subscription → ноды), ровно
# один раз на транзакцию. Telegram ID в выводе сокращены до 4 цифр.

set +x
set -Eeuo pipefail
umask 077

if [ -z "${BASH_VERSINFO:-}" ] || [ "${BASH_VERSINFO[0]}" -lt 4 ]; then
	printf '%s\n' "ОШИБКА: нужен bash 4 или новее." >&2
	exit 1
fi

readonly SCRIPT_NAME="platega_recheck_review.sh"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
PG_CONTAINER="vpn-platform-postgres"
BILLING_CONTAINER="vpn-platform-billing-service"
REASON="amount_mismatch"
WAIT_SEC=180
DRY_RUN=0

say() { printf '%s\n' "$*" >&2; }
step() { printf '\n════ %s\n' "$*" >&2; }
die() {
	say ""
	say "ОШИБКА: $*"
	exit 1
}
usage() { say "Использование: $SCRIPT_NAME [--reason ПРИЧИНА] [--wait-sec N] [--dry-run]"; }

while [ "$#" -gt 0 ]; do
	case "$1" in
	--reason)
		[ "$#" -ge 2 ] || { usage; exit 2; }
		REASON="$2"
		shift 2
		;;
	--wait-sec)
		[ "$#" -ge 2 ] || { usage; exit 2; }
		WAIT_SEC="$2"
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
[[ "$REASON" =~ ^[a-z_]{1,64}$ ]] || die "причина должна быть из строчных латинских букв и _: $REASON"
[[ "$WAIT_SEC" =~ ^[0-9]{1,4}$ ]] || die "--wait-sec должно быть числом секунд"
command -v docker >/dev/null 2>&1 || die "нужен docker"
command -v python3 >/dev/null 2>&1 || die "нужен python3"

# psql в контейнере Postgres: -At, поля через |. Ввод — SQL из stdin.
psql_c() {
	docker exec -i "$PG_CONTAINER" sh -c 'exec psql -X -q -v ON_ERROR_STOP=1 -At -F "|" -U "$POSTGRES_USER" -d "$POSTGRES_DB" "$@"' psql "$@"
}
mask_tg() { local v="$1"; [ "${#v}" -gt 4 ] && printf '…%s' "${v: -4}" || printf '%s' "$v"; }

step "1/4 billing-service"
st=""
for _ in $(seq 1 60); do
	st="$(docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' "$BILLING_CONTAINER" 2>/dev/null || true)"
	[ "$st" = healthy ] && break
	sleep 2
done
[ "$st" = healthy ] || die "billing-service не здоров (${st:-нет данных}). Журнал: docker logs --tail 80 $BILLING_CONTAINER"
grep -q 'tx.AmountMinor < s.AmountMinor' "$REPO_ROOT/internal/billing/platega/machine.go" ||
	die "в коде $REPO_ROOT нет исправления проверки суммы — обновите код из GitHub"
fix_ct="$(git -C "$REPO_ROOT" log -1 --format=%ct -- internal/billing/platega/machine.go 2>/dev/null || true)"
started="$(docker inspect -f '{{.State.StartedAt}}' "$BILLING_CONTAINER")"
started_ct="$(date -d "$started" +%s 2>/dev/null || true)"
if [ -n "$fix_ct" ] && [ -n "$started_ct" ]; then
	# 5 минут запаса на расхождение часов Mac (время коммита) и Центра.
	if [ "$started_ct" -lt $((fix_ct - 300)) ]; then
		die "billing-service запущен $(date -d "@$started_ct" '+%d.%m %H:%M'), раньше исправления ($(date -d "@$fix_ct" '+%d.%m %H:%M')): пересоберите и перезапустите billing-service"
	fi
	gover="$(docker exec "$BILLING_CONTAINER" sh -c "grep -aoE 'go1\.[0-9]+\.[0-9]+' /app/billing-service | head -n 1" 2>/dev/null || true)"
	say "  здоров, запущен $(date -d "@$started_ct" '+%d.%m.%Y %H:%M:%S'), исправление от $(date -d "@$fix_ct" '+%d.%m.%Y %H:%M'), собран на ${gover:-?}"
else
	say "  здоров (время коммита исправления не определить — проверка времени запуска пропущена)"
fi

step "2/4 Заказы на ручной проверке (причина $REASON) и их статус у Platega"
rows_raw="$(psql_c -v reason="$REASON" <<'SQL'
SELECT order_id, payment_id, telegram_id, amount_value::text, currency, provider_status, to_char(created_at AT TIME ZONE 'Europe/Moscow', 'DD.MM HH24:MI')
FROM payments
WHERE provider = 'platega' AND status = 'review_required' AND review_reason = :'reason' AND paid_at IS NULL
ORDER BY created_at;
SQL
)" || die "не удалось прочитать заказы из Postgres ($PG_CONTAINER)"
if [ -z "$rows_raw" ]; then
	say "  таких заказов нет — делать нечего."
	exit 0
fi
mapfile -t ROWS <<<"$rows_raw"

ORDER_IDS=()
TGS=()
for r in "${ROWS[@]}"; do
	IFS='|' read -r oid _ tg _ <<<"$r"
	ORDER_IDS+=("$oid")
	TGS+=("$tg")
done

# Статус у Platega: только GET, ключи — из окружения billing-service, в вывод
# не попадают. Печатает order_id|status|amount|исход по строке на заказ.
VERDICT_PY="$(cat <<'PY'
import json, subprocess, sys, urllib.error, urllib.request
from decimal import Decimal, InvalidOperation

env = {}
out = subprocess.run(["docker", "inspect", "-f", "{{range .Config.Env}}{{println .}}{{end}}", sys.argv[1]],
                     capture_output=True, text=True).stdout
for line in out.splitlines():
    k, sep, v = line.partition("=")
    if sep:
        env[k] = v
mid, sec = env.get("PLATEGA_MERCHANT_ID", "").strip(), env.get("PLATEGA_SECRET", "")
base = (env.get("PLATEGA_API_BASE", "").strip() or "https://api.payplatform.cc").rstrip("/")
opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
for line in sys.stdin:
    oid, pid, _tg, amount, currency = line.rstrip("\n").split("|")[:5]
    status, paid, verdict = "?", "?", "неизвестно"
    try:
        req = urllib.request.Request(base + "/transaction/" + pid, headers={
            "X-MerchantId": mid, "X-Secret": sec, "Accept": "application/json",
            "User-Agent": "Go-http-client/1.1"})
        with opener.open(req, timeout=20) as r:
            j = json.loads(r.read(65536))
        pd = j.get("paymentDetails") or {}
        status = str(j.get("status", "?")).upper()
        paid = str(pd.get("amount", "?"))
        if status == "CONFIRMED":
            enough = Decimal(paid) >= Decimal(amount) and str(pd.get("currency", "")).upper() == currency.upper()
            verdict = "выдаст подписку" if enough else "снова на проверку: оплачено меньше суммы заказа или другая валюта"
        elif status == "PENDING":
            verdict = "оплаты ещё нет — продолжит сверку"
        elif status == "CANCELED":
            verdict = "закроется как отменённый, покупателю — сообщение об истёкшем счёте"
        else:
            verdict = "решит машина состояний по статусу " + status
    except urllib.error.HTTPError as e:
        status, verdict = "HTTP %d" % e.code, "Platega не отдала статус — воркер повторит"
    except (InvalidOperation, ValueError, OSError) as e:
        verdict = "ошибка запроса: " + type(e).__name__
    print("|".join([oid, status, paid, verdict]))
PY
)"
mapfile -t VERDICTS < <(printf '%s\n' "${ROWS[@]}" | python3 -I -c "$VERDICT_PY" "$BILLING_CONTAINER")
for i in "${!ROWS[@]}"; do
	IFS='|' read -r oid _ tg amount currency pstatus created <<<"${ROWS[$i]}"
	IFS='|' read -r _ status paid verdict <<<"${VERDICTS[$i]:-|?|?|неизвестно}"
	say "  ${oid:0:8} от $created, tg $(mask_tg "$tg"): заказ $amount $currency, у Platega $status на $paid → $verdict"
done

if [ "$DRY_RUN" = 1 ]; then
	say ""
	say "Пробный запуск (--dry-run): заказы не менялись."
	exit 0
fi

step "3/4 Возврат на сверку"
IDS_CSV="$(IFS=,; printf '%s' "${ORDER_IDS[*]}")"
RESET_AT="$(psql_c <<'SQL'
SELECT to_char(now(), 'YYYY-MM-DD HH24:MI:SS.US TZH:TZM');
SQL
)"
reset_raw="$(psql_c -v ids="$IDS_CSV" <<'SQL'
UPDATE payments SET status = 'pending', review_reason = '', next_check_at = now(), updated_at = now()
WHERE order_id = ANY (string_to_array(:'ids', ',')) AND provider = 'platega' AND status = 'review_required' AND paid_at IS NULL
RETURNING order_id;
SQL
)" || die "не удалось вернуть заказы на сверку"
[ -n "$reset_raw" ] || die "ни один заказ не вернулся на сверку — их статус уже изменился"
mapfile -t RESET <<<"$reset_raw"
say "  возвращено заказов: ${#RESET[@]}"

step "4/4 Решение воркера сверки (до $WAIT_SEC с)"
# Решено: статус больше не pending (если оплачен — подписка уже начислена)
# или сверка прошла и назначила следующую (check_attempts обнулён, срок
# впереди). Ошибка запроса к Platega — не решение: воркер повторит её сам,
# ждём до конца срока, итог покажет ошибку.
deadline=$((SECONDS + WAIT_SEC))
while :; do
	pending="$(psql_c -v ids="$IDS_CSV" <<'SQL'
SELECT count(*) FROM payments p
WHERE p.order_id = ANY (string_to_array(:'ids', ','))
  AND NOT (
        (p.status <> 'pending' AND (p.paid_at IS NULL OR EXISTS (
            SELECT 1 FROM subscription_grants g
            WHERE g.telegram_id = p.telegram_id AND g.source = 'paid' AND g.business_key = p.payment_id)))
     OR (p.status = 'pending' AND p.check_attempts = 0 AND p.next_check_at > now())
  );
SQL
)"
	[ "$pending" = 0 ] && break
	if [ "$SECONDS" -ge "$deadline" ]; then
		say "  не дождались решения по $pending заказ(ам) — текущее состояние ниже"
		break
	fi
	sleep 3
done

say ""
say "Заказы:"
psql_c -v ids="$IDS_CSV" <<'SQL' | while IFS='|' read -r oid tg amount status pstatus paid err; do
SELECT order_id, telegram_id, amount_value::text, status, provider_status,
       COALESCE(to_char(paid_at AT TIME ZONE 'Europe/Moscow', 'DD.MM.YYYY HH24:MI'), ''), left(last_error, 160)
FROM payments WHERE order_id = ANY (string_to_array(:'ids', ',')) ORDER BY created_at;
SQL
	line="  ${oid:0:8} tg $(mask_tg "$tg"): $amount ₽ → $status (у Platega $pstatus)"
	[ -n "$paid" ] && line="$line, подписка выдана $paid"
	[ -n "$err" ] && line="$line, ошибка: $err"
	say "$line"
done

say ""
say "Подписки покупателей:"
TG_CSV="$(printf '%s\n' "${TGS[@]}" | sort -u | paste -sd, -)"
psql_c -v tgs="$TG_CSV" <<'SQL' | while IFS='|' read -r tg status until plan; do
SELECT s.telegram_id, s.status, COALESCE(to_char(s.expires_at AT TIME ZONE 'Europe/Moscow', 'DD.MM.YYYY HH24:MI'), '—'), COALESCE(s.current_plan_code, '')
FROM user_subscriptions s
WHERE s.telegram_id = ANY (string_to_array(:'tgs', ',')::bigint[]) ORDER BY s.telegram_id;
SQL
	say "  tg $(mask_tg "$tg"): $status до $until ($plan)"
done

say ""
say "Сообщения бота покупателям после возврата на сверку:"
psql_c -v tgs="$TG_CSV" -v since="$RESET_AT" <<'SQL' | while IFS='|' read -r at tg text; do
SELECT to_char(o.created_at AT TIME ZONE 'Europe/Moscow', 'DD.MM HH24:MI:SS'), o.payload->>'telegram_id',
       left(regexp_replace(replace(o.payload->>'message', E'\n', ' '), 'https?://[^[:space:]]+', '<ссылка>', 'g'), 110)
FROM event_outbox o
WHERE o.topic = 'tg.notifications' AND o.created_at >= :'since'::timestamptz
  AND o.payload->>'telegram_id' = ANY (string_to_array(:'tgs', ','))
ORDER BY o.id;
SQL
	say "  $at tg $(mask_tg "$tg"): $text"
done

ungranted="$(psql_c -v ids="$IDS_CSV" <<'SQL'
SELECT count(*) FROM payments p
WHERE p.order_id = ANY (string_to_array(:'ids', ',')) AND p.provider_status = 'CONFIRMED'
  AND (p.paid_at IS NULL OR NOT EXISTS (
        SELECT 1 FROM subscription_grants g
        WHERE g.telegram_id = p.telegram_id AND g.source = 'paid' AND g.business_key = p.payment_id));
SQL
)"
say ""
if [ "$ungranted" = 0 ]; then
	say "Готово: по всем подтверждённым у Platega заказам подписка выдана."
else
	die "по $ungranted подтверждённым заказам подписка ещё не выдана — пришлите этот вывод."
fi
