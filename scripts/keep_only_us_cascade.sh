#!/usr/bin/env bash
# Оставить в подписке только каскад США и вывести серверы Румынии и Эстонии
# (аренда закончилась).
#
#   scripts/keep_only_us_cascade.sh [--env-file PATH] [--keep SERVER_KEY] [--dry-run] [--force]
#
# Запуск на Центре от root. По умолчанию сохраняется сервер cas-main-1 —
# вход каскада (выход — узел США us-main-1).
#
# Что делает:
#   1. Показывает текущий состав: серверы, пул-айтемы и эндпоинты всех
#      транспортов (Reality, XHTTP, Hysteria2, CDN, gRPC).
#   2. Проверяет, что каскаду есть на что опереться: сервер включён, у него
#      есть включённый пул-айтем и эндпоинты, узел жив (heartbeat не старше
#      10 минут или открывается TCP до его портов). Иначе — отказ без
#      изменений (--force — пропустить проверку живости).
#   3. Одной транзакцией в БД выключает (enabled = false, строки не
#      удаляются):
#        - пул-айтемы и эндпоинты всех транспортов, не привязанные к
#          сохраняемому серверу, — из подписки уходят Румыния, Эстония,
#          прямой и «облачный» (CDN) США и всё прочее, кроме каскада;
#        - серверы Румынии и Эстонии (country_code RO / EE).
#      Узел США остаётся включённым: через него выходит каскад. Его
#      настройки и настройки протоколов скрипт не трогает.
#   4. Записывает TRIAL_SERVER=<сохраняемый сервер> в .env (пробная подписка —
#      на каскад): резервная копия .env.bak-ГГГГММДД-ЧЧММСС, проверка
#      парсером Docker Compose, атомарная замена, права и владелец прежние.
#   5. Убирает адреса серверов Румынии и Эстонии из белого списка Kafka 19092
#      (/etc/house-vpn/allowed_node_ips.conf → DOCKER-USER, правила UFW) и
#      отключённый юнит house-vpn-ro-kafka-allow. Адреса оставшихся серверов,
#      адреса Центра и узлы, подключённые к Kafka прямо сейчас, не удаляются
#      никогда. Снятые файлы сохраняются в /root/house-vpn-backups/.
#
# --dry-run: всё то же, но транзакция откатывается, а .env и файрвол не
# меняются — только показывается, что изменилось бы.
#
# Сервисы не перезапускаются: TRIAL_SERVER вступит в силу после пересоздания
# vpn-orchestrator-service. Подписка меняется сразу: оркестратор читает
# пул-айтемы и эндпоинты из БД при каждой выдаче.
#
# Откат состава (пример для одного сервера):
#   UPDATE vpn_servers SET enabled = true, updated_at = now() WHERE server_key = '<ключ>';
#   UPDATE vpn_pool_items SET enabled = true, updated_at = now() WHERE server_key = '<ключ>';
#   UPDATE vpn_reality_endpoints SET enabled = true, updated_at = now() WHERE server_key = '<ключ>';
#   (и так же для vpn_xhttp_endpoints, vpn_hysteria_endpoints, vpn_cdn_endpoints)

set +x
set -Eeuo pipefail
umask 077

if [ -z "${BASH_VERSINFO:-}" ] || [ "${BASH_VERSINFO[0]}" -lt 4 ]; then
	printf '%s\n' "ОШИБКА: нужен bash 4 или новее." >&2
	exit 1
fi

readonly SCRIPT_NAME="keep_only_us_cascade.sh"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
COMPOSE_YML="$REPO_ROOT/deploy/docker-compose.dev.yml"
ENV_FILE="$REPO_ROOT/.env"
KEEP="cas-main-1"
DRY_RUN=0
FORCE=0
PG_CONTAINER="vpn-platform-postgres"
KAFKA_CONTAINER="vpn-platform-kafka"
ALLOWED_IPS_FILE="${HV_ALLOWED_IPS_FILE:-/etc/house-vpn/allowed_node_ips.conf}"
FIREWALL_SCRIPT="${HV_FIREWALL_SCRIPT:-/usr/local/sbin/house-vpn-firewall.sh}"
SYSTEMD_DIR="${HV_SYSTEMD_DIR:-/etc/systemd/system}"
SBIN_DIR="${HV_SBIN_DIR:-/usr/local/sbin}"
BACKUP_ROOT="${HV_BACKUP_ROOT:-/root/house-vpn-backups}"
RETIRED_COUNTRIES="'RO','EE'"
HB_MAX_AGE=600

say() { printf '%s\n' "$*" >&2; }
die() {
	say "ОШИБКА: $*"
	exit 1
}
usage() {
	say "Использование: $SCRIPT_NAME [--env-file PATH] [--keep SERVER_KEY] [--dry-run] [--force]"
}

TMP_FILE=""
cleanup() {
	if [ -n "$TMP_FILE" ] && [ -e "$TMP_FILE" ]; then
		rm -f -- "$TMP_FILE"
	fi
}
trap cleanup EXIT
trap 'say ""; say "Прервано."; exit 130' INT TERM HUP

while [ "$#" -gt 0 ]; do
	case "$1" in
	--env-file)
		[ "$#" -ge 2 ] || { usage; exit 2; }
		ENV_FILE="$2"
		shift 2
		;;
	--keep)
		[ "$#" -ge 2 ] || { usage; exit 2; }
		KEEP="$2"
		shift 2
		;;
	--dry-run)
		DRY_RUN=1
		shift
		;;
	--force)
		FORCE=1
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

[[ "$KEEP" =~ ^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$ ]] || die "--keep: ключ сервера из латинских букв, цифр и . _ -"
command -v docker >/dev/null 2>&1 || die "нужен docker"
command -v python3 >/dev/null 2>&1 || die "нужен python3"
if [ "$DRY_RUN" = 0 ] && [ "$(id -u)" != 0 ]; then
	die "запустите от root (меняются .env, белый список Kafka и файрвол)"
fi
[ -f "$COMPOSE_YML" ] || die "нет $COMPOSE_YML"
[ -f "$ENV_FILE" ] || die "нет $ENV_FILE (укажите --env-file)"
ENV_DIR="$(cd "$(dirname -- "$ENV_FILE")" && pwd)"
ENV_FILE="$ENV_DIR/$(basename -- "$ENV_FILE")"
[ "$(docker inspect -f '{{.State.Running}}' "$PG_CONTAINER" 2>/dev/null || true)" = true ] ||
	die "контейнер $PG_CONTAINER не запущен"

# psql внутри контейнера PostgreSQL: локальный сокет, пользователь и база — из
# окружения контейнера, пароли не нужны.
psql_c() {
	docker exec -i "$PG_CONTAINER" sh -c 'exec psql -X -q -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" "$@"' psql "$@"
}

STAMP="$(date +%Y%m%d-%H%M%S)"
BACKUP_DIR="$BACKUP_ROOT/cascade-$STAMP"

# ---------------------------------------------------------------------------
# 1. Текущий состав.
# ---------------------------------------------------------------------------

show_inventory() {
	psql_c -P pager=off <<'SQL'
\echo 'Серверы:'
SELECT server_key, node_id, country_code AS cc, title, public_host, enabled,
       COALESCE(date_trunc('second', now() - last_heartbeat_at)::text, '—') AS heartbeat_age
FROM vpn_servers
ORDER BY enabled DESC, server_key;
\echo 'Пул-айтемы (локации подписки):'
SELECT item_key, server_key, country_code AS cc, title, enabled, sort_order
FROM vpn_pool_items
ORDER BY enabled DESC, sort_order, id;
\echo 'Эндпоинты (строки подписки):'
SELECT kind, key, server_key, enabled, remarks FROM (
    SELECT 'reality' AS kind, reality_key AS key, COALESCE(server_key, '(нет)') AS server_key, enabled, remarks FROM vpn_reality_endpoints
    UNION ALL SELECT 'xhttp', xhttp_key, COALESCE(server_key, '(нет)'), enabled, remarks FROM vpn_xhttp_endpoints
    UNION ALL SELECT 'hysteria2', hysteria_key, COALESCE(server_key, '(нет)'), enabled, remarks FROM vpn_hysteria_endpoints
    UNION ALL SELECT 'cdn', cdn_key, COALESCE(server_key, '(нет)'), enabled, remarks FROM vpn_cdn_endpoints
    UNION ALL SELECT 'grpc', grpc_key, COALESCE(server_key, '(нет)'), enabled, remarks FROM vpn_grpc_endpoints
) e
ORDER BY enabled DESC, server_key, kind, key;
SQL
}

say "════ Состав ДО изменений"
show_inventory

# ---------------------------------------------------------------------------
# 2. Проверки каскада.
# ---------------------------------------------------------------------------

# keep_info: enabled|node_id|public_host|heartbeat_age_seconds(-1 = нет)|enabled pool items|enabled endpoints
keep_info="$(psql_c -At -F '|' -v keep="$KEEP" <<'SQL'
SELECT s.enabled, s.node_id, s.public_host,
       COALESCE(EXTRACT(EPOCH FROM now() - s.last_heartbeat_at)::bigint, -1),
       (SELECT count(*) FROM vpn_pool_items p WHERE p.server_key = s.server_key AND p.enabled),
       (SELECT count(*) FROM vpn_reality_endpoints e WHERE e.server_key = s.server_key AND e.enabled)
     + (SELECT count(*) FROM vpn_xhttp_endpoints e WHERE e.server_key = s.server_key AND e.enabled)
     + (SELECT count(*) FROM vpn_hysteria_endpoints e WHERE e.server_key = s.server_key AND e.enabled)
FROM vpn_servers s
WHERE s.server_key = :'keep';
SQL
)"
[ -n "$keep_info" ] || die "сервера $KEEP нет в vpn_servers — менять нечего, изменения не внесены"
IFS='|' read -r k_enabled k_node k_host k_hb k_items k_eps <<<"$keep_info"
[ "$k_enabled" = t ] || die "сервер $KEEP выключен — изменения не внесены"
[ -n "$k_node" ] && [ -n "$k_host" ] || die "у сервера $KEEP пустой node_id или public_host — изменения не внесены"
[ "$k_items" -ge 1 ] || die "у сервера $KEEP нет включённого пул-айтема — изменения не внесены"
[ "$k_eps" -ge 1 ] || die "у сервера $KEEP нет включённых эндпоинтов Reality/XHTTP/Hysteria2 — изменения не внесены"

# Живость входа каскада: heartbeat агента или TCP до его портов из Центра.
tcp_ok=0
tcp_targets="$(psql_c -At -F ' ' -v keep="$KEEP" <<'SQL'
SELECT DISTINCT address, port FROM (
    SELECT address, port FROM vpn_reality_endpoints WHERE server_key = :'keep' AND enabled
    UNION ALL SELECT address, port FROM vpn_xhttp_endpoints WHERE server_key = :'keep' AND enabled
) t WHERE btrim(address) <> '' AND port > 0;
SQL
)"
while read -r host port; do
	[ -n "${host:-}" ] || continue
	# shellcheck disable=SC2016 # $1 и $2 раскрывает дочерний bash
	if timeout 5 bash -c 'exec 3<>"/dev/tcp/$1/$2"' _ "$host" "$port" 2>/dev/null; then
		tcp_ok=1
		say "  TCP до $host:$port открывается"
	else
		say "  TCP до $host:$port не открылся"
	fi
done <<<"$tcp_targets"
if [ "$k_hb" -ge 0 ] && [ "$k_hb" -le "$HB_MAX_AGE" ]; then
	say "Каскад $KEEP: узел $k_node жив (heartbeat ${k_hb} с назад), пул-айтемов: $k_items, эндпоинтов: $k_eps"
elif [ "$tcp_ok" = 1 ]; then
	say "Каскад $KEEP: heartbeat старый (${k_hb} с), но порты узла открываются — узел обслуживает клиентов"
elif [ "$FORCE" = 1 ]; then
	say "ВНИМАНИЕ: узел каскада $KEEP не подтверждён живым (heartbeat ${k_hb} с, TCP не открылся) — продолжаю из-за --force"
else
	die "узел каскада $KEEP не подтверждён живым (heartbeat ${k_hb} с назад, TCP до портов не открылся). Без живого каскада подписка опустеет — изменения не внесены. Если узел точно работает, запустите с --force."
fi

# ---------------------------------------------------------------------------
# 3. Адреса выводимых серверов (до изменений: нужны для белого списка Kafka).
# ---------------------------------------------------------------------------

hosts_sql() { # $1: retired|kept
	local cond
	if [ "$1" = retired ]; then
		cond="upper(btrim(s.country_code)) IN ($RETIRED_COUNTRIES) AND s.server_key <> :'keep'"
	else
		cond="NOT (upper(btrim(s.country_code)) IN ($RETIRED_COUNTRIES) AND s.server_key <> :'keep')"
	fi
	cat <<SQL
SELECT DISTINCT btrim(h) FROM (
    SELECT s.public_host AS h FROM vpn_servers s WHERE $cond
    UNION ALL SELECT e.address FROM vpn_reality_endpoints e JOIN vpn_servers s ON s.server_key = e.server_key WHERE $cond
    UNION ALL SELECT e.address FROM vpn_xhttp_endpoints e JOIN vpn_servers s ON s.server_key = e.server_key WHERE $cond
    UNION ALL SELECT e.address FROM vpn_hysteria_endpoints e JOIN vpn_servers s ON s.server_key = e.server_key WHERE $cond
) t WHERE btrim(h) <> '';
SQL
}

ipv4_re='^([0-9]{1,3})\.([0-9]{1,3})\.([0-9]{1,3})\.([0-9]{1,3})$'
resolve_v4() { # host → IPv4-адреса по одному в строке
	local h="$1"
	if [[ "$h" =~ $ipv4_re ]]; then
		printf '%s\n' "$h"
		return 0
	fi
	getent ahostsv4 "$h" 2>/dev/null | awk '{print $1}' | sort -u || true
}

declare -A RETIRED_IPS=() KEEP_IPS=()
while IFS= read -r h; do
	[ -n "$h" ] || continue
	while IFS= read -r ip; do [ -n "$ip" ] && RETIRED_IPS[$ip]="$h"; done < <(resolve_v4 "$h")
done < <(hosts_sql retired | psql_c -At -v keep="$KEEP")
while IFS= read -r h; do
	[ -n "$h" ] || continue
	while IFS= read -r ip; do [ -n "$ip" ] && KEEP_IPS[$ip]="$h"; done < <(resolve_v4 "$h")
done < <(hosts_sql kept | psql_c -At -v keep="$KEEP")
# Адреса Центра.
for ip in $(hostname -I 2>/dev/null || true); do KEEP_IPS[$ip]="Центр"; done
# Узлы, подключённые к Kafka прямо сейчас (DNAT сохраняет адрес клиента).
if command -v nsenter >/dev/null 2>&1 && command -v ss >/dev/null 2>&1 &&
	[ "$(docker inspect -f '{{.State.Running}}' "$KAFKA_CONTAINER" 2>/dev/null || true)" = true ]; then
	kpid="$(docker inspect -f '{{.State.Pid}}' "$KAFKA_CONTAINER")"
	while IFS= read -r peer; do
		peer="${peer%:*}"
		peer="${peer#\[}"
		peer="${peer%\]}"
		peer="${peer#::ffff:}"
		[ -n "$peer" ] && KEEP_IPS[$peer]="подключён к Kafka сейчас"
	done < <(nsenter -t "$kpid" -n ss -Htn state established '( sport = :19092 )' 2>/dev/null | awk '{print $4}' || true)
fi

declare -a DROP_IPS=()
for ip in "${!RETIRED_IPS[@]}"; do
	if [ -n "${KEEP_IPS[$ip]:-}" ]; then
		say "  $ip (${RETIRED_IPS[$ip]}) остаётся в белом списке: он же — ${KEEP_IPS[$ip]}"
		continue
	fi
	DROP_IPS+=("$ip")
done

# ---------------------------------------------------------------------------
# 4. Изменения в БД — одной транзакцией.
# ---------------------------------------------------------------------------

say ""
if [ "$DRY_RUN" = 1 ]; then
	say "════ Изменения в БД (--dry-run: транзакция будет откатана)"
else
	say "════ Изменения в БД"
fi
psql_c -P pager=off -v keep="$KEEP" -v dry="$DRY_RUN" <<SQL
BEGIN;
SELECT set_config('hv.keep', :'keep', true) \\gset hv_
DO \$\$
DECLARE k text := current_setting('hv.keep');
BEGIN
    -- Повторная проверка внутри транзакции: подписка не должна опустеть.
    IF NOT EXISTS (SELECT 1 FROM vpn_servers WHERE server_key = k AND enabled AND node_id <> '' AND public_host <> '') THEN
        RAISE EXCEPTION 'сервер % не найден, выключен или без node_id/public_host', k;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM vpn_pool_items WHERE server_key = k AND enabled) THEN
        RAISE EXCEPTION 'у сервера % нет включённого пул-айтема', k;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM vpn_reality_endpoints WHERE server_key = k AND enabled
                   UNION ALL SELECT 1 FROM vpn_xhttp_endpoints WHERE server_key = k AND enabled
                   UNION ALL SELECT 1 FROM vpn_hysteria_endpoints WHERE server_key = k AND enabled) THEN
        RAISE EXCEPTION 'у сервера % нет включённых эндпоинтов Reality/XHTTP/Hysteria2', k;
    END IF;
END
\$\$;

\\echo 'Выключены пул-айтемы:'
UPDATE vpn_pool_items SET enabled = false, updated_at = now()
WHERE enabled AND server_key IS DISTINCT FROM :'keep'
RETURNING item_key, server_key, country_code AS cc, title;

\\echo 'Выключены эндпоинты:'
WITH r AS (
    UPDATE vpn_reality_endpoints SET enabled = false, updated_at = now()
    WHERE enabled AND server_key IS DISTINCT FROM :'keep'
    RETURNING 'reality'::text AS kind, reality_key AS key, server_key, remarks
), x AS (
    UPDATE vpn_xhttp_endpoints SET enabled = false, updated_at = now()
    WHERE enabled AND server_key IS DISTINCT FROM :'keep'
    RETURNING 'xhttp'::text, xhttp_key, server_key, remarks
), h AS (
    UPDATE vpn_hysteria_endpoints SET enabled = false, updated_at = now()
    WHERE enabled AND server_key IS DISTINCT FROM :'keep'
    RETURNING 'hysteria2'::text, hysteria_key, server_key, remarks
), c AS (
    UPDATE vpn_cdn_endpoints SET enabled = false, updated_at = now()
    WHERE enabled AND server_key IS DISTINCT FROM :'keep'
    RETURNING 'cdn'::text, cdn_key, server_key, remarks
), g AS (
    UPDATE vpn_grpc_endpoints SET enabled = false, updated_at = now()
    WHERE enabled AND server_key IS DISTINCT FROM :'keep'
    RETURNING 'grpc'::text, grpc_key, server_key, remarks
)
SELECT * FROM r UNION ALL SELECT * FROM x UNION ALL SELECT * FROM h
UNION ALL SELECT * FROM c UNION ALL SELECT * FROM g
ORDER BY 3, 1, 2;

\\echo 'Выключены серверы (Румыния, Эстония):'
UPDATE vpn_servers SET enabled = false, updated_at = now()
WHERE enabled AND upper(btrim(country_code)) IN ($RETIRED_COUNTRIES) AND server_key <> :'keep'
RETURNING server_key, node_id, country_code AS cc, title;

\\echo 'Что останется в подписке (включённые пул-айтемы включённых серверов):'
SELECT pi.item_key, pi.server_key, pi.country_code AS cc, pi.title
FROM vpn_pool_items pi JOIN vpn_servers vs ON vs.server_key = pi.server_key
WHERE pi.enabled AND vs.enabled AND vs.node_id <> '' AND vs.public_host <> ''
ORDER BY pi.sort_order, pi.id;

\\if :dry
ROLLBACK;
\\echo 'Транзакция откатана (--dry-run).'
\\else
COMMIT;
\\endif
SQL

if [ "$DRY_RUN" = 0 ]; then
	say ""
	say "════ Состав ПОСЛЕ изменений"
	show_inventory
fi

# ---------------------------------------------------------------------------
# 5. TRIAL_SERVER в .env.
# ---------------------------------------------------------------------------

compose_env_value() { # svc key envfile → значение переменной в контейнере, как его видит Compose
	env -i PATH="$PATH" HOME="${HOME:-/root}" ${DOCKER_HOST:+DOCKER_HOST="$DOCKER_HOST"} \
		docker compose --env-file "$3" -f "$COMPOSE_YML" config --format json 2>/dev/null |
		SVC="$1" KEY="$2" python3 -I -c '
import json, os, sys
env = json.load(sys.stdin)["services"][os.environ["SVC"]].get("environment") or {}
v = env.get(os.environ["KEY"])
print("" if v is None else str(v).replace("$$", "$"))
'
}

say ""
say "════ TRIAL_SERVER в $ENV_FILE"
cur_trial="$(compose_env_value vpn-orchestrator-service TRIAL_SERVER "$ENV_FILE")" ||
	die "Docker Compose не разобрал $ENV_FILE — .env не изменён"
if [ "$cur_trial" = "$KEEP" ]; then
	say "  уже $KEEP — без изменений"
elif [ "$DRY_RUN" = 1 ]; then
	say "  сейчас: ${cur_trial:-не задано}; было бы: $KEEP (--dry-run: .env не меняется)"
else
	if command -v flock >/dev/null 2>&1; then
		exec 9>"$ENV_DIR/.env.lock"
		flock -n 9 || die "занят $ENV_DIR/.env.lock (идёт другой скрипт настройки .env) — .env не изменён"
	fi
	TMP_FILE="$(mktemp "$ENV_DIR/.env.tmp.XXXXXX")"
	written=0
	while IFS= read -r line || [ -n "$line" ]; do
		if [[ "$line" =~ ^[[:space:]]*(export[[:space:]]+)?TRIAL_SERVER[[:space:]]*= ]]; then
			if [ "$written" = 0 ]; then
				printf 'TRIAL_SERVER="%s"\n' "$KEEP" >>"$TMP_FILE"
				written=1
			fi
			continue
		fi
		printf '%s\n' "$line" >>"$TMP_FILE"
	done <"$ENV_FILE"
	if [ "$written" = 0 ]; then
		printf '\n# Пробная подписка — каскад США (%s)\nTRIAL_SERVER="%s"\n' "$SCRIPT_NAME" "$KEEP" >>"$TMP_FILE"
	fi
	got_trial="$(compose_env_value vpn-orchestrator-service TRIAL_SERVER "$TMP_FILE")" || got_trial=""
	[ "$got_trial" = "$KEEP" ] || die "Docker Compose прочитал TRIAL_SERVER как «$got_trial» — .env не изменён"
	chmod --reference="$ENV_FILE" -- "$TMP_FILE"
	chown --reference="$ENV_FILE" -- "$TMP_FILE"
	backup="$ENV_DIR/.env.bak-$STAMP"
	n=1
	while [ -e "$backup" ]; do
		backup="$ENV_DIR/.env.bak-$STAMP-$n"
		n=$((n + 1))
	done
	cp -p -- "$ENV_FILE" "$backup"
	chmod 600 -- "$backup"
	sync 2>/dev/null || true
	mv -f -- "$TMP_FILE" "$ENV_FILE"
	TMP_FILE=""
	sync 2>/dev/null || true
	say "  TRIAL_SERVER: ${cur_trial:-не задано} → $KEEP (резервная копия: $backup)"
	say "  Вступит в силу после пересоздания vpn-orchestrator-service."
fi

# ---------------------------------------------------------------------------
# 6. Белый список Kafka 19092 и юнит Румынии.
# ---------------------------------------------------------------------------

say ""
say "════ Белый список Kafka 19092"
if [ "${#DROP_IPS[@]}" -eq 0 ]; then
	say "  адресов серверов Румынии и Эстонии для удаления нет"
fi
in_allowlist() { # ip → 0, если адрес есть в файле белого списка
	[ -f "$ALLOWED_IPS_FILE" ] || return 1
	awk -v ip="$1" '{ sub(/#.*/, ""); gsub(/[[:space:]]/, ""); if ($0 == ip) found = 1 } END { exit found ? 0 : 1 }' "$ALLOWED_IPS_FILE"
}
declare -a REMOVED=()
for ip in "${DROP_IPS[@]}"; do
	if in_allowlist "$ip"; then
		REMOVED+=("$ip")
		say "  - $ip (${RETIRED_IPS[$ip]})"
	else
		say "  $ip (${RETIRED_IPS[$ip]}) в белом списке нет"
	fi
done

if [ "$DRY_RUN" = 1 ]; then
	[ "${#REMOVED[@]}" -eq 0 ] || say "  (--dry-run: файл и правила не меняются)"
else
	mkdir -p -- "$BACKUP_DIR"
	chmod 700 -- "$BACKUP_ROOT" "$BACKUP_DIR"
	if [ "${#REMOVED[@]}" -gt 0 ]; then
		cp -p -- "$ALLOWED_IPS_FILE" "$BACKUP_DIR/"
		TMP_FILE="$(mktemp "$(dirname -- "$ALLOWED_IPS_FILE")/.allowed_node_ips.XXXXXX")"
		drop_list="$(printf '%s\n' "${REMOVED[@]}")"
		DROP="$drop_list" awk '
			BEGIN { n = split(ENVIRON["DROP"], d, "\n"); for (i = 1; i <= n; i++) if (d[i] != "") drop[d[i]] = 1 }
			{ v = $0; sub(/#.*/, "", v); gsub(/[[:space:]]/, "", v); if (!(v in drop)) print }
		' "$ALLOWED_IPS_FILE" >"$TMP_FILE"
		chmod --reference="$ALLOWED_IPS_FILE" -- "$TMP_FILE"
		chown --reference="$ALLOWED_IPS_FILE" -- "$TMP_FILE"
		mv -f -- "$TMP_FILE" "$ALLOWED_IPS_FILE"
		TMP_FILE=""
		if [ -x "$FIREWALL_SCRIPT" ]; then
			"$FIREWALL_SCRIPT"
			say "  правила DOCKER-USER пересобраны ($FIREWALL_SCRIPT)"
		else
			say "  ВНИМАНИЕ: нет $FIREWALL_SCRIPT — правила DOCKER-USER не пересобраны"
		fi
		if command -v ufw >/dev/null 2>&1; then
			for ip in "${REMOVED[@]}"; do
				ufw delete allow from "$ip" to any port 19092 proto tcp >/dev/null 2>&1 || true
			done
			say "  правила UFW для этих адресов удалены"
		fi
	fi
	ro_unit="$SYSTEMD_DIR/house-vpn-ro-kafka-allow.service"
	if [ -e "$ro_unit" ]; then
		systemctl disable --now house-vpn-ro-kafka-allow.service >/dev/null 2>&1 || true
		mv -f -- "$ro_unit" "$BACKUP_DIR/"
		if [ -e "$SBIN_DIR/house-vpn-ro-kafka-allow" ]; then
			mv -f -- "$SBIN_DIR/house-vpn-ro-kafka-allow" "$BACKUP_DIR/"
		fi
		systemctl daemon-reload >/dev/null 2>&1 || true
		say "  юнит house-vpn-ro-kafka-allow снят (копия: $BACKUP_DIR)"
	fi
	rmdir -- "$BACKUP_DIR" 2>/dev/null || true
	if [ -f "$ALLOWED_IPS_FILE" ]; then
		say "  белый список сейчас:"
		sed 's/^/    /' "$ALLOWED_IPS_FILE" >&2
	fi
fi

say ""
if [ "$DRY_RUN" = 1 ]; then
	say "Проверка завершена (--dry-run): ничего не изменено."
else
	say "Готово: в подписке остаётся только каскад $KEEP."
fi
