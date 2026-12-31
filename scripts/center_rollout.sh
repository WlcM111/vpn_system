#!/usr/bin/env bash
# Раскатить на Центре текущую версию кода.
#
#   scripts/center_rollout.sh [--env-file PATH]              # обновить
#   scripts/center_rollout.sh [--env-file PATH] --previous   # вернуть сервисы, работавшие до обновления
#
# Запуск на Центре от root после обновления кода из GitHub (git pull).
# Неинтерактивный, повторный запуск безопасен.
#
# Что делает обновление:
#   1. Проверяет окружение и запоминает, какие серверы в работе и какой сервер
#      выдаётся на пробном периоде.
#   2. Если на сервере есть каталог копий базы, а PG_BACKUP_DIR в .env не
#      задан, — прописывает его: по нему работает алерт BackupMissing.
#   3. Собирает образы сервисов и проверяет настройки сайта. Всё это время
#      работает прежняя версия.
#   4. Сохраняет копию базы без служебных журналов — перед миграциями.
#   5. docker compose up: применяет новые миграции и пересоздаёт только
#      контейнеры, у которых изменились образ или настройки. Prometheus
#      перезапускается, если изменился список сервисов, которые он опрашивает.
#   6. Проверяет результат: контейнеры, версия Go, миграции, правила алертов,
#      связь с узлами, подписка настоящих пользователей. Состав серверов и
#      TRIAL_SERVER обязаны остаться прежними.
#   7. Удаляет слои сборки, которыми не пользовались больше трёх суток.
#
# Чего НЕ делает: не включает и не выключает серверы, не меняет TRIAL_SERVER,
# ключи, тарифы и настройки протоколов.
#
# Сайт (web-gateway) обновляется вместе с ботом: у них общие команды и ключ.
# До первого обновления с сайтом запустите scripts/setup_web_env.sh (настройки)
# и scripts/setup_web_nginx.sh (домен и сертификат).
#
# Бот, сайт и ссылки подписки не отвечают минуту-две, пока пересоздаются
# контейнеры; VPN у людей при этом работает: узлы от Центра не зависят.

set +x
set -Eeuo pipefail
umask 077

if [ -z "${BASH_VERSINFO:-}" ] || [ "${BASH_VERSINFO[0]}" -lt 4 ]; then
	printf '%s\n' "ОШИБКА: нужен bash 4 или новее." >&2
	exit 1
fi

readonly SCRIPT_NAME="center_rollout.sh"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
COMPOSE_YML="$REPO_ROOT/deploy/docker-compose.dev.yml"
ENV_FILE="$REPO_ROOT/.env"
NEED_GO="go1.26.12"
SERVICES=(billing-service user-subscription-service vpn-orchestrator-service crypto-billing-service tg-bot-gateway web-gateway)
INFRA=(postgres redis kafka prometheus alertmanager grafana)
PG_CONTAINER="vpn-platform-postgres"
ORCH_CONTAINER="vpn-platform-vpn-orchestrator-service"
PG_BACKUPS="${HV_PG_BACKUPS:-/root/pg_backups}"
BACKUP_ROOT="${HV_BACKUP_ROOT:-/root/house-vpn-backups}"
PROM_URL="${HV_PROM_URL:-http://127.0.0.1:9091}"
STAMP="$(date +%Y%m%d-%H%M%S)"
PREVIOUS=0

say() { printf '%s\n' "$*" >&2; }
step() { printf '\n════ %s\n' "$*" >&2; }
die() {
	say ""
	say "ОШИБКА: $*"
	exit 1
}
usage() { say "Использование: $SCRIPT_NAME [--env-file PATH] [--previous]"; }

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
	--previous)
		PREVIOUS=1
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

[ "$(id -u)" = 0 ] || die "запустите от root"
for tool in docker python3 curl; do
	command -v "$tool" >/dev/null 2>&1 || die "нужен $tool"
done
docker compose version >/dev/null 2>&1 || die "нужен docker с плагином compose"
[ -f "$COMPOSE_YML" ] || die "нет $COMPOSE_YML"
[ -f "$ENV_FILE" ] || die "нет $ENV_FILE (укажите --env-file)"
ENV_DIR="$(cd "$(dirname -- "$ENV_FILE")" && pwd)"
ENV_FILE="$ENV_DIR/$(basename -- "$ENV_FILE")"

# Docker Compose в чистом окружении: переменные из shell оператора не должны
# подменять значения из .env. Ввод — не из терминала: шаги неинтерактивные.
compose_with() { # файл .env, аргументы compose…
	local env_file="$1"
	shift
	env -i PATH="$PATH" HOME="${HOME:-/root}" ${DOCKER_HOST:+DOCKER_HOST="$DOCKER_HOST"} \
		docker compose --progress plain --env-file "$env_file" -f "$COMPOSE_YML" "$@" </dev/null
}
compose() { compose_with "$ENV_FILE" "$@"; }

psql_c() { # запрос в stdin → строки без оформления
	docker exec -i "$PG_CONTAINER" sh -c 'exec psql -X -q -v ON_ERROR_STOP=1 -At -U "$POSTGRES_USER" -d "$POSTGRES_DB"'
}
container_env() { # контейнер переменная
	docker inspect -f '{{range .Config.Env}}{{println .}}{{end}}' "$1" 2>/dev/null | sed -n "s/^$2=//p"
}
working_servers() {
	psql_c <<'SQL'
SELECT COALESCE(string_agg(server_key, ' ' ORDER BY server_key), '') FROM vpn_servers s
WHERE enabled AND EXISTS (SELECT 1 FROM vpn_pool_items p WHERE p.server_key = s.server_key AND p.enabled);
SQL
}
# Версия Go, на которой собран сервис: Go записывает её в сам бинарник.
go_version_cmd() { # бинарник → команда для sh внутри образа или контейнера
	printf "grep -aoE 'go1[.][0-9]+[.][0-9]+' /app/%s | head -n1" "$1"
}
go_at_least() { # версия → 0, если не старше NEED_GO
	[ -n "$1" ] && [ "$(printf '%s\n' "$NEED_GO" "$1" | sort -V | head -n1)" = "$NEED_GO" ]
}

image_of() { # контейнер → имя образа без тега
	local image
	image="$(docker inspect -f '{{.Config.Image}}' "$1" 2>/dev/null || true)"
	printf '%s' "${image%%:*}"
}
# Содержимое образа: слои и настройки запуска; пусто, если такого образа нет.
# Идентификатор образа для сравнения не годится: в нём есть и время сборки.
image_content() { # образ:тег
	docker image inspect -f '{{json .RootFS.Layers}} {{json .Config.Entrypoint}} {{json .Config.Cmd}} {{json .Config.Env}}' "$1" 2>/dev/null || true
}
# Ждёт, пока контейнеры поднимутся, и ещё 10 секунд следит, что они не падают.
wait_up() { # сервисы…
	local s c st
	for s in "$@"; do
		c="vpn-platform-$s"
		st=""
		for _ in $(seq 1 120); do
			st="$(docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' "$c" 2>/dev/null || true)"
			case "$st" in healthy | running) break ;; esac
			sleep 2
		done
		case "$st" in
		healthy | running) ;;
		*) die "$s не поднялся (${st:-нет данных}). Журнал: docker logs --tail 80 $c. $ROLLBACK_HINT" ;;
		esac
	done
	sleep 10
	for s in "$@"; do
		c="vpn-platform-$s"
		st="$(docker inspect -f '{{.State.Status}}' "$c" 2>/dev/null || true)"
		[ "$st" = running ] || die "$s упал после запуска (${st:-нет данных}). Журнал: docker logs --tail 80 $c. $ROLLBACK_HINT"
		say "  ✓ $s"
	done
}
ROLLBACK_HINT="Вернуть прежние сервисы: bash $SCRIPT_DIR/$SCRIPT_NAME --previous"

if [ "$PREVIOUS" = 1 ]; then
	step "Возврат сервисов, работавших до обновления"
	back=()
	stop=()
	for s in "${SERVICES[@]}"; do
		image="$(image_of "vpn-platform-$s")"
		if docker image inspect "${image:-нет}:previous" >/dev/null 2>&1; then
			back+=("$s")
		elif [ "$s" = web-gateway ]; then
			# До обновления сайта не было: прежний бот его команд не знает.
			stop+=("$s")
		else
			die "нет образа ${image:-$s}:previous — возвращать нечего"
		fi
	done
	for s in "${stop[@]}"; do
		if docker inspect "vpn-platform-$s" >/dev/null 2>&1; then
			docker stop "vpn-platform-$s" >/dev/null
			say "  сайт остановлен: до обновления его не было. Посетители видят страницу «House VPN обновляется»"
		fi
	done
	for s in "${back[@]}"; do
		image="$(image_of "vpn-platform-$s")"
		docker tag "$image:previous" "$image:latest"
	done
	# Миграции только добавляют столбцы и таблицы: прежние сервисы с ними
	# работают, откатывать базу не нужно.
	compose up -d --no-deps --no-build "${back[@]}"
	ROLLBACK_HINT=""
	wait_up "${back[@]}"
	say ""
	say "Готово: работают сервисы, собранные до последнего обновления."
	exit 0
fi

# ---------------------------------------------------------------------------
step "1/7 Проверка окружения"
# ---------------------------------------------------------------------------
say "  код: $(git -C "$REPO_ROOT" log --oneline -1 2>/dev/null || echo 'нет git')"
compose config -q || die "Docker Compose не разобрал $COMPOSE_YML с $ENV_FILE"
compose config --format json | python3 -I -c '
import json, sys
env = json.load(sys.stdin)["services"]["web-gateway"]["environment"]
sys.exit(not all(env.get(k) for k in ("WEB_PUBLIC_URL", "HOUSE_WEB_SECRET", "MAIL_API_KEY", "MAIL_FROM")))' ||
	die "в $ENV_FILE нет настроек сайта. Сначала: bash $SCRIPT_DIR/setup_web_env.sh"
[ "$(docker inspect -f '{{.State.Running}}' "$PG_CONTAINER" 2>/dev/null || true)" = true ] ||
	die "контейнер $PG_CONTAINER не запущен"
free_gb="$(df -PBG "$REPO_ROOT" | awk 'NR == 2 { sub(/G$/, "", $4); print $4 }')"
[ "$free_gb" -ge 3 ] || die "на диске свободно $free_gb ГБ, для сборки нужно хотя бы 3 ГБ"
servers_before="$(working_servers)" || die "не удалось прочитать серверы из базы"
trial_before="$(container_env "$ORCH_CONTAINER" TRIAL_SERVER)"
say "  серверы в работе: ${servers_before:-нет}; пробный период: ${trial_before:-не задан}; свободно на диске: $free_gb ГБ"

# ---------------------------------------------------------------------------
step "2/7 Каталог резервных копий"
# ---------------------------------------------------------------------------
backup_dir_of() { # файл .env → каталог копий, как его видит Compose
	compose_with "$1" config --format json | python3 -I -c '
import json, sys
o = json.load(sys.stdin)["services"]["vpn-orchestrator-service"]
on = bool((o.get("environment") or {}).get("BACKUP_DIR"))
print(next((v["source"] for v in o.get("volumes", []) if v.get("target") == "/backups"), "") if on else "")'
}
backup_dir="$(backup_dir_of "$ENV_FILE")" || die "не удалось прочитать настройки из $ENV_FILE"
if [ -n "$backup_dir" ]; then
	say "  уже задан: $backup_dir"
elif [ ! -d "$PG_BACKUPS" ]; then
	say "  $PG_BACKUPS нет — контроль копий остаётся выключенным"
else
	TMP_FILE="$(mktemp "$ENV_DIR/.env.tmp.XXXXXX")"
	grep -vE '^[[:space:]]*(export[[:space:]]+)?PG_BACKUP_DIR[[:space:]]*=' "$ENV_FILE" >"$TMP_FILE" || true
	[ -z "$(tail -c 1 "$TMP_FILE")" ] || echo >>"$TMP_FILE"
	printf '\n# Каталог копий базы для алерта BackupMissing (%s)\nPG_BACKUP_DIR="%s"\n' "$SCRIPT_NAME" "$PG_BACKUPS" >>"$TMP_FILE"
	[ "$(backup_dir_of "$TMP_FILE")" = "$PG_BACKUPS" ] || die "Docker Compose не принял PG_BACKUP_DIR — .env не изменён"
	chmod --reference="$ENV_FILE" -- "$TMP_FILE"
	chown --reference="$ENV_FILE" -- "$TMP_FILE"
	cp -p -- "$ENV_FILE" "$ENV_DIR/.env.bak-$STAMP"
	chmod 600 -- "$ENV_DIR/.env.bak-$STAMP"
	mv -f -- "$TMP_FILE" "$ENV_FILE"
	TMP_FILE=""
	backup_dir="$PG_BACKUPS"
	say "  в .env добавлено PG_BACKUP_DIR=$PG_BACKUPS (прежний .env: $ENV_DIR/.env.bak-$STAMP)"
fi
if [ -n "$backup_dir" ] && [ -d "$backup_dir" ]; then
	# Сборщик метрик работает не от root: ему нужен список файлов каталога.
	# Сами копии он не читает, их права не меняются.
	chmod o+rx -- "$backup_dir"
fi

# ---------------------------------------------------------------------------
step "3/7 Сборка образов (прежняя версия продолжает работать)"
# ---------------------------------------------------------------------------
# Образ, который сейчас работает, получает свой тег ещё до сборки: новая сборка
# заберёт у него latest, а образ без тега Docker может удалить сразу же.
for s in "${SERVICES[@]}"; do
	c="vpn-platform-$s"
	image="$(image_of "$c")"
	[ -n "$image" ] || continue
	docker image rm "$image:running" >/dev/null 2>&1 || true
	docker tag "$(docker inspect -f '{{.Image}}' "$c")" "$image:running" 2>/dev/null ||
		say "  ! образа, на котором работает $s, уже нет: вернуть его через --previous не получится"
done
if ! compose build --pull "${SERVICES[@]}"; then
	say "  ! со свежими базовыми образами не собралось (возможно, нет связи с Docker Hub) — собираю на тех, что есть на сервере"
	compose build "${SERVICES[@]}" || die "сборка не удалась (см. выше). Работает прежняя версия, ничего не изменено."
fi
for s in "${SERVICES[@]}"; do
	image="$(image_of "vpn-platform-$s")"
	[ -n "$image" ] || continue
	v="$(docker run --rm --network none --entrypoint sh "$image:latest" -c "$(go_version_cmd "$s")" </dev/null 2>/dev/null || true)"
	go_at_least "$v" || die "$s собрался на ${v:-неизвестной версии Go}, нужна $NEED_GO или новее. Работает прежняя версия, ничего не изменено."
done
# Настройки сайта проверяет сам сервис: с неполными он не запустится, и об этом
# лучше узнать до миграций и пересоздания контейнеров.
compose run --rm --no-deps -T web-gateway -check-config ||
	die "настройки сайта не подходят (см. выше). Работает прежняя версия, ничего не изменено."
say "  ✓ настройки сайта подходят"
# Для --previous запоминается весь набор, работавший до обновления. Если сборка
# ничего не изменила, прошлый набор остаётся: иначе повторный запуск затёр бы его
# текущей версией. Сервис, у которого ничего не изменилось, остаётся на своём
# образе — его контейнер не пересоздаётся.
changed=0
for s in "${SERVICES[@]}"; do
	image="$(image_of "vpn-platform-$s")"
	[ -n "$image" ] || continue
	if [ "$(image_content "$image:running")" = "$(image_content "$image:latest")" ]; then
		docker tag "$image:running" "$image:latest"
	else
		changed=1
	fi
done
for s in "${SERVICES[@]}"; do
	image="$(image_of "vpn-platform-$s")"
	[ -n "$image" ] || continue
	if [ "$changed" = 1 ]; then
		docker image rm "$image:previous" >/dev/null 2>&1 || true
		docker tag "$image:running" "$image:previous" 2>/dev/null || true
	fi
	docker image rm "$image:running" >/dev/null 2>&1 || true
done

# ---------------------------------------------------------------------------
step "4/7 Копия базы перед обновлением"
# ---------------------------------------------------------------------------
dump_dir="$BACKUP_ROOT/rollout-$STAMP"
mkdir -p -- "$dump_dir"
chmod 700 -- "$BACKUP_ROOT" "$dump_dir"
docker exec "$PG_CONTAINER" sh -c 'exec pg_dump -Fc -U "$POSTGRES_USER" -d "$POSTGRES_DB" --exclude-table-data=event_outbox --exclude-table-data=processed_messages --exclude-table-data=vpn_node_sync_results' \
	</dev/null >"$dump_dir/db-core.dump" || die "копия базы не создана — обновление не начато"
contents="$(docker exec -i "$PG_CONTAINER" pg_restore --list <"$dump_dir/db-core.dump")" || die "копия базы не читается — обновление не начато"
case "$contents" in *'TABLE DATA public user_subscriptions'*) ;; *) die "в копии базы нет подписок — обновление не начато" ;; esac
say "  $dump_dir/db-core.dump ($(du -h "$dump_dir/db-core.dump" | cut -f1)) — без журналов событий, их строки не нужны для восстановления"

# ---------------------------------------------------------------------------
step "5/7 Обновление"
# ---------------------------------------------------------------------------
# Настройки из репозитория контейнеры читают не от root.
chmod -R a+rX -- "$REPO_ROOT/deploy/kafka" "$REPO_ROOT/deploy/prometheus" "$REPO_ROOT/deploy/grafana" "$REPO_ROOT/deploy/routing"
compose up -d --timeout 60 || die "docker compose up завершился с ошибкой (см. выше). $ROLLBACK_HINT"
# Файл настроек подключён к Prometheus сам по себе, без каталога: git pull кладёт
# на его место новый, а работающий контейнер видит прежний до перезапуска.
if ! docker exec vpn-platform-prometheus cat /etc/prometheus/prometheus.yml </dev/null 2>/dev/null |
	cmp -s - "$REPO_ROOT/deploy/prometheus/prometheus.yml"; then
	docker restart vpn-platform-prometheus >/dev/null || die "Prometheus не перезапустился. Журнал: docker logs --tail 40 vpn-platform-prometheus"
	say "  Prometheus перезапущен: изменился список сервисов, которые он опрашивает"
fi
wait_up "${INFRA[@]}" "${SERVICES[@]}"

# ---------------------------------------------------------------------------
step "6/7 Проверка"
# ---------------------------------------------------------------------------
for s in "${SERVICES[@]}"; do
	c="vpn-platform-$s"
	v="$(docker exec "$c" sh -c "$(go_version_cmd "$s")" </dev/null 2>/dev/null || true)"
	go_at_least "$v" || die "$s собран на ${v:-неизвестной версии Go}, нужна $NEED_GO или новее."
done
say "  ✓ сервисы собраны на $NEED_GO или новее"

unrotated=""
for s in "${INFRA[@]}" "${SERVICES[@]}"; do
	[ -n "$(docker inspect -f '{{index .HostConfig.LogConfig.Config "max-size"}}' "vpn-platform-$s" 2>/dev/null)" ] || unrotated="$unrotated $s"
done
[ -z "$unrotated" ] || die "нет ротации журналов у:$unrotated"
say "  ✓ журналы всех контейнеров с ротацией"

applied="$(printf 'SELECT filename FROM schema_migrations;\n' | psql_c)" || die "не удалось прочитать список миграций"
missing=""
for d in platform billing-service tg-bot-gateway user-subscription-service vpn-orchestrator-service crypto-billing-service web-gateway; do
	for f in "$REPO_ROOT/migrations/$d"/*.sql; do
		[ -e "$f" ] || continue
		grep -qxF "$d/$(basename -- "$f")" <<<"$applied" || missing="$missing $d/$(basename -- "$f")"
	done
done
[ -z "$missing" ] || die "не применены миграции:$missing. Журнал: docker logs vpn-platform-migrate"
say "  ✓ применены все миграции"

servers_after="$(working_servers)"
trial_after="$(container_env "$ORCH_CONTAINER" TRIAL_SERVER)"
[ "$servers_after" = "$servers_before" ] || die "состав серверов изменился: было «$servers_before», стало «$servers_after»"
[ "$trial_after" = "$trial_before" ] || die "TRIAL_SERVER изменился: было «$trial_before», стало «$trial_after»"
say "  ✓ серверы и пробный период прежние: ${servers_after:-нет}; пробный — ${trial_after:-не задан}"

rules=""
for _ in $(seq 1 30); do
	curl -s --noproxy '*' -m 5 -o /dev/null -X POST "$PROM_URL/-/reload" || true
	rules="$(curl -s --noproxy '*' -m 5 "$PROM_URL/api/v1/rules" || true)"
	case "$rules" in *'"PaymentNotGranted"'*) break ;; esac
	sleep 2
done
case "$rules" in
*'"PaymentNotGranted"'*) say "  ✓ Prometheus загрузил правила алертов" ;;
*) die "Prometheus не загрузил правила алертов. Журнал: docker logs --tail 40 vpn-platform-prometheus" ;;
esac
targets="$(curl -s --noproxy '*' -m 5 "$PROM_URL/api/v1/targets?state=active" || true)"
unwatched=""
for s in "${SERVICES[@]}"; do
	case "$targets" in *"vpn-platform-$s:9090"*) ;; *) unwatched="$unwatched $s" ;; esac
done
[ -z "$unwatched" ] || die "Prometheus не опрашивает:$unwatched. Журнал: docker logs --tail 40 vpn-platform-prometheus"
say "  ✓ Prometheus опрашивает все сервисы и сайт"

silent=""
for _ in $(seq 1 60); do
	silent="$(
		psql_c <<'SQL'
SELECT COALESCE(string_agg(server_key, ' ' ORDER BY server_key), '') FROM vpn_servers
WHERE enabled AND node_id <> '' AND (last_heartbeat_at IS NULL OR last_heartbeat_at < now() - interval '90 seconds');
SQL
	)" || silent="(нет данных)"
	[ -n "$silent" ] || break
	sleep 5
done
if [ -n "$silent" ]; then
	say "  ! нет связи с узлами: $silent — агент переподключается к Kafka сам, проверьте через несколько минут"
else
	say "  ✓ все узлы на связи"
fi
# Узлам в Kafka разрешено только своё (KAFKA_NODE_ACL). Отказы сразу после
# запуска обычны: права выдаёт kafka-init, и до этого узлы ждут.
granted_at="$(docker inspect -f '{{.State.FinishedAt}}' vpn-platform-kafka-init 2>/dev/null || true)"
denied="$(docker logs --since "${granted_at:-1m}" vpn-platform-kafka 2>&1 |
	sed -nE 's/.*Principal = User:(.*) is Denied operation = .*/\1/p' | sort -u | tr '\n' ' ' || true)"
if [ -n "$denied" ]; then
	say "  ! Kafka отказывает в доступе узлу с сертификатом: ${denied% }. Нужен сертификат CN=vpn-node-agent."
	say "    Временно вернуть прежние права: KAFKA_NODE_ACL=false в $ENV_FILE и снова bash $SCRIPT_DIR/$SCRIPT_NAME"
fi

bash "$SCRIPT_DIR/check_subscription_feed.sh" </dev/null

# ---------------------------------------------------------------------------
step "7/7 Старые слои сборки"
# ---------------------------------------------------------------------------
docker builder prune -f --filter until=72h | tail -n 1 >&2 || true
docker image prune -f | tail -n 1 >&2 || true

say ""
say "Готово: Центр работает на версии $(git -C "$REPO_ROOT" log --oneline -1 2>/dev/null || echo '(нет git)')."
