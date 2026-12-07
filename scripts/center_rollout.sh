#!/usr/bin/env bash
# Применить на Центре обновление «только каскад США, без геофайлов, Go 1.26.11».
#
#   scripts/center_rollout.sh [--env-file PATH]
#
# Запуск на Центре от root после обновления кода из GitHub (git pull).
# Неинтерактивный, повторный запуск безопасен.
#
# Что делает:
#   1. scripts/keep_only_us_cascade.sh — в подписке остаётся только каскад
#      США (cas-main-1), Румыния и Эстония выводятся, TRIAL_SERVER=cas-main-1.
#   2. scripts/remove_geo_distribution.sh — снимает зеркало геофайлов
#      geo.race-src.com.
#   3. Пересобирает (docker compose build --pull) и пересоздаёт Go-сервисы:
#      billing-service, user-subscription-service, vpn-orchestrator-service,
#      crypto-billing-service, tg-bot-gateway. Ждёт, пока они поднимутся,
#      и проверяет, что каждый собран на Go 1.26.11 или новее.
#   4. scripts/check_subscription_feed.sh — в подписке только каскад, профиль
#      маршрутизации на стандартных геофайлах.
#
# Ключи Platega этот скрипт не трогает: для них — scripts/connect_platega.sh.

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
NEED_GO="go1.26.11"
SERVICES=(billing-service user-subscription-service vpn-orchestrator-service crypto-billing-service tg-bot-gateway)

say() { printf '%s\n' "$*" >&2; }
step() { printf '\n════ %s\n' "$*" >&2; }
die() {
	say ""
	say "ОШИБКА: $*"
	exit 1
}
usage() { say "Использование: $SCRIPT_NAME [--env-file PATH]"; }

while [ "$#" -gt 0 ]; do
	case "$1" in
	--env-file)
		[ "$#" -ge 2 ] || { usage; exit 2; }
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

if ! command -v docker >/dev/null 2>&1 || ! docker compose version >/dev/null 2>&1; then
	die "нужен docker с плагином compose"
fi
[ -f "$COMPOSE_YML" ] || die "нет $COMPOSE_YML"
[ -f "$ENV_FILE" ] || die "нет $ENV_FILE (укажите --env-file)"
ENV_DIR="$(cd "$(dirname -- "$ENV_FILE")" && pwd)"
ENV_FILE="$ENV_DIR/$(basename -- "$ENV_FILE")"
for s in keep_only_us_cascade.sh remove_geo_distribution.sh check_subscription_feed.sh; do
	[ -f "$SCRIPT_DIR/$s" ] || die "нет $SCRIPT_DIR/$s — обновите код: git pull"
done

# Docker Compose в чистом окружении: переменные из shell оператора не должны
# подменять значения из .env. Ввод — не из терминала: шаги неинтерактивные.
compose() {
	env -i PATH="$PATH" HOME="${HOME:-/root}" ${DOCKER_HOST:+DOCKER_HOST="$DOCKER_HOST"} \
		docker compose --env-file "$ENV_FILE" -f "$COMPOSE_YML" "$@" </dev/null
}

# Версия Go, на которой собран бинарник сервиса в запущенном контейнере.
go_version_of() { # контейнер бинарник
	docker exec "$1" sh -c "grep -aoE 'go1\.[0-9]+\.[0-9]+' /app/$2 | head -n1" </dev/null 2>/dev/null || true
}
go_at_least() { # версия → 0, если не старше NEED_GO
	[ -n "$1" ] && [ "$(printf '%s\n' "$NEED_GO" "$1" | sort -V | head -n1)" = "$NEED_GO" ]
}

say "Код: $(git -C "$REPO_ROOT" log --oneline -1 2>/dev/null || echo 'нет git')"

step "1/4 Серверы: в подписке остаётся только каскад США (cas-main-1)"
bash "$SCRIPT_DIR/keep_only_us_cascade.sh" --env-file "$ENV_FILE" </dev/null

step "2/4 Раздача геофайлов (geo.race-src.com)"
bash "$SCRIPT_DIR/remove_geo_distribution.sh" </dev/null

step "3/4 Сборка и перезапуск сервисов на Go 1.26.11"
compose build --pull "${SERVICES[@]}"
compose up -d --no-deps "${SERVICES[@]}"
for s in "${SERVICES[@]}"; do
	c="vpn-platform-$s"
	st=""
	for _ in $(seq 1 90); do
		st="$(docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}} {{.RestartCount}}' "$c" 2>/dev/null || true)"
		case "$st" in "healthy "* | "running 0") break ;; esac
		sleep 2
	done
	case "$st" in
	"healthy "* | "running 0") ;;
	*) die "$s не поднялся (${st:-нет данных}). Журнал: docker logs --tail 80 $c" ;;
	esac
	v="$(go_version_of "$c" "$s")"
	go_at_least "$v" || die "$s собран на ${v:-неизвестной версии Go}, нужна $NEED_GO или новее."
	printf '  %-27s %-8s %s\n' "$s" "${st%% *}" "$v" >&2
done
trial="$(docker inspect -f '{{range .Config.Env}}{{println .}}{{end}}' vpn-platform-vpn-orchestrator-service | sed -n 's/^TRIAL_SERVER=//p')"
[ "$trial" = cas-main-1 ] || die "vpn-orchestrator-service: TRIAL_SERVER=${trial:-пусто} вместо cas-main-1."
say "  пробная подписка: $trial"

step "4/4 Проверка подписки"
bash "$SCRIPT_DIR/check_subscription_feed.sh" </dev/null

say ""
say "Готово: на Центре только каскад США, раздачи геофайлов нет, сервисы на $NEED_GO."
