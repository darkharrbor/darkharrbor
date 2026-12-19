#!/usr/bin/env bash
# Lab merge-queue deploy for DarkHarrbor (NEXT #9780). The queue runs this from the merge commit
# with the live checkout (/srv/docker/homelab/darkharrbor) as the working directory.
#
# 1. Put the live checkout on main tracking origin/main at the newest origin/main, so a compose
#    build there builds main. It refuses (and changes nothing) when tracked files are modified.
#    When local main is not an ancestor of origin/main (for example its commits reached main
#    through a squash merge, so their ids differ), the old local main is kept as the branch
#    main-before-deploy-<short id> before main moves: no commit is ever dropped.
# 2. Tag the image the running container uses as darkharrbor:pre-deploy, rebuild
#    darkharrbor:latest from the checkout, then `docker compose up -d --no-build`.
# 3. Wait until the container is running and healthy (or running, with no healthcheck). If compose
#    up fails or the container does not get there, put the previous image back, bring it up again
#    and fail.
# The last line on success starts with the success marker in lab-checks.toml.
set -euo pipefail

image=darkharrbor:latest
rollback=darkharrbor:pre-deploy
container=${DH_DEPLOY_CONTAINER:-darkharrbor}
health_timeout=${DH_DEPLOY_HEALTH_TIMEOUT:-240}
health_poll=${DH_DEPLOY_HEALTH_POLL:-5}

say() { printf 'lab-deploy: %s\n' "$*"; }
die() { say "FAILED: $*"; exit 1; }

git rev-parse --is-inside-work-tree >/dev/null 2>&1 || die "$(pwd) is not a git checkout"

if ! git diff --quiet HEAD -- || ! git diff --cached --quiet --; then
    die "tracked files in $(pwd) are modified; commit or move them before deploying"
fi

git fetch --quiet origin main || die "git fetch origin main failed"
target=$(git rev-parse --verify 'refs/remotes/origin/main^{commit}') || die "no origin/main"

if old=$(git rev-parse --verify -q 'refs/heads/main^{commit}') \
    && ! git merge-base --is-ancestor "$old" "$target"; then
    backup=main-before-deploy-${old:0:12}
    if existing=$(git rev-parse --verify -q "refs/heads/$backup^{commit}"); then
        # Never move an existing backup: it may hold commits nothing else points at.
        [ "$existing" = "$old" ] || die "branch $backup exists at $existing, not $old; leaving refs alone"
    else
        git branch "$backup" "$old"
    fi
    say "local main $old is not in origin/main's history; kept it as branch $backup"
fi

# Roll back to what is actually running, not to whatever latest last pointed at. Fall back to
# latest only when docker confirms there is no such container; any other failure stops here.
had_previous=0
ids=$(docker ps -aq --filter "name=^/${container}\$") || die "cannot list containers"
if [ -n "$ids" ]; then
    running=$(docker inspect -f '{{.Image}}' "$container") && [ -n "$running" ] \
        || die "cannot read the image of container $container; not deploying"
    docker image tag "$running" "$rollback" || die "cannot tag the running image $running"
    had_previous=1
elif docker image inspect "$image" >/dev/null 2>&1; then
    docker image tag "$image" "$rollback"
    had_previous=1
fi

# Fast-forward (or create) main at origin/main and check it out; the old branch keeps its commits.
# --no-overwrite-ignore: an ignored local file that origin/main now tracks stops the deploy instead
# of being replaced (git's default would overwrite it). -B leaves main unmoved when checkout fails.
git checkout --quiet --no-overwrite-ignore -B main "$target" \
    || die "checkout of origin/main would overwrite local files; move them aside first"
git branch --quiet --set-upstream-to=origin/main main
say "checkout on main at $(git rev-parse --short HEAD), tracking origin/main"

restore() {
    if [ "$had_previous" = 1 ]; then
        say "restoring the previous image"
        docker image tag "$rollback" "$image"
        docker compose up -d --no-build || say "rollback compose up failed too"
    fi
    die "$1"
}

docker build --quiet --target darkharrbor -t "$image" . || die "docker build failed; the running container is unchanged"
docker compose up -d --no-build || restore "docker compose up failed"

waited=0
state=unknown
while :; do
    state=$(docker inspect -f '{{.State.Status}} {{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}' \
        "$container" 2>/dev/null || echo "missing none")
    case $state in
        "running healthy" | "running none") break ;;
    esac
    [ "$waited" -lt "$health_timeout" ] || restore "container $container is not running and healthy (last: $state)"
    sleep "$health_poll"
    waited=$((waited + health_poll))
done

say "container $container is $state"
echo "DARKHARRBOR DEPLOYED $(git rev-parse HEAD)"
