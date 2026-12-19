#!/usr/bin/env bash
# Lab merge-queue deploy for DarkHarrbor (NEXT #9780). The queue runs this from the merge commit
# with the live checkout (/srv/docker/homelab/darkharrbor) as the working directory.
#
# 1. Put the live checkout on main tracking origin/main at the newest origin/main, so a compose
#    build there builds main. It refuses (and changes nothing) when tracked files are modified or
#    local main holds commits origin/main lacks: no work is ever dropped.
# 2. Keep the running image as darkharrbor:pre-deploy, rebuild darkharrbor:latest from the
#    checkout, then `docker compose up -d --no-build`.
# 3. Wait for the container's healthcheck. If it does not turn healthy, put the previous image
#    back, bring it up again and fail.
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

if git rev-parse --verify -q refs/heads/main >/dev/null; then
    git merge-base --is-ancestor refs/heads/main "$target" \
        || die "local main has commits origin/main lacks; open them as a PR or ask before dropping them"
fi

# Fast-forward (or create) main at origin/main and check it out; the old branch keeps its commits.
git checkout --quiet -B main "$target"
git branch --quiet --set-upstream-to=origin/main main
say "checkout on main at $(git rev-parse --short HEAD), tracking origin/main"

had_previous=0
if docker image inspect "$image" >/dev/null 2>&1; then
    docker image tag "$image" "$rollback"
    had_previous=1
fi

docker build --quiet --target darkharrbor -t "$image" . || die "docker build failed; the running container is unchanged"
docker compose up -d --no-build || die "docker compose up failed"

waited=0
status=unknown
while [ "$waited" -lt "$health_timeout" ]; do
    status=$(docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}' "$container" 2>/dev/null || echo missing)
    case $status in
        healthy | none) break ;;
    esac
    sleep "$health_poll"
    waited=$((waited + health_poll))
done

if [ "$status" != healthy ] && [ "$status" != none ]; then
    if [ "$had_previous" = 1 ]; then
        say "container is $status after ${waited}s; restoring the previous image"
        docker image tag "$rollback" "$image"
        docker compose up -d --no-build || say "rollback compose up failed too"
    fi
    die "container $container did not turn healthy (last status: $status)"
fi

say "container $container is $status"
echo "DARKHARRBOR DEPLOYED $(git rev-parse HEAD)"
