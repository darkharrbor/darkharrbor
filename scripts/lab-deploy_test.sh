#!/usr/bin/env bash
# Tests for scripts/lab-deploy.sh (NEXT #9780) against throwaway git repos and a stub `docker`.
# Run: bash scripts/lab-deploy_test.sh   (needs bash and git; uses TMPDIR for scratch files)
set -uo pipefail

here=$(cd "$(dirname "$0")" && pwd)
script=$here/lab-deploy.sh
root=$(mktemp -d "${TMPDIR:-/tmp}/lab-deploy-test.XXXXXX")
trap 'rm -rf -- "$root"' EXIT
fails=0

export GIT_AUTHOR_NAME=t GIT_AUTHOR_EMAIL=t@t GIT_COMMITTER_NAME=t GIT_COMMITTER_EMAIL=t@t
export GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_SYSTEM=/dev/null
export DH_DEPLOY_HEALTH_TIMEOUT=2 DH_DEPLOY_HEALTH_POLL=1

# Stub docker: logs every call. The running container's image is sha256:running (none when
# $STUB_NO_CONTAINER=1); its state is "$STUB_STATE" (default "running healthy"). $STUB_BUILD_FAIL=1
# fails the build; $STUB_COMPOSE_FAIL=1 fails only the first compose up.
mkdir -p "$root/bin"
cat >"$root/bin/docker" <<'EOF'
#!/usr/bin/env bash
echo "docker $*" >>"$STUB_LOG"
case "$1" in
    ps) [ "${STUB_NO_CONTAINER:-0}" = 1 ] || echo c0ffee ;;
    inspect)
        [ "${STUB_NO_CONTAINER:-0}" = 1 ] && exit 1
        case "$3" in
            *.Image*) [ "${STUB_INSPECT_FAIL:-0}" = 1 ] && exit 1; echo sha256:running ;;
            *) echo "${STUB_STATE:-running healthy}" ;;
        esac ;;
    build) [ "${STUB_BUILD_FAIL:-0}" = 1 ] && exit 1 ;;
    compose)
        if [ "${STUB_COMPOSE_FAIL:-0}" = 1 ] && [ ! -e "$STUB_LOG.composed" ]; then
            : >"$STUB_LOG.composed"
            exit 1
        fi ;;
esac
exit 0
EOF
chmod +x "$root/bin/docker"
export PATH="$root/bin:$PATH"

# setup <name> (run as live=$(setup name); export STUB_LOG=$live/../docker.log): bare origin
# with two commits on main; live clone on branch "release" at the first commit, with local main also at the first commit (behind origin/main).
setup() {
    local d=$root/$1
    git init -q --bare -b main "$d/origin.git"
    git clone -q "$d/origin.git" "$d/seed" 2>/dev/null
    (cd "$d/seed" && echo one >f && git add f && git commit -qm one && git push -q origin HEAD:main)
    git clone -q "$d/origin.git" "$d/live"
    (cd "$d/seed" && echo two >f && git commit -qam two && git push -q origin HEAD:main)
    (cd "$d/live" && git checkout -q -b release)
    : >"$d/docker.log"
    echo "$d/live"
}

check() { # check <description> <condition...>
    local what=$1
    shift
    if "$@"; then echo "ok   $what"; else echo "FAIL $what"; fails=$((fails + 1)); fi
}

# 1. Happy path: switches to main tracking origin/main, rebuilds, compose up, prints the marker.
live=$(setup happy)
export STUB_LOG=$live/../docker.log
out=$(cd "$live" && bash "$script" 2>&1)
rc=$?
head=$(git -C "$live" rev-parse HEAD)
check "happy: exit 0" [ "$rc" = 0 ]
check "happy: on main" [ "$(git -C "$live" symbolic-ref --short HEAD)" = main ]
check "happy: at origin/main" [ "$head" = "$(git -C "$live/../origin.git" rev-parse main)" ]
check "happy: tracks origin/main" [ "$(git -C "$live" rev-parse --abbrev-ref main@{upstream})" = origin/main ]
check "happy: release branch kept" git -C "$live" show-ref -q --verify refs/heads/release
check "happy: marker line" grep -qx "DARKHARRBOR DEPLOYED $head" <<<"$out"
check "happy: rollback tag is the running image" grep -q "docker image tag sha256:running darkharrbor:pre-deploy" "$STUB_LOG"
check "happy: no backup branch when main is behind" bash -c '! git -C "$1" branch --list "main-before-deploy-*" | grep -q .' _ "$live"
check "happy: builds target" grep -q "docker build --quiet --target darkharrbor -t darkharrbor:latest ." "$STUB_LOG"
check "happy: compose up --no-build" grep -q "docker compose up -d --no-build" "$STUB_LOG"

# 2. Modified tracked file: refuses before touching git refs or docker.
live=$(setup dirty)
export STUB_LOG=$live/../docker.log
echo local-edit >"$live/f"
out=$(cd "$live" && bash "$script" 2>&1)
rc=$?
check "dirty: exit non-zero" [ "$rc" != 0 ]
check "dirty: still on release" [ "$(git -C "$live" symbolic-ref --short HEAD)" = release ]
check "dirty: edit kept" [ "$(cat "$live/f")" = local-edit ]
check "dirty: no docker calls" [ ! -s "$STUB_LOG" ]
check "dirty: no marker" bash -c '! grep -q "DARKHARRBOR DEPLOYED" <<<"$1"' _ "$out"

# 3. Local main not in origin/main's history (the squash-merged migration of #9780): deploys, and
#    keeps the old local main as a backup branch.
live=$(setup ahead)
export STUB_LOG=$live/../docker.log
(cd "$live" && git checkout -q main && echo mine >g && git add g && git commit -qm mine && git checkout -q release)
mine=$(git -C "$live" rev-parse main)
out=$(cd "$live" && bash "$script" 2>&1)
rc=$?
check "ahead: exit 0" [ "$rc" = 0 ]
check "ahead: main at origin/main" [ "$(git -C "$live" rev-parse main)" = "$(git -C "$live/../origin.git" rev-parse main)" ]
check "ahead: old main kept as backup" [ "$(git -C "$live" rev-parse "main-before-deploy-${mine:0:12}")" = "$mine" ]
check "ahead: says so" grep -q "kept it as branch main-before-deploy-${mine:0:12}" <<<"$out"
check "ahead: marker" grep -q "^DARKHARRBOR DEPLOYED " <<<"$out"

# 4. Container never turns healthy: restores the previous image, fails, no marker.
live=$(setup unhealthy)
export STUB_LOG=$live/../docker.log
out=$(cd "$live" && STUB_STATE="running unhealthy" bash "$script" 2>&1)
rc=$?
check "unhealthy: exit non-zero" [ "$rc" != 0 ]
check "unhealthy: restores previous image" grep -q "docker image tag darkharrbor:pre-deploy darkharrbor:latest" "$STUB_LOG"
check "unhealthy: compose up twice" [ "$(grep -c 'docker compose up -d --no-build' "$STUB_LOG")" = 2 ]
check "unhealthy: no marker" bash -c '! grep -q "DARKHARRBOR DEPLOYED" <<<"$1"' _ "$out"

# 5. Build failure: no compose up, no marker.
live=$(setup buildfail)
export STUB_LOG=$live/../docker.log
out=$(cd "$live" && STUB_BUILD_FAIL=1 bash "$script" 2>&1)
rc=$?
check "buildfail: exit non-zero" [ "$rc" != 0 ]
check "buildfail: no compose up" bash -c '! grep -q "docker compose" "$1"' _ "$STUB_LOG"
check "buildfail: no marker" bash -c '! grep -q "DARKHARRBOR DEPLOYED" <<<"$1"' _ "$out"

# 6. Compose up fails after the build: restores the previous image and brings it up again.
live=$(setup composefail)
export STUB_LOG=$live/../docker.log
out=$(cd "$live" && STUB_COMPOSE_FAIL=1 bash "$script" 2>&1)
rc=$?
check "composefail: exit non-zero" [ "$rc" != 0 ]
check "composefail: restores previous image" grep -q "docker image tag darkharrbor:pre-deploy darkharrbor:latest" "$STUB_LOG"
check "composefail: compose up again" [ "$(grep -c 'docker compose up -d --no-build' "$STUB_LOG")" = 2 ]
check "composefail: no marker" bash -c '! grep -q "DARKHARRBOR DEPLOYED" <<<"$1"' _ "$out"

# 7. Container stopped with no healthcheck: not a deploy; restores and fails.
live=$(setup exited)
export STUB_LOG=$live/../docker.log
out=$(cd "$live" && STUB_STATE="exited none" bash "$script" 2>&1)
rc=$?
check "exited: exit non-zero" [ "$rc" != 0 ]
check "exited: restores previous image" grep -q "docker image tag darkharrbor:pre-deploy darkharrbor:latest" "$STUB_LOG"
check "exited: no marker" bash -c '! grep -q "DARKHARRBOR DEPLOYED" <<<"$1"' _ "$out"

# 8. Running with no healthcheck counts as deployed.
live=$(setup nohealth)
export STUB_LOG=$live/../docker.log
out=$(cd "$live" && STUB_STATE="running none" bash "$script" 2>&1)
check "nohealth: marker" grep -q "^DARKHARRBOR DEPLOYED " <<<"$out"

# 10. Existing backup branch at another commit: refuses and leaves every ref alone.
live=$(setup backupclash)
export STUB_LOG=$live/../docker.log
(cd "$live" && git checkout -q main && echo mine >g && git add g && git commit -qm mine && git checkout -q release)
mine=$(git -C "$live" rev-parse main)
(cd "$live" && git branch "main-before-deploy-${mine:0:12}" main && git checkout -q "main-before-deploy-${mine:0:12}" \
    && echo more >h && git add h && git commit -qm more && git checkout -q release)
other=$(git -C "$live" rev-parse "main-before-deploy-${mine:0:12}")
out=$(cd "$live" && bash "$script" 2>&1)
rc=$?
check "backupclash: exit non-zero" [ "$rc" != 0 ]
check "backupclash: backup branch unchanged" [ "$(git -C "$live" rev-parse "main-before-deploy-${mine:0:12}")" = "$other" ]
check "backupclash: main unchanged" [ "$(git -C "$live" rev-parse main)" = "$mine" ]
check "backupclash: no docker build" bash -c '! grep -q "docker build" "$1"' _ "$STUB_LOG"

# 11. Existing backup branch already at the old main: reused, deploy goes on.
live=$(setup backupsame)
export STUB_LOG=$live/../docker.log
(cd "$live" && git checkout -q main && echo mine >g && git add g && git commit -qm mine && git checkout -q release)
mine=$(git -C "$live" rev-parse main)
git -C "$live" branch "main-before-deploy-${mine:0:12}" main
out=$(cd "$live" && bash "$script" 2>&1)
check "backupsame: marker" grep -q "^DARKHARRBOR DEPLOYED " <<<"$out"

# 12. Container exists but its image cannot be read: stops before git or build; no latest fallback.
live=$(setup inspectfail)
export STUB_LOG=$live/../docker.log
out=$(cd "$live" && STUB_INSPECT_FAIL=1 bash "$script" 2>&1)
rc=$?
check "inspectfail: exit non-zero" [ "$rc" != 0 ]
check "inspectfail: no latest fallback" bash -c '! grep -q "docker image tag darkharrbor:latest" "$1"' _ "$STUB_LOG"
check "inspectfail: no build" bash -c '! grep -q "docker build" "$1"' _ "$STUB_LOG"
check "inspectfail: still on release" [ "$(git -C "$live" symbolic-ref --short HEAD)" = release ]

# 13. An ignored local file that origin/main starts tracking: stops, local copy kept, main unmoved.
live=$(setup ignored)
export STUB_LOG=$live/../docker.log
(cd "$live/../seed" && echo defaults >runtime.conf && git add runtime.conf && git commit -qm conf && git push -q origin HEAD:main)
echo runtime.conf >>"$live/.git/info/exclude"
echo local-settings >"$live/runtime.conf"
before=$(git -C "$live" rev-parse main)
out=$(cd "$live" && bash "$script" 2>&1)
rc=$?
check "ignored: exit non-zero" [ "$rc" != 0 ]
check "ignored: local file kept" [ "$(cat "$live/runtime.conf")" = local-settings ]
check "ignored: main unmoved" [ "$(git -C "$live" rev-parse main)" = "$before" ]
check "ignored: still on release" [ "$(git -C "$live" symbolic-ref --short HEAD)" = release ]
check "ignored: no build" bash -c '! grep -q "docker build" "$1"' _ "$STUB_LOG"

# 9. No container yet: rollback tag falls back to the existing latest image.
live=$(setup fresh)
export STUB_LOG=$live/../docker.log
out=$(cd "$live" && STUB_NO_CONTAINER=1 bash "$script" 2>&1)
rc=$?
check "fresh: falls back to latest for rollback" grep -q "docker image tag darkharrbor:latest darkharrbor:pre-deploy" "$STUB_LOG"
check "fresh: fails (container never appears)" [ "$rc" != 0 ]

echo "fails=$fails"
[ "$fails" = 0 ]
