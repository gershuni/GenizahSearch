#!/bin/bash
# Genizah Search Deployment Script
# Usage: ./deploy.sh master-main <full commit id>
#
# Deploys EXACTLY the given commit, which must already be on origin/<branch>. Pass the id the
# publishing step reported, after the full CI passed on it: the server then runs the commit that was
# tested, even if origin/<branch> has moved on since. Without a valid id nothing is changed.
# One deploy at a time: a second one started while the first runs is refused (exit 3).
#
# Order, and what a failure at each step leaves behind:
#   1. fetch, check the commit is on origin/<branch>          -> nothing changed
#   2. install the commit's requirements into venv, BEFORE the working tree changes (read with
#      git show; requirements-web.txt, or requirements.txt for a commit from before that file),
#      with its requirements-lock.txt as constraints        -> the tree is unchanged and the service
#      still runs the old commit (packages pip did change are in the shared venv until a restart)
#   3. check out the commit                                  -> the old commit is restored, no restart
#   4. restart genizah-web                                   -> no running revision is recorded
#   5. wait until http://127.0.0.1:<port>/healthz answers {"status":"ok"} (web/health.py), and only
#      then write .deployed_revision. <port>: GENIZAH_PORT, else the unit's Environment, else 8081.
#      A commit without web/health.py is checked with `systemctl is-active` instead.
# Steps 3 and 4 run as their own process (a new session, no terminal), holding the deploy lock, with
# their output appended to ~/.genizah-deploy.log, which this script follows. An interrupted deploy
# (Ctrl-C, a dropped ssh connection) therefore cannot stop between the checkout and the restart.
#
# Exit codes:
#   0    deployed: restarted on the commit, healthy, .deployed_revision written
#   1    refused or failed before or during the checkout or the restart (see above for the state)
#   2    usage: no valid branch, commit id or setting; nothing changed
#   3    a needed tool is missing, or another deploy holds the lock; nothing changed
#   4    restarted on the commit, but it did not answer healthy before the deadline, or the unit
#        stopped while waiting; .deployed_revision is not written
#   130  interrupted; once steps 3-4 have started they finish in the background (see the log);
#        no running revision is recorded
#
# Settings (environment, all optional): GENIZAH_PORT; GENIZAH_DEPLOY_HEALTH_TIMEOUT (seconds,
# default 300), GENIZAH_DEPLOY_HEALTH_INTERVAL (default 2); GENIZAH_DEPLOY_RESET_TIMEOUT (default
# 120), GENIZAH_DEPLOY_RESTART_TIMEOUT (default 180). docs/guides/ENV_VARS.md.

UNIT=genizah-web
DEPLOY_LOG="$HOME/.genizah-deploy.log"
HEX40='^[0-9a-f]{40}$'

# Output never stops the deploy: stdout may be closed or a pipe whose reader went away (a dropped
# connection). The subshell takes a SIGPIPE in place of this process.
say() { ( printf '%s\n' "$*" ) 2>/dev/null || true; }
warn() { ( printf '%s\n' "$*" ) 1>&2 2>/dev/null || true; }
show_file() { ( cat -- "$1" ) 2>/dev/null || true; }

is_uint() { printf '%s' "$1" | grep -Eq '^[0-9]+$'; }

settings() {
    HEALTH_TIMEOUT=${GENIZAH_DEPLOY_HEALTH_TIMEOUT:-300}
    HEALTH_INTERVAL=${GENIZAH_DEPLOY_HEALTH_INTERVAL:-2}
    RESET_TIMEOUT=${GENIZAH_DEPLOY_RESET_TIMEOUT:-120}
    RESTART_TIMEOUT=${GENIZAH_DEPLOY_RESTART_TIMEOUT:-180}
    for value in "$HEALTH_TIMEOUT" "$RESET_TIMEOUT" "$RESTART_TIMEOUT"; do
        if ! is_uint "$value" || [ "$value" -lt 1 ]; then
            warn "A deploy timeout must be a whole number of seconds (got '$value'). Nothing was changed."
            exit 2
        fi
    done
    if ! printf '%s' "$HEALTH_INTERVAL" | grep -Eq '^[0-9]+(\.[0-9]+)?$'; then
        warn "GENIZAH_DEPLOY_HEALTH_INTERVAL must be a number of seconds. Nothing was changed."
        exit 2
    fi
}

health_port() {
    local port=${GENIZAH_PORT:-}
    if [ -z "$port" ]; then
        port=$(timeout -k 5 10 systemctl show -p Environment --value "$UNIT" 2>/dev/null | tr ' ' '\n' |
               sed -n 's/^"\{0,1\}GENIZAH_PORT=\([0-9][0-9]*\)"\{0,1\}$/\1/p' | tail -n 1)
    fi
    port=${port:-8081}
    if ! is_uint "$port" || [ "$port" -lt 1 ] || [ "$port" -gt 65535 ]; then
        warn "GENIZAH_PORT is not a port number (got '$port'). Nothing was changed."
        exit 2
    fi
    printf '%s' "$port"
}

# --- Steps 3-4: checkout and restart, run as their own process ----------------------------------

section_restore() {
    local commit=$1 old=$2 work=$3 path dir
    rm -f -- "$(git rev-parse --git-dir)/index.lock"
    if ! timeout -k 10 "$RESET_TIMEOUT" git reset --hard "$old" ||
       [ "$(git rev-parse HEAD 2>/dev/null)" != "$old" ]; then
        warn "!!! RESTORING $old FAILED. The working tree may mix $old and $commit, while the"
        warn "!!! service still runs $old from memory. Do not restart $UNIT. Repair the checkout"
        warn "!!! by hand (git status; git reset --hard $old) and deploy again."
        exit 1
    fi
    # Files of the target that the interrupted reset had already written are untracked now, and
    # `git reset --hard` leaves untracked files: remove them, and the directories made for them.
    # Only paths recorded before the reset (added by the target, absent then) that $old does not
    # track are touched; ignored server data never is. The index is $old's after the restore.
    git ls-files -z | LC_ALL=C sort -z > "$work/tracked"
    LC_ALL=C sort -z -u "$work/new_paths" | LC_ALL=C comm -z -23 - "$work/tracked" | xargs -0 -r rm -f --
    sort -z -u -r "$work/new_dirs" | xargs -0 -r rmdir --ignore-fail-on-non-empty -- 2>/dev/null
    say "Restored $old. The service was not restarted."
}

section() {
    local commit=${1:-} old=${2:-} work path dir state
    if ! printf '%s' "$commit" | grep -Eq "$HEX40" || ! printf '%s' "$old" | grep -Eq "$HEX40"; then
        warn "--section takes the commit and the current HEAD, as deploy.sh passes them."
        exit 2
    fi
    settings
    # The lock's descriptor is inherited from deploy.sh; locking it again succeeds only then.
    if ! { flock -n 9; } 2>/dev/null; then
        warn "The checkout-and-restart section runs only from deploy.sh, which holds the deploy lock."
        exit 3
    fi
    say "=== $(date -u '+%Y-%m-%d %H:%M:%S UTC') checkout and restart of $commit (process $$) ==="
    work=$(mktemp -d "${TMPDIR:-/tmp}/genizah-deploy-section.XXXXXX") || exit 1
    trap 'rm -rf -- "$work"' EXIT
    : > "$work/new_paths"
    : > "$work/new_dirs"
    if ! git diff -z --no-renames --name-only --diff-filter=A "$old" "$commit" > "$work/added"; then
        warn "Could not list the files $commit adds. Nothing was changed."
        exit 1
    fi
    # What the reset may write that is not here now, recorded so a failed reset can be undone.
    local -A dirs_seen=()
    while IFS= read -r -d '' path; do
        if [ ! -e "$path" ] && [ ! -L "$path" ]; then
            printf '%s\0' "$path"
            dir=$path
            while [ "${dir%/*}" != "$dir" ]; do
                dir=${dir%/*}
                [ -n "${dirs_seen[$dir]:-}" ] && break
                dirs_seen[$dir]=1
                [ -e "$dir" ] && break
                printf '%s\0' "$dir" >> "$work/new_dirs"
            done
        fi
    done < "$work/added" > "$work/new_paths"

    say "[3/5] Checking out the commit..."
    if ! timeout -k 10 "$RESET_TIMEOUT" git reset --hard "$commit^{commit}" ||
       [ "$(git rev-parse HEAD 2>/dev/null)" != "$commit" ]; then
        warn "The checkout of $commit failed or took longer than ${RESET_TIMEOUT}s; restoring $old."
        section_restore "$commit" "$old" "$work"
        exit 1
    fi

    say "[4/5] Restarting $UNIT..."
    # Record what is actually RUNNING, and only once it serves. A checkout is not a deployment:
    # scripts/deploy_pgp_sidecar.ps1 reads this file to learn what the process in memory is. Cleared
    # before the restart; written by deploy.sh's health step only. Deliberately not in git.
    rm -f .deployed_revision
    if ! timeout -k 10 "$RESTART_TIMEOUT" sudo systemctl restart "$UNIT"; then
        state=$(timeout -k 5 10 systemctl is-active "$UNIT" 2>&1)
        warn "The restart failed or took longer than ${RESTART_TIMEOUT}s (unit state: ${state:-unknown});"
        warn ".deployed_revision cleared."
        exit 1
    fi
    say "Restarted on $commit."
    exit 0
}

# --- deploy.sh ----------------------------------------------------------------------------------

record_running() {
    if [ "$(git rev-parse HEAD 2>/dev/null)" != "$EXPECT" ]; then
        warn "HEAD is no longer $EXPECT; .deployed_revision not written."
        exit 1
    fi
    printf '%s\n' "$EXPECT" > .deployed_revision
    say "Running revision recorded: $EXPECT"
}

wait_until_healthy() {
    local url="http://127.0.0.1:$PORT/healthz" code body deadline=$((SECONDS + HEALTH_TIMEOUT))
    say "[5/5] Waiting for $url to answer ok (up to ${HEALTH_TIMEOUT}s)..."
    while :; do
        rm -f "$TMP/health"
        code=$(curl -s -o "$TMP/health" -w '%{http_code}' --max-time 3 "$url" 2>/dev/null)
        body=$(cat "$TMP/health" 2>/dev/null)
        if [ "$code" = "200" ] && printf '%s' "$body" | grep -Eq '"status": *"ok"'; then
            return 0
        fi
        if ! timeout -k 5 10 systemctl is-active --quiet "$UNIT"; then
            warn "$UNIT stopped while waiting for it to answer (last answer: ${code:-none} ${body})."
            warn "It was restarted on $EXPECT; .deployed_revision is not written. journalctl -u $UNIT"
            exit 4
        fi
        if [ "$SECONDS" -ge "$deadline" ]; then
            warn "$UNIT was restarted on $EXPECT but did not answer ok within ${HEALTH_TIMEOUT}s"
            warn "(last answer: ${code:-none} ${body}). .deployed_revision is not written."
            warn "See journalctl -u $UNIT. To roll back: ./deploy.sh $BRANCH <the previous commit id>"
            exit 4
        fi
        sleep "$HEALTH_INTERVAL"
    done
}

main() {
    if [ "${1:-}" = "--section" ]; then
        shift
        cd "$(dirname "$(readlink -f "$0")")" || exit 1
        section "$@"
    fi

    BRANCH=${1:-master-main}
    EXPECT=${2:-}
    SCRIPT=$(readlink -f "$0")
    cd "$(dirname "$SCRIPT")" || exit 1

    if ! printf '%s' "$BRANCH" | grep -Eq '^[A-Za-z0-9][A-Za-z0-9._/-]*$' ||
       ! printf '%s' "$EXPECT" | grep -Eq "$HEX40"; then
        warn "Usage: ./deploy.sh master-main <full 40-character commit id>"
        warn "Deploys exactly that commit; it must already be on origin/master-main. Nothing was changed."
        exit 2
    fi
    REMOTE_REF="refs/remotes/origin/$BRANCH"
    settings

    local tool
    for tool in flock setsid timeout tail mktemp; do
        if ! command -v "$tool" >/dev/null 2>&1; then
            warn "$tool is needed to deploy. Nothing was changed."
            exit 3
        fi
    done
    # Held until this script and the checkout-and-restart section have both exited.
    exec 9>>"$HOME/.genizah-deploy.lock"
    if ! flock -n 9; then
        warn "Another deploy is running. Nothing was changed."
        exit 3
    fi

    TMP=$(mktemp -d "${TMPDIR:-/tmp}/genizah-deploy.XXXXXX") || exit 1
    trap 'rm -rf -- "$TMP"' EXIT
    trap 'warn "Interrupted before the checkout. The working tree was not changed."; exit 130' INT HUP TERM

    say "=== Genizah Search Deployment ==="
    say "Branch: $BRANCH"
    say "Commit: $EXPECT"
    say ""

    say "[1/5] Fetching and checking the commit..."
    if ! git fetch origin "+refs/heads/$BRANCH:$REMOTE_REF" > "$TMP/out" 2>&1; then
        show_file "$TMP/out"
        warn "git fetch failed. Nothing was changed."
        exit 1
    fi
    show_file "$TMP/out"
    if ! git merge-base --is-ancestor "$EXPECT^{commit}" "$REMOTE_REF" 2>/dev/null; then
        warn "$EXPECT is not on origin/$BRANCH. Nothing was changed."
        exit 1
    fi
    if git cat-file -e "$EXPECT:web/health.py" 2>/dev/null; then
        HEALTH=1
        PORT=$(health_port) || exit 2
        if ! command -v curl >/dev/null 2>&1; then
            warn "curl is needed to wait for the service to answer. Nothing was changed."
            exit 3
        fi
    else
        HEALTH=0
    fi

    say "[2/5] Installing the commit's dependencies (before the checkout)..."
    local name
    for name in $(git ls-tree --name-only "$EXPECT^{commit}"); do
        case "$name" in
            requirements*.txt)
                if ! git show "$EXPECT:$name" > "$TMP/$name"; then
                    warn "Could not read $name of $EXPECT. Nothing was changed."
                    exit 1
                fi ;;
        esac
    done
    if [ -f "$TMP/requirements-web.txt" ]; then
        REQS="$TMP/requirements-web.txt"
    else
        REQS="$TMP/requirements.txt"  # a commit from before the requirements were split per app
    fi
    if [ ! -f "$REQS" ] || [ ! -f "$TMP/requirements-lock.txt" ]; then
        warn "$EXPECT has no requirements file or no requirements-lock.txt. Nothing was changed."
        exit 1
    fi
    # shellcheck disable=SC1091
    if ! source venv/bin/activate; then
        warn "venv/bin/activate failed. Nothing was changed."
        exit 1
    fi
    # -c: every package, transitive ones included, at the version CI tested (requirements-lock.txt).
    if ! pip install -q -r "$REQS" -c "$TMP/requirements-lock.txt" > "$TMP/out" 2>&1; then
        show_file "$TMP/out"
        warn "pip install failed. The working tree was not changed; $UNIT still runs the old commit."
        exit 1
    fi
    show_file "$TMP/out"

    # Steps 3-4 in a new session with default signal dispositions (job control on for the launch,
    # so bash does not start it with SIGINT ignored), its output appended to the log.
    local old offset child tailer status
    old=$(git rev-parse HEAD) || exit 1
    offset=$(stat -c %s "$DEPLOY_LOG" 2>/dev/null || echo 0)
    set -m
    setsid -w bash "$SCRIPT" --section "$EXPECT" "$old" < /dev/null >> "$DEPLOY_LOG" 2>&1 &
    child=$!
    set +m
    trap 'kill "$tailer" 2>/dev/null
          warn ""
          warn "Interrupted. The checkout and restart of $EXPECT continue in the background (process $child);"
          warn "their output goes to $DEPLOY_LOG. No running revision is recorded: once they have finished,"
          warn "run ./deploy.sh $BRANCH $EXPECT again to wait for the service and record it."
          exit 130' INT HUP TERM
    tail -c +$((offset + 1)) -s 0.2 --pid="$child" -f "$DEPLOY_LOG" 9>&- 2>/dev/null &
    tailer=$!
    wait "$child"
    status=$?
    wait "$tailer" 2>/dev/null
    if [ "$status" -ne 0 ]; then
        warn "The checkout or the restart did not complete (see above and $DEPLOY_LOG)."
        exit 1
    fi

    trap 'warn ""
          warn "Interrupted while waiting for $UNIT, which was restarted on $EXPECT. No running revision is recorded."
          exit 130' INT HUP TERM
    if [ "$HEALTH" = 1 ]; then
        wait_until_healthy
    else
        say "[5/5] $EXPECT has no /healthz (web/health.py): checking the unit with systemctl is-active only."
        if ! timeout -k 5 10 systemctl is-active --quiet "$UNIT"; then
            warn "WARNING: $UNIT is not active after the restart; .deployed_revision is not written."
            exit 4
        fi
    fi
    record_running

    say ""
    say "=== Deployment complete ==="
    ( sudo systemctl status "$UNIT" --no-pager | grep -E '(Active|●)' ) 2>/dev/null || true
    return 0
}

# The whole file is read before anything runs, and nothing after this line is: the checkout
# replaces this very file.
main "$@"; exit $?
