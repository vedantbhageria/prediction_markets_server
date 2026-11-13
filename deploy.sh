#!/bin/bash
# One command to deploy from the laptop (Git Bash, or "bash deploy.sh" from PowerShell):
#
#   bash deploy.sh                                   push, restart what changed
#   bash deploy.sh "Title" "What changed and why"    ...and add an entry to the viewer's log
#   bash deploy.sh --dry-run                         push, then only say what would restart
#   bash deploy.sh --all                             restart all ten programs
#   bash deploy.sh --force                           restart the venue programs even while
#                                                    Kalshi is unreachable from the server
#
# Commit first: only committed work is pushed. It pushes to the server only
# (never GitHub), then the server restarts just the programs whose files
# changed and applies the database layout if that changed (deploy/apply.py).
# The network here drops connections at times, so every step is tried again,
# and the server's part keeps going by itself if the connection is lost.
set -u
cd "$(dirname "$0")" || exit 1

FLAGS=""
WORDS=()
for a in "$@"; do
    case "$a" in
        --all|--force|--dry-run) FLAGS="$FLAGS $a" ;;
        -h|--help) sed -n '2,15p' "$0"; exit 0 ;;
        --*) echo "unknown option: $a" >&2; exit 2 ;;
        *) WORDS+=("$a") ;;
    esac
done
TITLE="${WORDS[0]:-}"
BODY="${WORDS[1]:-}"

REMOTE=$(git remote get-url server) || { echo "no git remote called 'server'" >&2; exit 1; }
HOST="${REMOTE%%:*}"
SSH="ssh -o ConnectTimeout=15 -o BatchMode=yes $HOST"

retry() {
    local i
    for i in 1 2 3 4 5 6 7 8 9 10; do
        "$@" && return 0
        echo "  no connection (the network blocks it at times): trying again in 20 s ($i/10)" >&2
        sleep 20
    done
    return 1
}
b64() { printf %s "$1" | base64 | tr -d '\r\n'; }

if [ -n "$(git status --porcelain --untracked-files=no)" ]; then
    echo "note: there are uncommitted changes; they are not deployed"
fi
HEAD=$(git rev-parse --short HEAD)
echo "pushing $HEAD to the server..."
retry git push server main || { echo "could not push" >&2; exit 1; }

RUN="deploy-$HEAD-$(date +%H%M%S)"
OUT="logs/deploy/$RUN.out"
echo "restarting what changed..."
retry $SSH "mkdir -p ~/logs/deploy && cd ~/prediction_markets_server && nohup bash deploy/apply.sh $FLAGS --title-b64 '$(b64 "$TITLE")' --body-b64 '$(b64 "$BODY")' --author-b64 '$(b64 "$(git config user.name)")' >> ~/$OUT 2>&1 < /dev/null &" \
    || { echo "could not reach the server to start the restart" >&2; exit 1; }

# The server's part runs by itself; wait for it (up to about 15 minutes).
for i in $(seq 1 90); do
    if $SSH "grep -q DEPLOY-DONE ~/$OUT" 2>/dev/null; then
        break
    fi
    sleep 10
done
retry $SSH "cat ~/$OUT" || { echo "the result is on the server in ~/$OUT" >&2; exit 1; }
! $SSH "grep -qE 'DEPLOY-DONE \((failed|with failures)\)' ~/$OUT" 2>/dev/null
