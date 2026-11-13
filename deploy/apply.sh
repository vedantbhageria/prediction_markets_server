#!/bin/bash
# On the server: restart the programs whose code changed (see deploy/apply.py).
# One at a time: a second run while one is going says so and leaves.
cd "$(dirname "$0")/.." || exit 1
exec 9> /tmp/prediction-markets-deploy.lock
if ! flock -n 9; then
    echo "another deploy is running: nothing done"
    exit 0
fi
env -u VPN_PROXY .venv/bin/python deploy/apply.py "$@"
