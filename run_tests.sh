#!/bin/bash
# Every test, one after another, on the server (each builds its own schema and
# its own Redis prefix, beside the real data). Run before a push:
#
#   bash run_tests.sh              # every test: about 6 minutes
#   bash run_tests.sh --all        # the same (kept for old habits)
#   bash run_tests.sh similar api  # only these
#
# Exit status 0 only if every test run passed.
cd "$(dirname "$0")" || exit 1
QUICK="webcache livefeed links stake oddspapi discover ondemand similar monitor panels ratelimit access scan keyset api"
SLOW=""
case "${1:-}" in
    "")     TESTS="$QUICK" ;;
    --all)  TESTS="$QUICK $SLOW" ;;
    *)      TESTS="$*" ;;
esac
mkdir -p /tmp/pm_tests
failed=""
for t in $TESTS; do
    start=$(date +%s)
    timeout 3600 env -u VPN_PROXY .venv/bin/python "tests/${t}_test.py" > "/tmp/pm_tests/$t.out" 2>&1
    code=$?
    last=$(grep -v '^[[:space:]]*$' "/tmp/pm_tests/$t.out" | tail -1 | cut -c1-90)
    printf "%-10s %-6s %4ss  %s\n" "$t" "$([ $code -eq 0 ] && echo ok || echo FAILED)" "$(( $(date +%s) - start ))" "$last"
    [ $code -eq 0 ] || failed="$failed $t"
done
if [ -n "$failed" ]; then
    echo "failed:$failed   (output in /tmp/pm_tests/<test>.out)"
    exit 1
fi
echo "all passed"
