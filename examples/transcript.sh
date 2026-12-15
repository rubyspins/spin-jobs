#!/bin/sh
# The shop example end to end, for bin/check:
#
#   examples/transcript.sh DIR COMMAND...    # COMMAND runs the shop: Ruby or the binary
#
# Prints each shop command and its output, so the CRuby and native transcripts can be
# compared. The clock is fixed (SHOP_CLOCK_MS) except where it is moved on.
set -u
SHOP_DB="$1/shop.sqlite3"
shift
SHOP="$*"
export SHOP_DB
rm -f "$SHOP_DB" "$SHOP_DB-wal" "$SHOP_DB-shm"

step() {
  echo "\$ shop $*"
  eval "$SHOP \"\$@\"" 2>&1
  echo "(exit $?)"
}

SHOP_CLOCK_MS=1800000000000
export SHOP_CLOCK_MS
step book Ada
step book nobody
step jobs counts
step jobs once
step jobs once
step jobs once
SHOP_CLOCK_MS=1800000001000
step jobs once
step jobs list failed
step jobs show 2
step jobs retry 2
step jobs retry 1
step jobs show x
step book Carol

# The worker as its own process: it runs what is due, then SIGTERM stops it.
echo "\$ shop jobs work &"
(eval "exec $SHOP jobs work") > "$SHOP_DB.worker.log" 2>&1 &
worker=$!
tries=0
until eval "$SHOP jobs counts" | grep -q '^done 2$'; do
  tries=$((tries + 1))
  if [ "$tries" -gt 100 ]; then echo "worker did not finish Carol's job"; break; fi
  sleep 0.1
done
kill -TERM "$worker"
wait "$worker"
echo "(worker exit $?)"
step jobs counts
step jobs list pending
SHOP_CLOCK_MS=1800000002000
step jobs once
step jobs dismiss 2 checked by hand
step jobs dismiss 2
step jobs counts
