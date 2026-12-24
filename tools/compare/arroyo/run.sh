#!/bin/sh
# Starts the Arroyo adapter: the query of queries.py in Arroyo's own local cluster.
set -eu
cores="$(sed -n 's/.*"cores":\([0-9]*\).*/\1/p' "$1")"
state="$(mktemp -d)"
python /opt/sql/queries.py arroyo "$1" > "$state/query.sql"
# How long the source collects records before it passes them on; the default is 100 ms.
export ARROYO__PIPELINE__SOURCE_BATCH_LINGER="${ARROYO_LINGER:-10ms}"
export ARROYO__CHECKPOINT_URL="$state/checkpoints"
exec /opt/arroyo/arroyo run --parallelism "${ARROYO_PARALLELISM:-$cores}" \
    --state-dir "$state" "$state/query.sql"
