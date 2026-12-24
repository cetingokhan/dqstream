#!/bin/sh
# Starts the Stream DaQ adapter, with a Pathway worker for each processor it is given.
set -eu
cores="$(sed -n 's/.*"cores":\([0-9]*\).*/\1/p' "$1")"
export PATHWAY_THREADS="${STREAMDAQ_THREADS:-$cores}"
exec python /opt/streamdaq/adapter.py "$1"
