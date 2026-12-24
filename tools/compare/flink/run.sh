#!/bin/sh
# Starts the Flink adapter: a standalone cluster of one job manager and one task manager, and
# the query of queries.py. Ends when either of them does.
set -eu
value() { sed -n "s/.*\"$1\":\([0-9]*\).*/\1/p" "$work"; }
work="$1"
cores="$(value cores)"
memory="$(value memory_mib)"
home="$(mktemp -d)"
export FLINK_CONF_DIR="$home/conf" FLINK_LOG_DIR="$home" JAVA_HOME=/opt/java/openjdk
export PATH="$JAVA_HOME/bin:$PATH"
cp -r /opt/flink/conf "$FLINK_CONF_DIR"
manager="${FLINK_JOBMANAGER_MIB:-1024}"
# What is left after the job manager and the client that submits the query.
tasks="${FLINK_TASKMANAGER_MIB:-$((memory - manager - 768))}"
opens="$(sed -n 's/^ *all: //p' /opt/flink/conf/config.yaml)"
cat > "$FLINK_CONF_DIR/config.yaml" <<END
jobmanager.rpc.address: localhost
jobmanager.memory.process.size: ${manager}m
taskmanager.memory.process.size: ${tasks}m
# The state is on the heap, so memory managed by Flink for RocksDB or batch work stays unused.
taskmanager.memory.managed.fraction: 0.05
taskmanager.numberOfTaskSlots: ${cores}
parallelism.default: ${cores}
state.backend.type: hashmap
execution.checkpointing.interval: 10s
execution.checkpointing.dir: file://$home/checkpoints
pipeline.object-reuse: true
pipeline.auto-watermark-interval: ${FLINK_WATERMARK_INTERVAL:-20ms}
execution.buffer-timeout.interval: ${FLINK_BUFFER_TIMEOUT:-10ms}
table.local-time-zone: UTC
env.java.opts.all: $opens
END
python /opt/sql/queries.py flink "$work" > "$home/query.sql"
/opt/flink/bin/jobmanager.sh start-foreground &
manager_process=$!
/opt/flink/bin/taskmanager.sh start-foreground &
tasks_process=$!
/opt/flink/bin/sql-client.sh -f "$home/query.sql"
while kill -0 "$manager_process" 2>/dev/null && kill -0 "$tasks_process" 2>/dev/null; do
    sleep 1
done
exit 1
