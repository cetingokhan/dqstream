#!/bin/sh
# Tries a release image: it says its version, accepts a configuration with TLS and SASL, answers
# health probes and stops cleanly. Needs no Kafka.
#
#   sh deploy/smoke-test.sh <image>
set -eu
image="$1"
name="dqstream-smoke-$$"
folder=$(mktemp -d)
# The container's user has to read it.
chmod 755 "$folder"

clean_up() {
    docker rm --force "$name" >/dev/null 2>&1 || true
    rm -f "$folder/pipelines.yaml"
    rmdir "$folder"
}
trap clean_up EXIT

cat >"$folder/pipelines.yaml" <<'PIPELINES'
version: 1
pipelines:
  - name: smoke
    source:
      kind: kafka
      connection: "nowhere.invalid:9093"
      topic: orders
      group_id: smoke
      security: { protocol: sasl_ssl, mechanism: SCRAM-SHA-512, username: u, password: "${PASSWORD}" }
    sinks: [{ kind: kafka, connection: "nowhere.invalid:9092", topic: results }]
    processing: { window_size: 10 }
    targets:
      - field: amount
        extract: { mode: json_root, rule: $.amount }
        checks:
          - { kind: null_ratio, config: { max_null_ratio: 0.5 } }
PIPELINES
chmod 644 "$folder/pipelines.yaml"

docker run --rm "$image" --version
docker run --rm -e PASSWORD=x -v "$folder:/etc/dqstream:ro" "$image" check

docker run --detach --name "$name" -e PASSWORD=x -v "$folder:/etc/dqstream:ro" \
    --publish 127.0.0.1::9000 "$image" >/dev/null
address=$(docker port "$name" 9000/tcp | head -n 1)
tries=0
until curl --silent --fail "http://$address/livez" >/dev/null; do
    tries=$((tries + 1))
    if [ "$tries" -ge 30 ]; then
        echo "error: no answer on /livez" >&2
        docker logs "$name" >&2
        exit 1
    fi
    sleep 1
done
curl --silent "http://$address/readyz"
echo

docker stop --time 30 "$name" >/dev/null
status=$(docker inspect --format '{{.State.ExitCode}}' "$name")
if [ "$status" != 0 ]; then
    echo "error: stopped with exit code $status" >&2
    docker logs "$name" >&2
    exit 1
fi
echo "smoke test passed"
