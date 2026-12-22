#!/bin/sh
# Installs the chart with an image into a throwaway kind cluster, and checks that the pod gets
# ready, writes a result to its volume and refuses values it cannot work with. Then installs the
# demo and waits for a result to reach its subscriber.
# Needs docker, kind, kubectl and helm.
#
#   sh deploy/helm-test.sh <image as repository:tag>
set -eu
image="$1"
chart="$(dirname "$0")/helm/dqstream"
cluster="dqstream-test-$$"
folder=$(mktemp -d)

clean_up() {
    kind delete cluster --name "$cluster" >/dev/null 2>&1 || true
    rm -f "$folder/kubeconfig" "$folder/pipelines.yaml" "$folder/values.yaml"
    rmdir "$folder"
}
trap clean_up EXIT
# The current context of the person who runs this stays as it was.
export KUBECONFIG="$folder/kubeconfig"

cat >"$folder/pipelines.yaml" <<'PIPELINES'
version: 1
pipelines:
  - name: smoke
    source: { kind: file, path: /data/orders.ndjson, position_file: orders.position }
    sinks: [{ kind: file, path: results.ndjson }]
    processing: { window_size: 2 }
    targets:
      - field: amount
        extract: { mode: json_root, rule: $.amount }
        checks:
          - { kind: null_ratio, config: { max_null_ratio: 0.5 } }
PIPELINES
cat >"$folder/values.yaml" <<'VALUES'
persistence: { enabled: true }
extraVolumes: [{ name: orders, configMap: { name: orders } }]
extraVolumeMounts: [{ name: orders, mountPath: /data }]
VALUES

helm lint --strict "$chart" --set-file "pipelineFile=$folder/pipelines.yaml"
helm lint --strict "$chart" --set demo.enabled=true
for refused in "nameOverride=x" "pipelineFile=x,existingConfigMap=y" "pipelineFile=x,replicas=2"; do
    if helm template test "$chart" --set "$refused" >/dev/null 2>&1; then
        echo "error: the chart accepted $refused" >&2
        exit 1
    fi
done

kind create cluster --name "$cluster" --wait 120s
kind load docker-image "$image" --name "$cluster"
kubectl create configmap orders --from-literal=orders.ndjson='{"amount":1}
{"amount":null}
'
if ! helm install test "$chart" --wait --timeout 3m \
    --set "image.repository=${image%:*}" --set "image.tag=${image##*:}" \
    --values "$folder/values.yaml" --set-file "pipelineFile=$folder/pipelines.yaml"; then
    kubectl describe pods >&2
    kubectl logs deployment/test-dqstream >&2 || true
    exit 1
fi

tries=0
until kubectl exec deployment/test-dqstream -- grep -q null_ratio results.ndjson 2>/dev/null; do
    tries=$((tries + 1))
    if [ "$tries" -ge 30 ]; then
        echo "error: no result was written" >&2
        kubectl logs deployment/test-dqstream >&2
        exit 1
    fi
    sleep 1
done
helm uninstall test --wait

if ! helm install demo "$chart" --wait --timeout 8m --namespace demo --create-namespace \
    --set demo.enabled=true --set "image.repository=${image%:*}" --set "image.tag=${image##*:}"; then
    kubectl --namespace demo describe pods >&2
    exit 1
fi
tries=0
until kubectl --namespace demo logs deployment/demo-dqstream-demo-subscriber 2>/dev/null | grep -q null_ratio; do
    tries=$((tries + 1))
    if [ "$tries" -ge 60 ]; then
        echo "error: no result reached the demo's subscriber" >&2
        kubectl --namespace demo logs deployment/demo-dqstream >&2
        kubectl --namespace demo logs deployment/demo-dqstream-demo-publisher >&2
        exit 1
    fi
    sleep 2
done
kubectl --namespace demo logs deployment/demo-dqstream-demo-subscriber | tail -n 1
echo "helm test passed"
