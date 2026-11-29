#!/usr/bin/env bash
# End-to-end test on kind with a real KEDA: installs the chart, creates a
# ScaledObject with the mock provider and checks the core promise of this
# project: the target has the extra replicas Ready *before* the post goes
# live, and returns to normal after the hold time.
#
#   ./test/e2e/kind.sh          run (creates the kind cluster unless CREATE_CLUSTER=false)
#   ./test/e2e/kind.sh dump     print diagnostics
#
# Needs docker, kind, helm and kubectl.
set -euo pipefail
cd "$(dirname "$0")/../.."

CLUSTER=${KIND_CLUSTER:-kss-e2e}
CREATE_CLUSTER=${CREATE_CLUSTER:-true}
KEDA_CHART_VERSION=${KEDA_CHART_VERSION:-2.21.1}
IMAGE=ghcr.io/gerr1t/keda_social_scaler:e2e
NS=kss-e2e

# Schedule: post at +4m, lead 3m, hold 2m. Floor 1 × 5 = 5 replicas.
POST_AT=240 LEAD=180 HOLD=120 WANT=5

log() { echo "[$(date -u +%H:%M:%S)] $*"; }

dump() {
  set +e
  kubectl -n keda get pods -o wide
  kubectl -n keda logs keda-social-scaler-test-grpc 2>/dev/null
  kubectl -n keda logs deploy/keda-social-scaler --tail=200
  kubectl -n keda logs deploy/keda-operator --tail=100
  kubectl -n "$NS" describe scaledobject demo
  kubectl -n "$NS" describe hpa
  kubectl -n "$NS" get events --sort-by=.lastTimestamp
}

if [[ "${1:-}" == "dump" ]]; then dump; exit 0; fi

if [[ "$CREATE_CLUSTER" == "true" ]] && ! kind get clusters | grep -qx "$CLUSTER"; then
  log "creating kind cluster $CLUSTER"
  kind create cluster --name "$CLUSTER" --wait 120s
fi

log "building and loading $IMAGE"
docker build -q --build-arg VERSION=e2e -t "$IMAGE" .
kind load docker-image "$IMAGE" --name "$CLUSTER"

log "installing KEDA $KEDA_CHART_VERSION"
helm repo add kedacore https://kedacore.github.io/charts --force-update >/dev/null
helm upgrade --install keda kedacore/keda --version "$KEDA_CHART_VERSION" -n keda --create-namespace --wait --timeout 5m

log "installing keda-social-scaler"
helm upgrade --install keda-social-scaler deploy/helm/keda-social-scaler -n keda --wait --timeout 3m \
  --set image.repository="${IMAGE%:*}" --set image.tag=e2e --set image.pullPolicy=Never \
  --set logLevel=debug --set observer.enabled=true --set shutdownDelay=1s
# Helm's --wait can return before the pods are Ready; wait explicitly.
kubectl -n keda rollout status deploy/keda-social-scaler --timeout 2m
kubectl -n keda rollout status deploy/keda-operator --timeout 2m
helm test keda-social-scaler -n keda --timeout 2m --logs

kubectl create namespace "$NS" --dry-run=client -o yaml | kubectl apply -f -
kubectl -n "$NS" apply -f - <<EOF
apiVersion: apps/v1
kind: Deployment
metadata: { name: demo }
spec:
  selector: { matchLabels: { app: demo } }
  template:
    metadata: { labels: { app: demo } }
    spec:
      containers:
        - name: web
          image: registry.k8s.io/pause:3.10
          resources: { requests: { cpu: 1m, memory: 4Mi } }
EOF
kubectl -n "$NS" rollout status deploy/demo --timeout 2m

START=$(date +%s)
# Absolute time: relative mock offsets ("+4m") restart counting when the
# scaler restarts, which this test does on purpose.
iso() { date -u -d "@$1" +%Y-%m-%dT%H:%M:%SZ 2>/dev/null || date -u -r "$1" +%Y-%m-%dT%H:%M:%SZ; }
POST_TIME=$(iso $(( START + POST_AT )))
kubectl -n "$NS" apply -f - <<EOF
apiVersion: keda.sh/v1alpha1
kind: ScaledObject
metadata: { name: demo }
spec:
  scaleTargetRef: { name: demo }
  minReplicaCount: 1
  maxReplicaCount: 10
  pollingInterval: 5
  fallback: { failureThreshold: 3, replicas: 1, behavior: currentReplicasIfHigher }
  advanced:
    horizontalPodAutoscalerConfig:
      behavior:
        scaleUp:
          stabilizationWindowSeconds: 0
          policies: [{ type: Percent, value: 1000, periodSeconds: 15 }]
        scaleDown:
          stabilizationWindowSeconds: 0
          policies: [{ type: Percent, value: 100, periodSeconds: 15 }]
  triggers:
    - type: external
      metricType: AverageValue
      metadata:
        scalerAddress: keda-social-scaler.keda.svc.cluster.local:9090
        provider: mock
        mock.events: "${POST_TIME}=load:high"
        baselineReplicas: "1"
        factors: "high=${WANT}"
        leadTime: "${LEAD}s"
        holdTime: "${HOLD}s"
EOF

ready() { kubectl -n "$NS" get deploy demo -o jsonpath='{.status.readyReplicas}' 2>/dev/null || true; }
spec() { kubectl -n "$NS" get deploy demo -o jsonpath='{.spec.replicas}' 2>/dev/null || true; }

wait_until() { # <deadline-seconds-after-start> <description> <test command...>
  local deadline=$1 what=$2; shift 2
  while ! "$@"; do
    if (( $(date +%s) - START > deadline )); then
      log "FAIL: $what not reached within ${deadline}s"; dump; exit 1
    fi
    sleep 3
  done
  log "ok: $what at +$(( $(date +%s) - START ))s"
}

# Before the window opens (+60s), the floor is the baseline.
sleep 30
[[ "$(spec)" == "1" ]] || { log "FAIL: scaled before the window opened (spec=$(spec))"; dump; exit 1; }
log "ok: still 1 replica before the window"

# The window opens at POST_AT-LEAD; all replicas must be Ready before POST_AT.
wait_until $(( POST_AT - 5 )) "$WANT replicas Ready before the post goes live" bash -c "[[ \"\$(kubectl -n $NS get deploy demo -o jsonpath='{.status.readyReplicas}')\" == \"$WANT\" ]]"

# Kubernetes Event on the ScaledObject.
kubectl -n "$NS" get events --field-selector involvedObject.name=demo,reason=ScaleWindowOpened -o name | grep -q . \
  || { log "FAIL: no ScaleWindowOpened event"; dump; exit 1; }
log "ok: ScaleWindowOpened event recorded"

# Schedule snapshot ConfigMap.
kubectl -n keda get configmap -l app.kubernetes.io/component=schedule-snapshot -o name | grep -q . \
  || { log "FAIL: no schedule snapshot ConfigMap"; dump; exit 1; }
log "ok: schedule snapshot stored"

# Restarting the scaler during the window must not drop the replicas.
kubectl -n keda rollout restart deploy/keda-social-scaler
kubectl -n keda rollout status deploy/keda-social-scaler --timeout 2m
[[ "$(spec)" == "$WANT" ]] || { log "FAIL: replicas changed during scaler restart (spec=$(spec))"; dump; exit 1; }
log "ok: replicas held during scaler restart"

# After POST_AT+HOLD the floor drops back and the HPA scales down.
wait_until $(( POST_AT + HOLD + 150 )) "back to 1 replica after the hold time" bash -c "[[ \"\$(kubectl -n $NS get deploy demo -o jsonpath='{.spec.replicas}')\" == \"1\" ]]"

log "PASS"
