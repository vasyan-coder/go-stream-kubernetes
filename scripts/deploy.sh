#!/usr/bin/env bash
set -euo pipefail

project_dir=$(cd "$(dirname "$0")/.." && pwd)
state_dir=${STREAM_STATE_DIR:-"$project_dir/.state"}
cluster_name=${STREAM_CLUSTER_NAME:-stream-lab-20261206}
mkdir -p "$state_dir"
export KUBECONFIG="$state_dir/kubeconfig"
umask 077

for command in docker kind kubectl helm; do
  command -v "$command" >/dev/null || { echo "Required command: $command" >&2; exit 1; }
done

docker build -t go-stream-service:1.0.0 "$project_dir"
if ! kind get clusters 2>/dev/null | grep -Fxq "$cluster_name"; then
  kind create cluster --name "$cluster_name" --config "$project_dir/k8s/kind-config.yaml" \
    --kubeconfig "$KUBECONFIG" --wait 120s
else
  kind export kubeconfig --name "$cluster_name" --kubeconfig "$KUBECONFIG"
fi
kind load docker-image go-stream-service:1.0.0 --name "$cluster_name"
kubectl apply -f "$project_dir/k8s/namespace.yaml"
kubectl apply -f "$project_dir/k8s/metrics-server.yaml"

helm repo add prometheus-community https://prometheus-community.github.io/helm-charts
helm repo add grafana-community https://grafana-community.github.io/helm-charts
helm repo add ingress-nginx https://kubernetes.github.io/ingress-nginx
helm repo update

helm upgrade --install ingress-nginx ingress-nginx/ingress-nginx --version 4.15.1 \
  --namespace ingress-nginx --create-namespace -f "$project_dir/k8s/ingress-values.yaml" \
  --wait --timeout 5m
helm upgrade --install redis oci://registry-1.docker.io/bitnamicharts/redis --version 28.3.18 \
  --namespace stream-lab -f "$project_dir/k8s/redis-values.yaml" --wait --timeout 5m
kubectl apply -f "$project_dir/k8s/redis-service.yaml"
kubectl apply -f "$project_dir/k8s/app.yaml"

if [[ -n "${APP_CPU_REQUEST:-}" ]]; then
  kubectl -n stream-lab set resources deployment/go-stream-service --containers=app \
    --requests="cpu=$APP_CPU_REQUEST,memory=64Mi"
fi
kubectl -n stream-lab rollout restart deployment/go-stream-service

kubectl -n monitoring create configmap stream-dashboards \
  --from-file="$project_dir/monitoring/dashboards" --dry-run=client -o yaml | kubectl apply -f -
helm upgrade --install prometheus prometheus-community/prometheus --version 31.0.2 \
  --namespace monitoring -f "$project_dir/monitoring/prometheus-values.yaml" --wait --timeout 5m
helm upgrade --install grafana grafana-community/grafana --version 14.7.1 \
  --namespace monitoring -f "$project_dir/monitoring/grafana-values.yaml" --wait --timeout 5m

kubectl -n stream-lab rollout status deployment/go-stream-service --timeout=120s
kubectl -n kube-system rollout status deployment/metrics-server --timeout=120s
kubectl -n stream-lab get deployment,pods,services,ingress,hpa
echo "API: http://127.0.0.1:18081"
echo "Kubeconfig: $KUBECONFIG"
echo "Grafana: kubectl --kubeconfig '$KUBECONFIG' -n monitoring port-forward svc/grafana 13001:80"
echo "Prometheus: kubectl --kubeconfig '$KUBECONFIG' -n monitoring port-forward svc/prometheus-server 19090:80"
echo "Alertmanager: kubectl --kubeconfig '$KUBECONFIG' -n monitoring port-forward svc/prometheus-alertmanager 19093:9093"
