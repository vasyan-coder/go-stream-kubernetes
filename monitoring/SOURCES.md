# Источники конфигурации

1. Kind: установка, создание кластера и загрузка локальных образов. https://kind.sigs.k8s.io/docs/user/quick-start/
2. Ingress NGINX: установка Helm-чарта. https://kubernetes.github.io/ingress-nginx/deploy/
3. Kubernetes: Horizontal Pod Autoscaling. https://kubernetes.io/docs/concepts/workloads/autoscaling/horizontal-pod-autoscale/
4. Metrics Server: назначение, требования и параметры локального стенда. https://kubernetes-sigs.github.io/metrics-server/
5. Bitnami Redis: параметры architecture, master.kind и commonConfiguration. https://github.com/bitnami/charts/tree/main/bitnami/redis
6. Redis: maxmemory и политики вытеснения ключей. https://redis.io/docs/latest/develop/reference/eviction/
7. Prometheus Community: Helm-чарт Prometheus. https://github.com/prometheus-community/helm-charts/tree/main/charts/prometheus
8. Grafana: provisioning источников данных и дашбордов. https://grafana.com/docs/grafana/latest/administration/provisioning/
9. Grafana: установка в Kubernetes и ссылка на поддерживаемые community Helm charts. https://grafana.com/docs/grafana/latest/setup-grafana/installation/kubernetes/

Версии зафиксированы в scripts/deploy.sh; Redis дополнительно закреплен digest образа. Флаг metrics-server `--kubelet-insecure-tls` используется только для сертификатов локального Kind. Alertmanager принимает сигнал локально; внешние email/webhook-уведомления не настроены.
