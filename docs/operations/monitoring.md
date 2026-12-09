# Monitoring

Watch `review-agent-infra` traffic in real time with the `llm-d` Prometheus and Grafana stack. The monitoring stack and the router and model server scrape configuration belong to the `llm-d` deployment. This repository ships only the controller scrape target, the NetworkPolicy rule that lets Prometheus reach it, and the **Review Agent Traffic** dashboard.

## 1. Set Up the llm-d Side

Follow the official `llm-d` [observability guide](https://github.com/llm-d/llm-d/blob/main/docs/operations/observability/README.md):

1. Install Prometheus and Grafana into `llm-d-monitoring` with `guides/recipes/observability/install-prometheus-grafana.sh`.
2. Scrape the router: layer `guides/recipes/router/features/monitoring.values.yaml` onto the router Helm release. It sets `router.monitoring.prometheus.auth.enabled: false`, which renders `--metrics-endpoint-auth=false` on the EPP so Prometheus scrapes `/metrics` without a bearer token.
3. Scrape the model servers: apply the `guides/recipes/modelserver/components/monitoring` Kustomize component in the model namespace.
4. Load the `llm-d` dashboards with `guides/recipes/observability/load-llm-d-dashboards.sh`.

> [!NOTE]
> The EPP enables `/metrics` authentication by default, and changing `--metrics-endpoint-auth` restarts the EPP Pod. If the router release cannot be upgraded, add `--metrics-endpoint-auth=false` to the `epp` container arguments and create a plain `PodMonitor` on its `metrics` port.

## 2. Deploy the Review Parts

```bash
make k8s-apply
make monitoring-apply
```

| File | Effect |
| :--- | :--- |
| `deploy/k8s/networkpolicy-review-system.yaml` | Allows Pods labeled `app.kubernetes.io/name: prometheus` in `llm-d-monitoring` to reach controller port `8080`. Port `8081` stays limited to `review-sandbox`. |
| `deploy/monitoring/podmonitor-controller.yaml` | Scrapes the controller `http` port every `10s`. |
| `deploy/monitoring/grafana/review-agent-traffic.json` | Dashboard, packaged as a ConfigMap in `llm-d-monitoring` with the `grafana_dashboard: "1"` label so the Grafana sidecar loads it. |

`make monitoring-apply` is separate from `make k8s-apply` because it requires the Prometheus Operator CRDs. If the monitoring stack runs in another namespace, change it in `deploy/monitoring/kustomization.yaml` and in the NetworkPolicy rule. The public Ingress forwards only `/webhook/github`, so controller `/metrics` is reachable only from inside the cluster.

## 3. Read the Dashboard

```bash
kubectl port-forward -n llm-d-monitoring svc/llmd-grafana 3000:80
```

Open `http://localhost:3000` and select **Review Agent Traffic** (refreshes every `10s`).

| Row | Shows | Metrics |
| :--- | :--- | :--- |
| Review runs | Running and Pending sandboxes, finished runs, run duration, token throughput, rate-limited triggers | `kube_pod_status_phase`, `review_*` |
| Inference traffic | Requests per second by fairness ID, review share, running requests, token rate, TTFT, latency, errors, prefix cache hit ratio | `llm_d_epp_*` |
| Model servers | Running and queued requests, KV token usage, cache hit rate, throughput, queue time | `sglang:*` |

The controller proxy sets `x-llm-d-inference-fairness-id` to the repository name on every upstream request, so `llm_d_epp_*{fairness_id="owner/name"}` lines up with `review_*{repo="owner/name"}`. Other clients use `fairness_id="default-flow"`. Router and SGLang panels stay empty when the upstream is not `llm-d` or the model server is vLLM.

## 4. Troubleshooting

| Symptom | Fix |
| :--- | :--- |
| Controller target times out | Apply `deploy/k8s/networkpolicy-review-system.yaml` and check the Prometheus Pod labels and namespace. |
| Router target returns `401` or `403` | The EPP still runs with `--metrics-endpoint-auth=true`; see section 1. |
| Sandbox panels are empty | Enable kube-state-metrics in the monitoring stack. |
| `priority` is constant and flow control panels are empty | Create the `InferenceObjective` named by `--objective` and enable the `flowControl` feature gate; see [High-Level Design](../design/hld.md). |
