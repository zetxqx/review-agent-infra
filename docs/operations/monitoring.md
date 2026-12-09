# Monitoring

This page explains how to watch `review-agent-infra` traffic in real time with the `llm-d` Prometheus and Grafana stack. The monitoring stack and the `llm-d` scrape configuration belong to the `llm-d` deployment. This repository ships only the review-specific parts: the controller scrape target, the NetworkPolicy rule that lets Prometheus reach it, and the **Review Agent Traffic** dashboard.

## 1. What Is Collected

```mermaid
flowchart LR
    subgraph RS["review-system"]
        Ctrl["review-controller :8080/metrics (review_*)"]
    end
    subgraph RSB["review-sandbox"]
        Pods["Sandbox Pods"]
    end
    subgraph LLMD["llm-d namespace"]
        EPP["Router EPP :9090/metrics (llm_d_epp_*)"]
        MS["Model servers :8000/metrics (vllm:* or sglang:*)"]
    end
    subgraph MON["llm-d-monitoring"]
        Prom["Prometheus"]
        KSM["kube-state-metrics"]
        Graf["Grafana"]
    end
    Pods --> Ctrl -->|"x-llm-d-inference-fairness-id: repo"| EPP --> MS
    Prom -->|"PodMonitor (this repo)"| Ctrl
    Prom -->|"llm-d chart / Kustomize"| EPP
    Prom -->|"llm-d Kustomize"| MS
    KSM -.->|"Pod phase"| Pods
    Graf --> Prom
```

| Source | Metrics | Owner of the scrape configuration |
| :--- | :--- | :--- |
| `review-controller` | `review_runs_total`, `review_tokens_total`, `review_cached_tokens_total`, `review_run_duration_seconds`, `review_rate_limited_total` | This repository (`deploy/monitoring/podmonitor-controller.yaml`) |
| Router (EPP) | `llm_d_epp_*`, labeled with `fairness_id` and `priority` | `llm-d` router Helm chart (`monitoring.values.yaml`) |
| Model servers | `vllm:*` or `sglang:*` | `llm-d` Kustomize monitoring component |
| Sandbox Pods | `kube_pod_status_phase` | kube-state-metrics, installed with the monitoring stack |

The controller proxy sets `x-llm-d-inference-fairness-id` to the repository name (`owner/name`) on every upstream request. The router uses this value as the `fairness_id` label, so `llm_d_epp_*{fairness_id="owner/name"}` lines up with `review_*{repo="owner/name"}`. Traffic from other clients uses `fairness_id="default-flow"`.

## 2. Prerequisites on the llm-d Side

Follow the official `llm-d` observability guide. This repository does not install or configure any of the following:

1. Install the monitoring stack once per cluster with [Set Up the Monitoring Stack](https://github.com/llm-d/llm-d/blob/main/docs/operations/observability/setup.md) (`guides/recipes/observability/install-prometheus-grafana.sh`, namespace `llm-d-monitoring`).
2. Scrape the router and model servers with [Collect Metrics](https://github.com/llm-d/llm-d/blob/main/docs/operations/observability/metrics.md): add `guides/recipes/router/features/monitoring.values.yaml` to the router Helm release, and apply the `guides/recipes/modelserver/components/monitoring` Kustomize component in the model namespace.
3. Load the `llm-d` dashboards with `guides/recipes/observability/load-llm-d-dashboards.sh` (see [Use Grafana Dashboards](https://github.com/llm-d/llm-d/blob/main/docs/operations/observability/dashboards.md)).

> [!NOTE]
> The router serves `/metrics` behind Kubernetes TokenReview authentication by default (`--metrics-endpoint-auth=true`). The `llm-d` chart handles this when `monitoring.values.yaml` is applied. If the router was deployed outside the chart, use the manual `ServiceMonitor` fallback in the `llm-d` setup guide with a bearer token that can `get` the `/metrics` non-resource URL.

## 3. Deploy the Review Parts

```bash
make k8s-apply
make monitoring-apply
```

| File | Effect |
| :--- | :--- |
| `deploy/k8s/networkpolicy-review-system.yaml` | Allows Pods labeled `app.kubernetes.io/name: prometheus` in `llm-d-monitoring` to reach controller port `8080`. Port `8081` stays limited to `review-sandbox`. |
| `deploy/monitoring/podmonitor-controller.yaml` | `PodMonitor` in `review-system` that scrapes the controller `http` port every `10s`. |
| `deploy/monitoring/grafana/review-agent-traffic.json` | Dashboard, packaged by `deploy/monitoring/kustomization.yaml` as a ConfigMap in `llm-d-monitoring` with the `grafana_dashboard: "1"` label so the Grafana sidecar loads it. |

`make monitoring-apply` is separate from `make k8s-apply` because it requires the Prometheus Operator CRDs. If the monitoring stack runs in a namespace other than `llm-d-monitoring`, change the namespace in `deploy/monitoring/kustomization.yaml` and in the NetworkPolicy rule.

The public Ingress forwards only `/webhook/github`, so the unauthenticated controller `/metrics` endpoint is reachable only from inside the cluster.

## 4. Open the Dashboard

```bash
kubectl port-forward -n llm-d-monitoring svc/llmd-grafana 3000:80
```

Open `http://localhost:3000` and select **Review Agent Traffic**. The dashboard refreshes every `10s`.

| Row | Panels | Primary metrics |
| :--- | :--- | :--- |
| Review runs (controller) | Running and Pending sandboxes, finished runs by status, run duration, token throughput, prefix cache hit ratio, rate-limited triggers | `kube_pod_status_phase`, `review_*` |
| Inference traffic (llm-d router) | Requests per second by fairness ID, review share of router traffic, running requests, token rate, TTFT, end-to-end latency, errors, router and controller prefix cache hit ratios | `llm_d_epp_*` |
| Model servers (SGLang) | Running and queued requests, KV token usage, engine cache hit rate, generation throughput, engine queue time | `sglang:*` |

| Variable | Meaning |
| :--- | :--- |
| `repository` | Values of `review_runs_total{repo}`; also filters router panels through `fairness_id` |
| `sandbox namespace` | Namespace of sandbox Pods (default `review-sandbox`) |
| `model namespace` | Namespaces that expose `sglang:num_running_reqs` |

Panels that query `llm_d_epp_*` or `sglang:*` stay empty when the upstream is not `llm-d` or when the model server is vLLM.

## 5. Verify

1. In the Prometheus UI, open **Status > Targets** and confirm that `podMonitor/review-system/review-controller/0` is `UP`.
2. Query `review_runs_total` and `llm_d_epp_request_total{fairness_id!="default-flow"}`.
3. Trigger a review and confirm that the Running sandboxes, requests per second, and token rate panels rise together.
4. Over a 15-minute window, `increase(review_tokens_total{kind="prompt"})` and `increase(llm_d_epp_request_input_tokens_sum{fairness_id="<repo>"})` differ by less than 5%.

## 6. Troubleshooting

| Symptom | Cause | Fix |
| :--- | :--- | :--- |
| Controller target is `DOWN` with a timeout | NetworkPolicy blocks Prometheus | Apply `deploy/k8s/networkpolicy-review-system.yaml` and check the Prometheus Pod labels and namespace |
| Router target returns `401` or `403` | `/metrics` authentication is enabled | Apply `monitoring.values.yaml` to the router release, or use the manual fallback with a bearer token |
| Sandbox panels show no data | kube-state-metrics is not scraped | Enable kube-state-metrics in the monitoring stack |
| `priority` is constant and flow control panels in the `llm-d` dashboards are empty | No `InferenceObjective` named by `--objective`, or the `flowControl` feature gate is off | See the `llm-d` checklist in [High-Level Design](../design/hld.md) |
| Need per-run or per-turn detail | Session IDs are not metric labels | Use the controller structured logs or router request tracing |
