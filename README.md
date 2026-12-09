# review-agent-infra

A self-hosted pull request review platform for `llm-d`. It runs open-source coding agents in isolated sandboxes against self-hosted models and posts deduplicated review comments on GitHub.

## How It Works

```mermaid
flowchart LR
    PR["GitHub PR or CLI"] --> Ctrl["Controller"]
    Ctrl -->|"Source bundle"| Sandbox["Isolated Sandbox"]
    Sandbox <-->|"Model traffic and findings"| Ctrl
    Ctrl <-->|"Inference"| LLM["llm-d / vLLM"]
    Ctrl -->|"Review comments"| PR
```

The repository builds three tools:

- **`bin/controller`**: Receives GitHub webhooks or polls GitHub PRs and `/review` comments (`--trigger-mode=poll`), starts review sandboxes, proxies model traffic, and posts review comments.
- **`review-kit`**: Prepares the sandbox workspace, runs a coding agent, and normalizes its findings.
- **`bin/reviewctl`**: Reviews local commits or compares coding agents side by side from the command line.

## Supported Integrations

| Layer | Options |
| :--- | :--- |
| Triggers and publishing | GitHub App, local Git CLI (`reviewctl`) |
| Sandboxes | Kubernetes (gVisor, Kata), Docker, local process |
| Coding agents | OpenHands, PR-Agent, Codex CLI, mini-SWE-agent, OpenCode, Goose, Aider |
| Model backends | `llm-d` gateway, vLLM, Ollama |

## Quick Start

### Build and Test

```bash
make build
make test
make smoke
```

### Run a Local Review

Compare coding agents on a local repository with the built-in mock backend:

```bash
./bin/reviewctl compare \
  --repo /path/to/repo \
  --commit HEAD \
  --harnesses single-shot,mock-llm \
  --mock-upstream
```

Run a review against a live `llm-d` gateway (pass `--upstream-kind vllm-direct` for standalone vLLM):

```bash
./bin/reviewctl review \
  --repo /path/to/repo \
  --base main --head HEAD \
  --harness openhands \
  --upstream-url http://127.0.0.1:8000 \
  --upstream-model Qwen/Qwen3-Coder-30B-A3B-Instruct
```

### Deploy to Kubernetes

Build the container images and apply the manifests in `deploy/k8s/` (default `--trigger-mode=webhook`):

```bash
make docker-build docker-build-control-plane
make k8s-apply
```

For private clusters without public inbound ingress, deploy the outbound-only polling overlay in `deploy/k8s/polling/` (omits `ingress.yaml`, `GITHUB_WEBHOOK_SECRET`, and public `:8080` load-balancer rules, and passes `--trigger-mode=poll --trigger-poll-seconds=30 --trigger-poll-repos=...`):

```bash
kubectl apply -f deploy/k8s/namespaces.yaml
kubectl apply -f deploy/k8s/rbac.yaml
kubectl apply -f deploy/k8s/networkpolicy.yaml
kubectl apply -f deploy/k8s/polling/networkpolicy-review-system.yaml
kubectl apply -f deploy/k8s/polling/controller.yaml
```

Pass `--max-runs-per-author-window` on `bin/controller` to configure the per-author sliding-window rate limit (unset or `0` means `10` runs per author per 10 minutes; a negative value such as `-1` disables the per-author limit).

## Documentation

- [Architecture Overview](docs/architecture.md): Pipeline, wire formats, and trust boundaries.
- [High-Level Design](docs/design/hld.md): Plugin boundaries, sandboxing, normalization, and `llm-d` setup.
- [Monitoring](docs/operations/monitoring.md): Real-time traffic dashboards with the `llm-d` Prometheus and Grafana stack.
- [Contributor Rules](AGENTS.md): Engineering conventions, codegen commands, and test checks.
