# The K8s way — single-container Spark on Kubernetes

Run Apache Spark 4.0 in a **single container** on Kubernetes, with JupyterLab
and the Spark UI exposed to your laptop.

> **This is not spark-on-k8s cluster mode.** Spark runs entirely inside one
> container as a single JVM in `local[*]` mode, using all cores allocated to
> the pod. Kubernetes just hosts that one container. This keeps the setup
> laptop-scale and identical, workload-wise, to the Pythonic way — you get the
> container/orchestration workflow without standing up a real cluster.

If you don't need Kubernetes at all, use the [Docker Compose
shortcut](#docker-compose-shortcut) instead.

| | |
|---|---|
| Spark | 4.0.1 (`local[*]` mode, single container) |
| Delta Lake | 4.0.0 (JARs pre-fetched at build time — works offline) |
| Base image | `python:3.12-slim` + OpenJDK 17 headless |
| Exposed ports | 8888 (JupyterLab), 4040 (Spark UI) |
| Resources | requests 1 CPU / 2Gi, limits 2 CPU / 4Gi |

## Files

| File | Purpose |
|---|---|
| `Dockerfile` | Builds the single-container Spark image; pre-fetches Delta JARs |
| `prefetch_delta.py` | Downloads/caches the Delta JARs during `docker build` |
| `smoke_test.py` | Tiered verification (core Spark + Delta), same as the Pythonic way |
| `deployment.yaml` | Kubernetes Deployment + Service |
| `docker-compose.yml` | Non-Kubernetes shortcut |

## Prerequisites

- **Docker** — to build the image.
- **A local Kubernetes** — [kind](https://kind.sigs.k8s.io/) or
  [minikube](https://minikube.sigs.k8s.io/), plus `kubectl`.
- Outbound access to Maven Central **at build time only** (to pre-fetch the
  Delta JARs). The running container needs no network access for Delta.

## Kubernetes quickstart (kind)

```bash
# 1. Create a local cluster
kind create cluster --name spark-local

# 2. Build the image
docker build -t learning-spark-local:latest .

# 3. Load the image into the kind cluster (kind does not use your host's
#    Docker images automatically)
kind load docker-image learning-spark-local:latest --name spark-local

# 4. Deploy
kubectl apply -f deployment.yaml

# 5. Wait for the pod to be ready
kubectl rollout status deployment/spark-local

# 6. Port-forward JupyterLab and the Spark UI to your laptop
kubectl port-forward service/spark-local 8888:8888 4040:4040
```

Then open **JupyterLab at <http://localhost:8888>** (no token — this is a
local single-user setup). While a Spark job is running, the **Spark UI is at
<http://localhost:4040>**.

### minikube variant

Steps 1 and 3 differ:

```bash
minikube start                                    # instead of: kind create cluster
minikube image load learning-spark-local:latest  # instead of: kind load docker-image
```

Steps 2, 4, 5, and 6 are identical.

### Verify inside the pod

```bash
kubectl exec deploy/spark-local -- python /workspace/smoke_test.py
```

Because the Delta JARs are baked into the image, **both tiers pass without
network access** — Tier 2 does not hit Maven at runtime.

### Clean up

```bash
kubectl delete -f deployment.yaml
kind delete cluster --name spark-local      # or: minikube delete
```

## Docker Compose shortcut

No Kubernetes required — just the container:

```bash
docker compose up --build
```

- JupyterLab: <http://localhost:8888>
- Spark UI (while a job runs): <http://localhost:4040>
- Notebooks you create under `/workspace/notebooks` persist in `./workspace`
  on your host.

Stop and remove with `docker compose down`.

## Notes and troubleshooting

- **Build needs Maven access.** The `prefetch_delta.py` step downloads the
  Delta JARs during `docker build`. If your build host is offline, remove that
  step from the `Dockerfile`; Delta will then resolve JARs at runtime instead
  (and require network access in the running container).
- **No auth by design.** JupyterLab starts with no token/password because this
  is a local, single-user environment reached only via `port-forward` or
  `localhost`. Do not expose it on a shared or public network.
- **`ImagePullBackOff`.** The manifest uses `imagePullPolicy: IfNotPresent`
  with a local image tag. Make sure you ran the `kind load docker-image` /
  `minikube image load` step so the cluster has the image.
- **Spark UI shows nothing.** Port 4040 only serves while a Spark job is
  active. Run a cell/job, then refresh.
