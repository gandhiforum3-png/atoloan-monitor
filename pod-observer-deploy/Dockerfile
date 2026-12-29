# ── Build stage ───────────────────────────────────────────────────────────────
FROM python:3.12-slim AS builder

WORKDIR /build
COPY scripts/requirements.txt scripts/requirements-hub.txt ./
# One image for both charts: the hub (helm/pod-observer-hub) also needs boto3.
RUN pip install --no-cache-dir --prefix=/install -r requirements-hub.txt


# ── Runtime stage ─────────────────────────────────────────────────────────────
FROM python:3.12-slim

# kubectl is supported within ONE minor version of the API server (v1.36 -> 1.35–1.37
# clusters). For other clusters build with --build-arg KUBECTL_VERSION=v1.<server>.x;
# Pod Observer logs a warning and the dashboard shows a banner when they're too far apart.
# TARGETARCH is auto-populated by `docker buildx build --platform ...`. This
# makes the same Dockerfile produce a correct image for amd64 nodes (standard
# EKS/GKE/AKS) and arm64 nodes (Graviton, GKE ARM, Apple Silicon dev clusters)
# without any manual edits.
ARG KUBECTL_VERSION=v1.36.5
ARG TARGETARCH
RUN apt-get update && apt-get install -y --no-install-recommends curl ca-certificates && \
    curl -fsSL "https://dl.k8s.io/release/${KUBECTL_VERSION}/bin/linux/${TARGETARCH}/kubectl" \
         -o /usr/local/bin/kubectl && \
    echo "$(curl -fsSL "https://dl.k8s.io/release/${KUBECTL_VERSION}/bin/linux/${TARGETARCH}/kubectl.sha256")  /usr/local/bin/kubectl" \
         | sha256sum -c - && \
    chmod +x /usr/local/bin/kubectl && \
    apt-get purge -y curl && \
    apt-get autoremove -y && \
    rm -rf /var/lib/apt/lists/*

# Copy installed Python packages from builder
COPY --from=builder /install /usr/local

# Non-root user for security
RUN useradd --system --uid 1001 --no-create-home observer
USER observer

WORKDIR /app
COPY --chown=observer:observer scripts/ .

# When running in-cluster, kubectl automatically uses the mounted
# ServiceAccount token at /var/run/secrets/kubernetes.io/serviceaccount/
# No kubeconfig or KUBECONFIG env var needed.

EXPOSE 8080

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
  CMD python -c "import urllib.request; urllib.request.urlopen('http://localhost:8080/health')"

# Exactly ONE worker: each uvicorn worker is a separate process with its own
# watcher, remediation budgets and state writer. Two would double every fix.
CMD ["uvicorn", "api:app", "--host", "0.0.0.0", "--port", "8080", "--workers", "1"]