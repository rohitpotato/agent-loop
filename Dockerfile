# Two images from one Dockerfile:
#   docker build --target loop    -t ghcr.io/rohitpotato/agent-loop:dev .
#   docker build --target sandbox -t ghcr.io/rohitpotato/agent-sandbox:dev .

FROM golang:1.27 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/loop ./cmd/loop \
 && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/sandboxd ./cmd/sandboxd

# The loop: no shell, non-root.
FROM gcr.io/distroless/static-debian12:nonroot AS loop
COPY --from=build /out/loop /loop
ENTRYPOINT ["/loop"]

# The sandbox: the daemon plus the tools the model uses.
FROM debian:trixie-slim AS sandbox
ARG TARGETARCH
# Keep within one minor version of the cluster's Kubernetes version.
ARG KUBECTL_VERSION=v1.34.2
RUN apt-get update \
 && apt-get install -y --no-install-recommends bash ca-certificates curl jq dnsutils \
 && rm -rf /var/lib/apt/lists/* \
 && curl -fsSLo /usr/local/bin/kubectl "https://dl.k8s.io/release/${KUBECTL_VERSION}/bin/linux/${TARGETARCH}/kubectl" \
 && chmod +x /usr/local/bin/kubectl
COPY --from=build /out/sandboxd /usr/local/bin/sandboxd
RUN mkdir -p /workspace && chown 10001:10001 /workspace
ENV HOME=/workspace
USER 10001:10001
WORKDIR /workspace
ENTRYPOINT ["/usr/local/bin/sandboxd"]
