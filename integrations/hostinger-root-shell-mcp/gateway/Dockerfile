# Preserve the upstream authenticated proxy binary and nonroot runtime.
# Rebuild only the image envelope so Docker's fallback port discovery cannot
# choose the loopback-only metrics listener, and add a static readiness probe.
FROM ghcr.io/babs/mcp-auth-proxy:2.1.0 AS upstream
FROM golang:1.27-alpine@sha256:8a5910f31396cd4d89662f56c68b3ae31d374308270a1c3bd96672ee5ed43414 AS probe
WORKDIR /src
COPY gateway/healthcheck.go gateway/healthcheck_test.go gateway/evidence.go gateway/evidence_test.go ./
RUN GO111MODULE=off CGO_ENABLED=0 go test . && \
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /healthcheck healthcheck.go evidence.go && \
    mkdir -p /gateway-evidence && touch /gateway-evidence/.initialized && chown -R 65532:65532 /gateway-evidence

FROM gcr.io/distroless/static-debian13:nonroot@sha256:e2e927ec666bae08560abb3c55d0659eceabb657f56b6782ab500a9fc7f555e3
COPY --from=upstream /usr/local/bin/mcp-auth-proxy /usr/local/bin/mcp-auth-proxy
COPY --from=probe /healthcheck /usr/local/bin/registry-gateway-health
COPY --from=probe --chown=65532:65532 /gateway-evidence/ /var/lib/registry-gateway-evidence/
USER nonroot:nonroot
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/mcp-auth-proxy"]
