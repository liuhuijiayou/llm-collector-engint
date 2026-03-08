FROM golang:1.24-alpine AS builder
RUN apk add --no-cache git ca-certificates
WORKDIR /src
COPY go.mod go.sum ./
ENV GOPROXY=https://goproxy.cn,direct
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w \
    -X main.version=$(git describe --tags --always --dirty 2>/dev/null || echo dev) \
    -X main.commit=$(git rev-parse --short HEAD 2>/dev/null || echo unknown) \
    -X main.date=$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
    -o /lucario ./cmd/lucario/

FROM alpine:3.21
LABEL org.opencontainers.image.source="https://github.com/peterzhang/lucario"
LABEL org.opencontainers.image.description="Lucario KV cache index service"
RUN apk add --no-cache ca-certificates curl
COPY --from=builder /lucario /usr/local/bin/lucario
EXPOSE 50051 8080
HEALTHCHECK --interval=10s --timeout=3s CMD curl -sf http://localhost:8080/healthz || exit 1
ENTRYPOINT ["lucario"]
