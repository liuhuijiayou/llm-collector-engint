FROM registry.corp.kuaishou.com/ksbase/build/nodejs/node:v1-20260601 AS web-builder
WORKDIR /web
COPY web/package.json web/package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY web/ ./
RUN npm run build

FROM registry.corp.kuaishou.com/ksbase/build/golang/golang:1.26-alpine-20260601 AS go-builder
WORKDIR /src
COPY go.mod go.sum ./
ENV GOPROXY=https://goproxy.corp.kuaishou.com,direct CGO_ENABLED=0
RUN go mod download
COPY . .
COPY --from=web-builder /web/dist ./web/dist
RUN go build -ldflags="-s -w" -o /lucario ./cmd/lucario/

FROM registry.corp.kuaishou.com/ksbase/os/os/kwaios:1.0.1-runner
RUN curl -fL --retry 3 --retry-connrefused -o /usr/local/bin/kcsize http://bs3-hb1.internal/image-kcsize/kcsize && \
    chmod a+x /usr/local/bin/kcsize && ln -sf /usr/local/bin/kcsize /usr/local/sbin/kcsize
COPY --from=go-builder /lucario /usr/local/bin/lucario
ENV START_COMMAND="/usr/local/bin/lucario server"
ENTRYPOINT ["/usr/local/bin/kcsize", "api"]
