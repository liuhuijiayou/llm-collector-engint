FROM golang:1.24-alpine AS builder
RUN apk add --no-cache git
WORKDIR /src
COPY go.mod go.sum ./
ENV GOPROXY=https://goproxy.cn,direct
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /lucario ./cmd/lucario/

FROM alpine:3.21
RUN apk add --no-cache ca-certificates
COPY --from=builder /lucario /usr/local/bin/lucario
ENTRYPOINT ["lucario"]
