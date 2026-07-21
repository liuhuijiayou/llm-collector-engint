#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
MODULE="git.corp.kuaishou.com/cloud/containercloud/lucario"
export PATH="$(go env GOPATH)/bin:${PATH}"

command -v protoc >/dev/null || { echo "protoc is required" >&2; exit 1; }

# go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.11
# go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.6.1

cd "$ROOT"
protoc -I pkg/api/grpc \
  --go_out=pkg/api/grpc/pb --go_opt=paths=source_relative \
  --go-grpc_out=pkg/api/grpc/pb --go-grpc_opt=paths=source_relative \
  lucario.proto
