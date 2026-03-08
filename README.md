# Lucario

> Engine insight service — see through the inference engine's internal state.

Lucario is a real-time engine observability service that consumes internal events from inference engines (e.g., SGLang KV cache events) and exposes precise, actionable signals for intelligent request routing and scheduling.

## Why

Existing schedulers guess engine state by hashing request tokens and tracking assignments locally. This leads to:

- **Ghost caches** — scheduler thinks a prefix is cached, but the engine already evicted it
- **Stale views** — TTL-based expiry is too coarse for high-throughput scenarios
- **Cold restarts** — scheduler loses all state on restart

Lucario replaces guesswork with ground truth by consuming real-time events directly from the engine.

## Architecture

```
┌─────────────────┐     ZMQ PUB      ┌──────────────┐     gRPC/HTTP     ┌────────────┐
│  SGLang Engine   │ ──────────────→  │   Lucario    │ ←───────────────  │  Scheduler  │
│  (KV Events)     │   BlockStored    │              │   MatchPrefix()   │ (rayquaza)  │
│                  │   BlockRemoved   │  Real-time   │   GetCacheView()  │             │
│  SGLang Engine   │ ──────────────→  │  Cache Index │                   │             │
│  (KV Events)     │                  │              │                   │             │
└─────────────────┘                   └──────────────┘                   └────────────┘
```

## Core Features

- **Real-time KV cache tracking** — consume `BlockStored` / `BlockRemoved` / `AllBlocksCleared` events
- **Precise prefix matching** — query which instances actually hold a given prefix (no guessing)
- **Multi-engine support** — track multiple SGLang instances simultaneously
- **Hash-compatible** — SHA256 chain hash aligned with SGLang's internal hashing
- **Replay recovery** — leverage ZMQ replay endpoint to rebuild state after restart
- **Extensible signals** — designed to aggregate more engine metrics beyond KV cache

## Project Structure

```
lucario/
├── cmd/
│   └── lucario/          # Server entrypoint
├── pkg/
│   ├── consumer/         # ZMQ SUB — consume engine KV events
│   ├── index/            # Real-time cache index (block_hash → instances)
│   ├── hasher/           # SHA256 chain hash (aligned with SGLang)
│   └── api/              # gRPC + HTTP query interface
├── proto/
│   └── lucario.proto     # Service definition
└── deploy/
    └── kubernetes/       # K8s manifests
```

## Quick Start

```bash
# Start Lucario server
lucario serve \
  --engines "instance-1=tcp://10.0.0.1:5557,instance-2=tcp://10.0.0.2:5557" \
  --listen ":9090"

# SGLang side: enable KV events
python -m sglang.launch_server \
  --kv-events-config '{"publisher":"zmq","endpoint":"tcp://*:5557"}'
```

## Roadmap

- [ ] ZMQ consumer + real-time cache index
- [ ] gRPC MatchPrefix API
- [ ] SHA256 chain hash alignment with SGLang
- [ ] ZMQ replay for state recovery
- [ ] Engine auto-discovery (K8s watch)
- [ ] GPU memory / load signals aggregation
- [ ] Prometheus metrics exporter
- [ ] Dashboard UI

## License

Apache-2.0
