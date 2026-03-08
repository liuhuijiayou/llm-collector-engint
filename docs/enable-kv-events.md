# Enable KV Events on Inference Engines

## Requirements

| Engine | Min Version | KV Events Support |
|--------|------------|-------------------|
| SGLang | Any recent | Yes (native) |
| vLLM   | >= 0.9.2 (V1 engine) | Yes |
| vLLM   | 0.8.x (V0 engine) | No |

vLLM V1 engine requires GPU Compute Capability >= 8.0 (A100, H100, etc).

## SGLang

```bash
python -m sglang.launch_server \
  --model-path /models/your-model \
  --port 8000 \
  --kv-events-config '{"publisher": "zmq", "endpoint": "tcp://*:5557"}'
```

## vLLM (>= 0.9.2)

```bash
python -m vllm.entrypoints.openai.api_server \
  --model /models/your-model \
  --port 8000 \
  --enable-prefix-caching \
  --kv-events-config '{"enable_kv_cache_events": true, "publisher": "zmq", "endpoint": "tcp://*:5557"}'
```

## Config Options

| Field | Default | Description |
|-------|---------|-------------|
| enable_kv_cache_events | false | Master switch (vLLM only) |
| publisher | null | zmq or null |
| endpoint | tcp://*:5557 | ZMQ PUB bind address |
| replay_endpoint | null | ZMQ ROUTER for replay |
| buffer_steps | 10000 | Replay buffer size |
| hwm | 100000 | ZMQ high-water mark |

## K8s Annotation

```yaml
metadata:
  annotations:
    lucario.zoe.im/kv-event-endpoint: "tcp://$(POD_IP):5557"
```

## Internal Rollout

1. Staging: image >= 1.0.201 (vLLM 0.9.2), add --kv-events-config to entrypoint
2. Production: upgrade inference images to vLLM >= 0.9.2 or SGLang
3. Pass via CUSTOMIZE_ARGS or modify /entrypoint.sh
