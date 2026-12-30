# cofiswarm-observer-sdk

Shared observer/bus SDK for Cofiswarm. Go module path:
`github.com/keepdevops/cofiswarm-observer-sdk`.

It is the single source of truth for the observer wire contract and the shared
clients that announce presence, serve capability subjects, and publish alerts on
the `swarm.observer.*` bus — so Go (and Python) components stop drifting from
per-repo copies of the same protocol.

Part of Cofiswarm: https://keepdevops.github.io/cofiswarm-desktop/

**Owner:** Bret Kuhne, Coficube LLC · **License:** [Apache-2.0](LICENSE)

## Packages

| Path | Role |
|------|------|
| [`pkg/contract`](pkg/contract) | Wire contract: `SchemaVersion` (`1.0.0`), `swarm.observer.*` subjects/topics, schema-major gate (`MajorSupported`) |
| [`pkg/servicecomponent`](pkg/servicecomponent) | NATS service component: announce, capability-subject handlers behind the schema-major gate, hello re-announce, goodbye |
| [`pkg/buspresence`](pkg/buspresence) | HTTP presence client via `cofiswarm-zmq-bridge` (`/v1/publish`, hello SSE); optional native ZMQ PUB when `COFISWARM_ZMQ_PUBLISH_ADDR` is set (`zmqpub.go`) |
| [`python/cofiswarm_observer`](python/cofiswarm_observer) | Python port of `contract` + async NATS `ServiceComponent` |
| [`spec/log-format.md`](spec/log-format.md) | Agent log line format: `{timestamp} [{agent}] {level} {message}` under `/var/log/cofiswarm/agent_logs/` |

### Wire contract (`pkg/contract`)

- **Schema version:** `1.0.0` — announce and goodbye stamp `schema_version`; bumping the major rejects messages still on the old major.
- **Subjects / topics** (prefix `swarm.observer`):
  - `announce` / `goodbye` — component → bus (join / graceful leave)
  - `hello` — observer → components (re-announce)
  - `presence` / `alert` — bus → observers (online/offline and alerts)
- **Schema-major gate:** missing `schema_version` is tolerated (legacy); a mismatched major is rejected. Go `MajorSupported` also tolerates a non-string `schema_version` (JSON unmarshal to string fails → accept); Python `major_supported` still runs `major()` on whatever value is present (non-strings become major `0` via `str(...)`).

### NATS service component (`pkg/servicecomponent`)

Connects with infinite reconnect, announces on start, serves a map of capability
subjects with loud-error replies, re-announces on `swarm.observer.hello`, and
publishes goodbye on shutdown. Re-exports `SchemaVersion` and `Prefix` for
callers that only need subjects/replies from this package. In Go, `schema_version`
is auto-added only on error replies — handlers must include it on successful
replies (the Python port fills it via `setdefault` when omitted).

### HTTP / ZMQ presence (`pkg/buspresence`)

For components that reach the bus through `cofiswarm-zmq-bridge` without a NATS
client. Publishes online/offline presence and alerts. Hello re-announce over HTTP
SSE (`/v1/subscribe?topic=swarm.observer.hello`) requires `WatchHello`;
`StartPresence` starts that watch itself on the HTTP path. When
`COFISWARM_ZMQ_PUBLISH_ADDR` is set, presence/alerts publish over a native ZMQ
PUB socket instead of HTTP `/v1/publish` — a dial failure falls back to HTTP in
`Publisher` (`New`) and disables presence in `StartPresence`. Timer-based
re-announce applies only to `StartPresence` on that ZMQ path (not to direct
`Publisher` / `Announce` calls).

- Single component: `Announce` / `Goodbye`, or `StartPresence(...)` (returns a stop func)
- Roster owner: `AnnounceMembers` / `GoodbyeMembers`

### Python (`python/cofiswarm_observer`)

Mirrors the Go contract and async NATS `ServiceComponent` (`nats-py`). Install
from the `python/` directory (`pyproject.toml`).

## Go usage

```go
package main

import (
	"fmt"

	"github.com/keepdevops/cofiswarm-observer-sdk/pkg/contract"
	"github.com/keepdevops/cofiswarm-observer-sdk/pkg/servicecomponent"
)

func main() {
	fmt.Println(contract.SchemaVersion)       // 1.0.0
	fmt.Println(contract.SubjAnnounce)        // swarm.observer.announce
	fmt.Println(servicecomponent.SchemaVersion)
	// NATS component:
	// nc, _ := servicecomponent.Connect(natsURL, "my-service")
	// c := servicecomponent.New(nc, "my-service", "my-kind", map[string]servicecomponent.Handler{...})
	// _ = c.Start(); defer c.Shutdown()
}
```

Presence without NATS (bridge HTTP, or ZMQ when `COFISWARM_ZMQ_PUBLISH_ADDR` is set):

```go
package main

import (
	"os"

	"github.com/keepdevops/cofiswarm-observer-sdk/pkg/buspresence"
)

func main() {
	stop := buspresence.StartPresence(
		os.Getenv("COFISWARM_BRIDGE_URL"),
		"my-component",
		map[string]any{"name": "my-component"},
	)
	defer stop()
}
```

## Python usage

```python
from cofiswarm_observer import ServiceComponent, contract

assert contract.SCHEMA_VERSION == "1.0.0"
assert contract.SUBJ_ANNOUNCE == "swarm.observer.announce"

# async NATS component:
# nc = await ServiceComponent.connect(nats_url, "my-service")
# comp = ServiceComponent(nc, "my-service", "my-kind", {"my.subject": handler})
# await comp.start(); await comp.shutdown()
```

## Used by

Compiled from root `go.mod` files of keepdevops repos with `cofiswarm` in the
name that require this module. All 22 import `pkg/servicecomponent` and/or
`pkg/buspresence`:

- `cofiswarm-adapter-agentic`, `cofiswarm-adapter-openai-compat`
- `cofiswarm-agent-registry`, `cofiswarm-dispatch`, `cofiswarm-zmq-bridge`, `cofiswarm-observer-gateway`
- `cofiswarm-launcher`, `cofiswarm-slot-manager`, `cofiswarm-kvpool`
- `cofiswarm-orchestrate`, `cofiswarm-convert`
- `cofiswarm-mode-cascade`, `cofiswarm-mode-flat`, `cofiswarm-mode-pipeline`, `cofiswarm-mode-router`
- `cofiswarm-rag`, `cofiswarm-rag-worker`
- `cofiswarm-infer-llama`, `cofiswarm-infer-mlx`, `cofiswarm-infer-ollama`, `cofiswarm-infer-sglang`, `cofiswarm-infer-vllm`

Dispatch, agent-registry, zmq-bridge, and observer-gateway import only
`pkg/buspresence` from this SDK (not `pkg/servicecomponent`).

## Examples

- `examples/structlog_setup.py` — structured JSON logging via structlog (from orchestration telemetry)
- `examples/sink-agent-logs.yaml` — agent log sink contract (`/var/log/cofiswarm/agent_logs`)

## Test

```bash
make test    # standalone layout + examples gate
go test ./...
# needs nats-py (e.g. pip install 'nats-py>=2.6' or install from python/)
python3 python/tests/test_contract.py
```
