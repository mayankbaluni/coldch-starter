# ColdChain Starter (Go + Rust)

An open-source **reference backend** for cold-chain telemetry: ingest → normalize → stream → rules/alerts → geo → commands → DCX file pipeline.
Designed to be simple to read, easy to extend, and production-minded.

## Why this repo
- **Go** for orchestration, APIs, rules, and team velocity.
- **Rust** for CPU-bound cores: geometry, DCX packing/validation.
- Clean queue boundaries (Kafka) so teams can swap implementations safely.

## Architecture (MVP)
```
Devices ──> [ingest-gateway-go] ──> Kafka(raw) ──> [rules-engine-go] ──> Kafka(alerts)
                               └─> Kafka(parse) ──> [geo-kernel-rs] ──> Kafka(geo)
User/API ──> [command-orchestrator-go] ──> Kafka(cmd) ──> [dcx-worker-rs] ──> ObjectStore
                                                                └─> Kafka(dcx-meta)
```

### Key topics
- `raw.telemetry` – line/json telemetry as received
- `norm.telemetry` – validated, normalized messages
- `alerts.events` – alerts emitted by rules engine
- `geo.annotations` – enrichment from geo-kernel
- `commands.jobs` – command jobs to execute (DCX, setpoint, etc.)
- `dcx.files.meta` – DCX file metadata events

## Quick start (docker compose)
```bash
docker compose -f deploy/docker-compose.yaml up --build
# Terminal A: run Go services (ingest, rules, command)
make run-go
# Terminal B: run Rust services (geo, dcx)
make run-rs
```

## Contribute
- Add a new processor by creating a service and subscribing/publishing to Kafka.
- Keep APIs boring and well-documented.
- Prefer **batch FFI** (HTTP/queue) over per-request cgo.
- PRs welcome: tests + diagrams please.
```