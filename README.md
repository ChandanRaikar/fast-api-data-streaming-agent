# Stream Agent 1.0.0 — production-oriented release candidate

Real-time Kafka + Redis + Python analytics agent. Learns a separate online baseline for each metric source, detects outliers, sends advisory analysis asynchronously, and exposes an SSE monitoring dashboard. Runs without external LLM credentials by default.

This version contains production-oriented code and deployment configurations, not a certified or deployed production service. **The provided production manifests require your own Kafka cluster, Redis service, image registry, credentials, ingress domain/certificate, egress settings and monitoring system.** Live integration, failover, load, dependency and image security checks must pass before a go-live.

## Architecture

```text
TLS ingress / validated direct Kafka producers
                  |
                  v
                Kafka: stream.events
                  |
      Detector group (batch transactions, read_committed)
                  |
        +---------+---------+
        |                   |
 Redis baseline +       Kafka: stream.decisions
 provenance + activity      | transactional offsets
        |                   +--> Kafka: stream.alerts
        |                             |
        |                     Analyst group (single event
        |                       transactions, optional LLM)
        |                             |
        +-----------------------------+--> Kafka: stream.insights
        |
 FastAPI stats + SSE monitoring

Malformed records / conflicts / capacity errors --> stream.dlq
```

### What's new from v0.1

- Kafka output records and input offsets are committed in **one broker transaction**. Consumers use read_committed.
- Redis WATCH/MULTI atomically persists baselines, decision/insight provenance, counts and activity. Replaying the original Kafka offset re-emits its stored result; a distinct Kafka offset with the same event ID is suppressed within the retention window.
- Detector workers batch Kafka records (up to 50 default), analyst processes individually to isolate model latency.
- Stable StatefulSet transaction IDs, bounded request bodies, shared Redis fixed-window quotas, separately scoped ingest/read API credentials, SSE connection limits, production TLS/SASL/mTLS requirements, no raw payload in DLQ, non-root runtime, no public metrics port.
- Internal process metrics, readiness/liveness, Prometheus alert examples, Kubernetes deployments/statefulsets/PDBs/HPA/ingress/network policies and CI pipeline.

## 1. Local validation on Windows, macOS or Linux

Requires Docker Engine/Compose v2 and Python >=3.11 for host-side smoke tests. Extract the zip, open a shell in the project root:

```bash
docker compose up --build -d
docker compose ps
docker compose run --rm demo
```

Dashboard: http://localhost:8000
Swagger: http://localhost:8000/docs
Health: http://localhost:8000/health

The demo sends 120 readings including spikes; the detector warms up using 20 readings, then flags outliers. Optional rule-based insights are generated without a model. Run the full stack smoke tests:

```bash
python scripts/smoke_test.py
docker compose run --rm demo python -m stream_agent.contract
```

The second test verifies **Kafka read-committed results**, duplicate suppression, anomaly topic, analyst output, Redis state and sanitized DLQ output. It uses default thresholds and unique source IDs. It does not simulate crash/failover; follow the release gates in PRODUCTION.md.

For continuous synthetic traffic:

```bash
docker compose run --rm demo python -m stream_agent.demo --count 0 --interval 0.4
```

Local services are accessible on loopback only. Use `docker compose down` to stop; `docker compose down -v` also destroys stored data.

## 2. API and schema

```json
{
  "event_id":"eb1b37ab-6562-4066-a875-1a93806ee985",
  "source":"edge-01",
  "metric":"request_latency_ms",
  "timestamp":"2026-12-25T09:00:00Z",
  "value":102.5,
  "tags":{"environment":"demo"}
}
```

Production requires explicit UUID and timezone-aware timestamp; clients retry the identical payload with identical identity. Direct Kafka messages must use key `source:metric`.

```bash
curl -X POST http://localhost:8000/api/events \
  -H "Content-Type: application/json" \
  -d '{"event_id":"eb1b37ab-6562-4066-a875-1a93806ee985","source":"edge-01","metric":"request_latency_ms","timestamp":"2026-12-25T09:00:00Z","value":102.5}'
```

| Endpoint | Scope |
|---|---|
| POST /api/events | Ingest key; 202 only after Kafka acknowledgement |
| GET /api/stats | Read key |
| GET /api/activity?limit=50 | Read key |
| GET /api/stream?cursor=0-0 | Read key; SSE with retained replay |
| GET /health | Read key; dependencies |
| GET / | Static dashboard (data still authenticated) |
| GET /metrics, /livez, /readyz | Internal port 9100, **not exposed by public service** |

Send the relevant secret in X-API-Key. The dashboard uses the read-only key, stored in memory only. Do not paste the ingest secret into the dashboard. Production disables Swagger/OpenAPI; development docs show the API. HTTP 429 includes Retry-After. An uncertain 503 ingestion response includes the event needed for safe retry.

SSE supports Last-Event-ID or cursor query parameter. Activity is a bounded operational feed and not an audit log. Clients reauthenticate when streams reconnect (maximum one hour connection duration). Redis Streams trimming may leave gaps; use Kafka retention for historical data. API readiness checks Redis + topic metadata, not worker lag.

## 3. Detection and AI

The online Welford algorithm uses constant-size state per source:metric.

```text
z = (value - prior_mean) / max(prior_sample_std, MIN_STD)
abs(z) >= Z_THRESHOLD      -> warning
abs(z) >= 2 * Z_THRESHOLD  -> critical
```

Outliers do not train the baseline. Warmup samples always train it. Processing is Kafka ordering, not event-time windows. This implementation has no drift adaptation, seasonality, event-time reorder or model training; these may be required for your workload. Adjust thresholds to units, expected distribution, false-positive cost and warmup behavior.

The analyst uses offline deterministic recommendation rules by default. Configure optional OpenAI-compatible endpoint in local .env or production analyst Secret:

```dotenv
AI_BASE_URL=https://your-trusted-model.example/v1
AI_MODEL=your-model
AI_API_KEY=your-secret
AI_TIMEOUT_SECONDS=12
```

Only numeric anomaly facts are sent (not tags/source/metric labels). Numeric facts may still be sensitive; obtain the required data processing agreement/governance before enabling an external LLM. Recommendations are advisory; no actions or tools are automatically executed. Failed model calls fall back to rules.

## 4. Reliability contract

| Layer | Guarantee / boundary |
|---|---|
| Kafka | Transactional outputs + source offsets; consumers must use read_committed |
| Redis | Atomic optimistic state update within standalone primary model |
| Duplicate input | Same event ID and payload at different offsets suppressed while dedup state is retained |
| Redis vs Kafka | Not one distributed transaction; Redis state may be visible before the broker transaction commits |
| Failure | Uncommitted records resume from Kafka after worker restart; cached original record provenance enables replay |
| Redis state loss / dedup expiry | Duplicate scoring/output possible; choose retention >= maximum replay horizon |
| DLQ | Reason code, original Kafka topic/partition/offset, SHA-256 and byte count; no raw payload |

A Kafka transaction cannot make Redis failover loss impossible. Do not call this cross-system exactly-once. Redis backups, persistence, tested recovery, retention, and downstream event-ID deduplication are necessary. Any redis data corruption or infrastructure fault is not silently marked a poison record. Invalid direct Kafka records, ID conflicts and baseline quota excess receive sanitized DLQ records. Exceeding a cardinality quota rejects **new** identities; existing identity processing continues.

The current API producer waits for acknowledged sends and serializes sends per process. Detector batches improve throughput but remain sequential within the process. No load benchmark has established a messages/second rating. Scale API pods and detector/analyst groups according to tested broker partitions and lag.

## 5. Production architecture and deployment

Read **PRODUCTION.md** before applying anything. Production uses existing private Kafka and Redis services (not local Compose), TLS endpoint ingress, credentials from Secret references, two pods for API and each worker role, separate metrics port, resource requests/limits and disruption budgets. Kubernetes example assumes NGINX ingress and a monitoring namespace. It does not install these dependencies. Production configurations fail startup on unsafe credential or protocol choices.

## 6. Test and validation status

```bash
python -m venv .venv
# Activate .venv, then:
python -m pip install .
python -m unittest discover -s tests -v
# Running local Redis required:
RUN_REDIS_TESTS=1 python -m unittest discover -s tests -v
```

- **26 tests passed locally**, including detector, model schemas, analyst fallback, production config, auth scopes, Redis provenance helper, mocked Kafka transaction orchestration, and HTTP request limits.
- **2 Redis integration tests skipped** because Redis was unavailable.
- Python syntax, external dashboard JS syntax, YAML parsing and output archive integrity checked.
- Docker/Kafka/Redis packages unavailable in source-generation workspace. The CI workflow, live contract smoke tests, Kafka transactions, Kubernetes deployment and failover/load/security audits have **not** been executed here. CI contains the commands to run and gate actual deployment.

## 7. Files

```
stream_agent/      Runtime source, dashboard, monitoring, contract test
tests/             Unit tests and opt-in Redis integration
scripts/           Host HTTP smoke test and production topic provisioner
deploy/k8s/        Kubernetes production templates + egress policy example
deploy/            Prometheus alert examples
.github/workflows/ CI gates
compose.yaml       Local development stack
Dockerfile         Multi-stage non-root image
PRODUCTION.md      Deployment, security, migration and operational runbook
```
