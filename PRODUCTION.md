# Production deployment and operations runbook

## 0. Ownership and assumptions

A production service is an operated system, not only packaged source code. This release assumes a Kubernetes cluster, a private managed/operated Kafka cluster with at least three brokers, and an authenticated TLS-enabled Redis primary/replica service with persistent storage and tested failover. Redis Cluster sharding is **not supported** (multi-key optimistic transactions need a single primary). The Redis endpoint must route writes to the current primary and validate TLS with its DNS name. Configure DNS, secrets, firewall, monitoring, backups, and incident response separately.

Select region, availability zones, data classification, retention, SLOs, and capacity targets before deploying. Defaults are placeholders, not capacity sizing. Do not expose Kafka, Redis or port 9100 to the public internet.

## 1. Prerequisites and build verification

1. Run the local Docker smoke tests in README, including the Kafka contract.
2. Run unit/integration checks, dependency audit and image vulnerability scan using your approved scanner. CI includes dependency audit and integration; image scanning/signing, SBOM and immutable dependency locking are release gates for your registry pipeline.
3. Generate an approved, hash-locked dependency set from pyproject.toml in your target platform build pipeline; use it to constrain installation. Existing dependency ranges are compatibility constraints, **not** a reproducible lockfile. Pin both base images and release image digests before promotion.
4. Build and publish to your registry:
   ```bash
   docker build -t REGISTRY/stream-agent:1.0.0 .
   docker push REGISTRY/stream-agent:1.0.0
   ```
   Verify the digest, scan it, and update the Kustomize image reference to the approved digest. Private registries require an image-pull secret configured on the Pod or service account.

## 2. Kafka

Provision the five topics before deployment. `scripts/create_topics.sh` runs the Kafka CLI with operator authentication and defaults to 12 partitions, replication factor 3, min.insync.replicas 2, and seven-day retention. Existing topics must be described and changed deliberately; --if-not-exists only creates missing topics.

Use Kafka cluster authorization and separate API/detector/analyst principals. Minimum logical privileges (adapt to broker authorization implementation):

| Role | Access |
|---|---|
| API | Write stream.events; describe required topic metadata; idempotent producer permission if required |
| Detector | Read stream.events and detector group; write stream.decisions, stream.alerts, stream.dlq; transaction IDs with detector prefix |
| Analyst | Read stream.alerts and analyst group; write stream.insights, stream.dlq; transaction IDs with analyst prefix |
| Direct producer | Write stream.events only; enforce message/key schema, size, and quota |
| Monitoring | Read metrics/describe groups without reading payloads |
| Operator | Topic, ACL and group management separately |

Use SASL_SSL by default (SCRAM credentials in templates); for mTLS set KAFKA_SECURITY_PROTOCOL=SSL and supply mounted client certificate/key. Kafka and Redis client certificate verification is enforced. Supply private CA paths via KAFKA_SSL_CA_LOCATION and REDIS_SSL_CA_CERTS if publicly trusted CA roots are insufficient. Mount the actual CA/cert secrets read-only; do not disable verification.

Configure Kafka transaction state and group offset topic replication for HA. Ensure every advertised listener is reachable from the worker pods, transactions enabled, broker transaction max timeout supports KAFKA_TRANSACTION_TIMEOUT_MS (default 60s), topic retention exceeds consumer outage objective, broker maximum record sizes permit outputs, consumers use read_committed. Keep source partition count steady: increasing partitions changes key-to-partition mapping and can disrupt per-key ordering. Scale using existing partitions.

## 3. Redis sizing, ACLs, backup, recovery

Use TLS, credential rotation, private routing, AOF/persistence or managed equivalent, replica failover, backups and noeviction policy. Ensure memory headroom; seven-day dedup at large ingress rates may require substantial memory. Estimate cardinality and event rate * dedup duration * measured Redis bytes per record plus baseline, insight, activity, overhead and backup/replication headroom. Measure on representative records.

Scope role Redis ACLs to the configured prefix. All need PING; API needs GET/HGETALL/XREVRANGE/XREAD, INCR/EXPIRE/TTL via EVAL for the limiter; detector needs GET/SET/WATCH/MULTI/EXEC/UNWATCH, SISMEMBER/SCARD/SADD/HINCRBY/XADD; analyst needs GET/SET/WATCH/MULTI/EXEC/UNWATCH/HINCRBY/XADD. Client handshake may also need AUTH/HELLO/CLIENT commands and selected database as supported. Test ACLs in staging. Do not allow FLUSHALL, CONFIG, KEYS or administrative operations to runtime users. Rate limiter uses Lua only for its fixed script.

Default production dedup retention in ConfigMap is 14 days. It must exceed the maximum replay horizon (topic retention plus restore/recovery policy). It cannot cover indefinite manual replay. Baseline registry has a hard count cap and does not automatically expire; operators must manage retirement safely offline while all workers are stopped. Track memory, evictions, replication lag, persistence errors, key counts and backup age. Test restore before launch. A restored Redis snapshot may be behind committed Kafka offsets. Coordinate restore and controlled replay from a recorded recovery point, and deduplicate output event IDs downstream.

## 4. Kubernetes deployment

Templates use a dedicated namespace, non-root numeric UID, read-only root filesystem, dropped Linux capabilities, Seccomp RuntimeDefault, no automatic service account token, resource requests/limits, startup/liveness/readiness probes, two replicas per role, API HPA, PDB and separate metrics port. StatefulSets give detector and analyst stable Pod names for transactional IDs and fencing on restart. Each consumer group scales independently; extra consumers beyond partition count are idle.

1. Edit `deploy/k8s/config.yaml` with private broker endpoints, a unique Redis prefix, verified retention/quota and thresholds.
2. Edit the image in `deploy/k8s/kustomization.yaml` to the approved registry digest (replace newTag with digest as appropriate).
3. Create namespace, credentials, and TLS cert. Use your external secret manager or Kubernetes Secret workflow **outside Git**. Required Secret names and keys:

   - stream-api-credentials: REDIS_URL, KAFKA_SASL_USERNAME, KAFKA_SASL_PASSWORD, STREAM_INGEST_KEY, STREAM_READ_KEY
   - stream-detector-credentials: REDIS_URL, KAFKA_SASL_USERNAME, KAFKA_SASL_PASSWORD
   - stream-analyst-credentials: REDIS_URL, KAFKA_SASL_USERNAME, KAFKA_SASL_PASSWORD; optional AI_BASE_URL, AI_MODEL, AI_API_KEY
   - stream-agent-tls: valid tls.crt and tls.key for chosen domain.

   Generate distinct high-entropy secrets (e.g. use a password manager or `openssl rand -hex 32`). Each Redis URL uses `rediss://username:password@private-host:6380/0`; percent-encode credentials. Keep TLS verification and separate credentials per role. If using credentials via files instead, variables support VAR_FILE and reject ambiguous simultaneous env/file values. Production requires correct APP_ROLE; worker roles do not receive HTTP secrets.

4. Edit ingress host, TLS secret, class, namespace selectors and resource requests to fit your cluster. NGINX annotations assume the community ingress-nginx controller. Configure appropriate ingress-level connection, request rate, body-size and read-timeout protection, TLS policy and WAF/load balancer controls. The application enforces per-scope global Redis quotas after successful API-key authentication, not per-user or DDoS protection.
5. Edit the egress policy **example** to allow the actual Kafka broker, Redis failover, DNS and optional trusted model destinations; apply separately after verifying. Do not apply documentation IP ranges. Default resources deny other inbound traffic; they do not enforce egress isolation until this environment-specific policy is installed. Use a CNI that enforces NetworkPolicy. Restrict the ingress controller and monitoring namespaces to trusted workloads.
6. Preview before rollout:
   ```bash
   kubectl apply -f deploy/k8s/namespace.yaml
   # provision required Secrets and TLS certificate through approved workflow
   kubectl kustomize deploy/k8s
   kubectl apply -k deploy/k8s --dry-run=server
   kubectl apply -k deploy/k8s
   kubectl -n stream-agent rollout status deployment/stream-api
   kubectl -n stream-agent rollout status statefulset/stream-detector
   kubectl -n stream-agent rollout status statefulset/stream-analyst
   ```
7. Execute smoke test against staging/production test data with scoped keys. Use a separate approved synthetic metric identity and remove it only using the controlled data-retirement runbook. The included scripts accept separate read and ingest keys; prefer secret injection via secure tooling rather than shell history for real credentials.

## 5. Operational monitoring

Internal port 9100 on every Pod:
- /metrics: Prometheus text counters, batch/HTTP duration sum/count, readiness and progress age
- /livez: checks progress heartbeat; a wedged worker is restarted
- /readyz: assignment/progress for workers, broker/Redis dependency check for API

Configure pod discovery and network policy for Prometheus; pod annotations alone do not configure every Prometheus distribution. Set scrape job stream-agent or adjust rule selectors in `deploy/prometheus-alerts.yaml`. Deploy and validate alert routing; rules are examples. The runtime does not expose Kafka lag by itself; use your Kafka exporter for consumer lag, under-replicated partitions, transaction errors, and broker saturation; Redis exporter for memory, evictions, replication/persistence. Avoid labeling metrics with event/source IDs. Track latency by batch and HTTP receipt (not end-to-end model latency); instrument event-arrival-to-insight timing in the target observability platform.

Alert on sustained lag vs retention, worker restart rate, Redis state risk, rate-limiter outage, sudden DLQ increases, low throughput and high resource usage. Establish on-call ownership and runbook.

DLQ contains only pointers and a content hash, never raw payload. Investigate promptly before source topic retention expires. After correcting the record, republish with a new event ID if payload changes; identical payload replay with original ID is deduplicated within retention. Do not replay expired offsets automatically.

## 6. Release gates (must complete; not claimed as verified)

| Gate | Acceptance requirement |
|---|---|
| End-to-end | HTTP smoke + read_committed Kafka contract pass against representative cluster |
| Process crash | Kill detector after Redis commit before Kafka transaction, restart; same original offset produces one committed decision, baseline counted once |
| Analyst crash | Kill after persisted insight before Kafka commit, verify re-emission and no duplicate insight state |
| Rebalance | Scale workers while producing records; verify offsets and transaction isolation, per-key ordering and duplicate behavior |
| Kafka failover | Stop one broker, observe ISR behavior, recover; no silent acknowledged loss within intended replication guarantees |
| Redis failover | Exercise managed failover and backup restore; quantify any recent state loss and validate coordinated recovery |
| Load | Target event rate and payload mix + peak burst + SSE clients; measure p95/p99 latency, lag, CPU/memory and LLM budget before sizing |
| Security | TLS verification, invalid credentials, auth scopes, throttles, malformed and oversized payloads, ingress/network policies, dependency/image scan, secret handling |
| Disaster recovery | Document recovery point/time objectives, rehearse backup restoration, reconcile Kafka offsets with Redis state |
| Operational | Alert routing validated, dashboards and on-call response tested, rollback and migration rehearsed |

No numeric SLA or throughput claim is made without benchmark data. Kafka transaction guarantee covers Kafka outputs and offsets, not the Redis system as a whole. In-flight Redis state can be visible ahead of Kafka commits and may be lost during an abrupt state failover. Do not use the dashboard feed as compliance evidence or an exactly-once action trigger.

## 7. v0.1 migration and rollback

v1 uses a new Redis key namespace and serialized provenance envelopes incompatible with v0.1. No automatic migration is included. Back up old Redis and record Kafka consumer group offsets. Stop all v0.1 producers/workers or pause ingress; drain backlog and confirm prior outputs. Bring up v1 with unique Redis prefix, preserve the existing detector/analyst group IDs and offsets if you intentionally want to continue only new events, and allow warmup to rebuild baselines. Do not run v0.1 and v1 against the same topics and consumer groups concurrently. For a historical rebuild, use separate topics/groups/prefix in staging and downstream dedup. Changing group IDs to new values with earliest reset can reprocess historical data.

Rollback requires stopping v1, recording offsets and deciding if old state can safely resume at the newer offsets. Restoring old keys alone does not reconstruct events already scored by v1. Use a controlled replay on isolated topics or accept documented warmup/reset; avoid blindly rolling back cross-system state. Keep image releases, backups and incident records per your retention policy.
