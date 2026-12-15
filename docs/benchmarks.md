# Measured local benchmark

Measured on 15 December 2026 (Asia/Kolkata). One full warm-up invocation was excluded, followed by three sequential measured invocations. All measurements below were actually obtained from the Compose stack; raw results are in `measurements/run-1.json` through `run-3.json`.

## Environment

- Apple M3 MacBook Pro, 8 CPU cores, 8 GB host RAM, macOS 26.5.2 / arm64.
- Docker Desktop server 28.2.2, Linux aarch64 VM, 8 CPUs exposed, 3.828 GiB VM memory. App, PostgreSQL, and receiver share the VM; no per-service CPU or memory limits. Other existing containers were present, so this was not an isolated lab host.
- Container runtime: Eclipse Temurin Java 21.0.13.1+2, Spring Boot 3.5.8, PostgreSQL 17.12, Python 3.12 image. Host tests ran on Java 21.0.9 / Maven 3.9.11.
- Default worker configuration: 8 slots/process, 1 active lease/customer, 20 ms polling, 2 s timeout, 10 s lease, 500 ms–60 s equal-jitter backoff, 8 attempts. Each customer configured for at most 100 dispatch reservations/s.

## Workload and definitions

Each invocation first submits 60 healthy events as a baseline, then submits 300 events across three new customers: 60 healthy, 120 returning HTTP 503, and 120 sleeping three seconds before HTTP 503. Admission uses eight concurrent Python client threads and round-robin tenant submission. Payloads contain a 256-character data string plus a sequence field. Five seconds after all mixed events are accepted, both unhealthy receivers are switched to healthy mode. The script waits for receiver effects and then verifies sender state has no pending, in-flight, or failed jobs for those customers.

Acceptance throughput is the number of successful API acceptances divided by the entire concurrent admission interval. These bursts last only 0.23–0.40 seconds in the mixed phase, so this is **not sustained throughput or a saturation/capacity measurement**. Baseline admission durations are even shorter. Latency is client POST start to first successful receiver effect, including API time and queueing; the Docker VM and host clocks share a local clock source. p95 uses nearest-rank. Recovery time starts immediately before issuing the recovery commands and ends when all effects are observed, with 100 ms polling resolution.

Duplicate attempts count receiver requests beyond the first per event, including ordinary failed retries. They are not duplicate business effects. The demo receiver suppresses repeated effects in memory; the separate lost-acknowledgement test verifies the retry/deduplication path. Production receivers need durable transactional deduplication.

## Results

| Run | Baseline accept/s | Mixed accept/s | Healthy p95 baseline (ms) | Healthy p95 mixed (ms) | Mixed/baseline | Recovery (s) | Mixed duplicate attempts |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | 526.9 | 752.2 | 1516.4 | 1580.4 | 1.042 | 4.461 | 192 |
| 2 | 847.3 | 1047.9 | 1430.9 | 1408.8 | 0.985 | 4.079 | 190 |
| 3 | 881.4 | 1287.0 | 1473.7 | 1590.0 | 1.079 | 4.505 | 180 |

All three runs delivered all 60 healthy events before recovery, all 300 mixed events eventually completed, signature failures were zero, and each event produced exactly one demo business effect. Healthy customers had zero duplicate attempts. Failing-customer retries accounted for 189, 187, and 177 duplicate attempts; slow-customer retries accounted for three per run. Mixed failing-customer p95 was 8.14–8.57 seconds; slow-customer p95 was 8.87–9.26 seconds, including the deliberate outage.

The healthy p95 ratio ranged from 0.985 to 1.079. This supports isolation for the tested three-customer workload only. Different arrival profiles between phases, JIT warm-up, retained database history, random jitter, and shared-host activity affect the comparison. Three small runs do not establish statistical confidence, a production SLO, maximum tenant count, or regional-network performance. The 100/s rate setting is an upper bound, not a delivery throughput promise: one outstanding request and 20 ms scheduling naturally constrain a single customer further.

## Reproduce

```sh
docker compose up -d --build
# Wait until /actuator/health reports UP.
python3 demo/benchmark.py --output work/warmup.json
for run in 1 2 3; do
  python3 demo/benchmark.py --output "work/run-$run.json"
done
```

For larger experiments, use `--healthy` and `--backlog`; increase the script deadline or retry budget if the intended workload requires it. Keep the workload, settings, host resources, and raw JSON alongside every claim. Image tags are version families rather than immutable digests, so future runs can use newer patch releases; record actual runtime versions.

## Correctness validation

`mvn verify`: **16 tests, zero failures/errors/skips**, against real PostgreSQL Testcontainers. Coverage includes atomic rollback, racing idempotent requests, concurrent worker claims, rate reservation, fairness, slow HTTP timeout, lease recovery/fencing, ambiguous final attempts, exhaustion/replay, rotation, signed HTTP payloads, redirects, backlog rejection, API auth/validation, and a lost acknowledgement with receiver deduplication. The Dockerfile built successfully and the full Compose stack passed the benchmark. The included GitHub Actions workflow has not yet run on GitHub.
