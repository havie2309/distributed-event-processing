# FinBud Benchmark Report

## 1. API Load Testing (k6)

Test environment: Local development machine<br>
Test duration: ~3 minutes per run<br>
Think time: 0.1 seconds<br>
Workload: Random profile updates across 100 users<br>
Load pattern: Ramp-up, steady, ramp-down

| VUs | Requests/sec | Updates | Error Rate | p50 | p95 | p99 |
| ---: | -----------: | ------: | ---------: | --: | --: | --: |
| 10 | 57.26 | 10,233 | 0% | 4.29ms | 7.65ms | 18.21ms |
| 30 | 132.21 | 23,753 | 0% | 5.10ms | 19.48ms | 57.81ms |
| 60 | 251.42 | 45,305 | 0% | 4.71ms | 11.03ms | 35.95ms |

### Findings

- Highest measured API throughput: 251.42 requests/sec at 60 VUs.
- All three tests completed with 0% HTTP errors.
- p95 HTTP latency remained below 20ms across the tested configurations.
- Throughput increased as the number of virtual users increased.
- Results represent average throughput over the full ramping test, not maximum sustainable throughput.

## 2. Kafka Producer Benchmark

| Metric | 10,000 Events | 200,000 Events |
| ------ | ------------: | -------------: |
| Events published | 10,000 | 200,000 |
| Workers | 8 | 8 |
| Batch size | 500 | 1,000 |
| Publish duration | 0.502s | 2.058s |
| Throughput | 19,901.97 events/s | 97,194.48 events/s |

### Findings

- Published 200,000 events to Kafka in approximately 2.06 seconds.
- Topic: `EVENT_PROFILE_UPDATED`
- Partitions: 3
- Replication factor: 1
- Producer throughput measures Kafka publishing speed, not consumer ingestion speed.

## 3. Consumer Smoke Test

- Successfully processed a test batch of 10,000 events.
- PostgreSQL contained 10,100 ingested records after the test, including 100 earlier smoke-test records.
- Consumer throughput has not yet been measured.

## 4. Consumer Performance Benchmark

Environment: Local development machine<br>
Kafka partitions: 3<br>
Workload: 200,000 new events per run

| Consumers | Batch Size | Events | Duration | Throughput | Final Lag |
| --------: | ---------: | -----: | -------: | ---------: | --------: |
| 1 | 100 | 200,000 | 147.15s | 1,359.12 events/s | 0 |
| 3 | 100 | 200,000 | 66.30s | 3,016.64 events/s | 0 |
| 3 | 500 | 200,000 | 45.98s | 4,349.41 events/s | 0 |

### Key Findings

- Parallel consumer scaling improved throughput by 122% when increasing from 1 to 3 consumers at batch size 100.
- Increasing batch size from 100 to 500 with 3 consumers improved throughput by an additional 44%.
- The best configuration achieved approximately 4,349 events/sec, a 3.2x improvement over the baseline.
- Kafka consumer lag reached zero across all 3 partitions.

### Limitations

- All benchmarks were conducted on a single local machine.
- Each configuration was measured once.
- Processing duration was estimated using PowerShell wall-clock timing, including startup and polling overhead.
- Results do not establish production throughput.

### Data Correctness Verification

After three 200,000-event consumer benchmark runs:

| Check | Result |
| ----- | -----: |
| Total persisted records | 610,100 |
| Distinct event IDs | 610,100 |
| Duplicate persisted event IDs | 0 |
| DLQ end offset | 0 |
| Final consumer lag | 0 |

The final row count matches the expected 10,100 initial records plus 600,000 benchmark events.

These checks found no missing or duplicate records under the tested conditions, assuming no unrelated writes.

### Preliminary Bottleneck Analysis

The `ingested_events` table maintains six PostgreSQL indexes, including a unique index on `event_id`.

Index maintenance may contribute to write overhead during batch ingestion. Further profiling is required to determine whether PostgreSQL indexing, transaction commits, or consumer processing is the primary bottleneck.

## 5. Limitations

- Benchmarks were performed in a local development environment.
- API, Kafka producer, and Kafka consumer throughput are separate measurements.
- API results include ramp-up and ramp-down periods.
- Results should not be interpreted as production capacity.
