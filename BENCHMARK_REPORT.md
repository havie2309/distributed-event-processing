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

Status: In progress

### Consumer Benchmark — Run 1

- Events processed: 200,000
- Consumer instances: 1
- Configured batch size: 100
- Elapsed time: 147.15 seconds
- Estimated throughput: 1,359.12 events/sec
- Final consumer lag: 0
- PostgreSQL final row count: 210,100
- Measurement method: Manual wall-clock timing

> **Note:** This is a preliminary local benchmark. The measured duration includes manual timing overhead.

Configurations:

- [x] 1 consumer, batch size 100
- [ ] 3 consumers, batch size 100
- [ ] 3 consumers, batch size 500

Metrics to collect:

- Consumer throughput (events/sec)
- Processing duration
- Consumer lag
- Batch processing p95 latency

## 5. Limitations

- Benchmarks were performed in a local development environment.
- API, Kafka producer, and Kafka consumer throughput are separate measurements.
- API results include ramp-up and ramp-down periods.
- Results should not be interpreted as production capacity.
