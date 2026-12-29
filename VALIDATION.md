# Milestone validation

## Milestone 1 – consumer proof of concept

The first milestone was completed on 2026-12-29. The documented single command executed all four cases and exited successfully. Ducktape ran the original Kafka scenarios from the read-only, clean upstream checkout. Both source repositories remained clean.

## Inputs

- Kafka suite and broker release 4.1.1 at `be816b82d25370ceac697ccf7c88cea873e9b4e3`.
- Kafka broker image `apache/kafka:4.1.1@sha256:0bc1bb2478f45b6cea78864df86acdc11e8df2c5172477819a4d12942cbe5d40`.
- aiokafka 0.15.0 at `b307235066732c28d3a0a09e4c710837575832fc`, built from the selected local checkout, with native extensions.
- Ducktape 0.12.0, Python 3.11, OpenJDK 17, native Linux ARM64 containers, isolated KRaft and the classic consumer group protocol.
- Apple M1 Mac with 16 GB physical memory. Docker VM reported 7.75 GiB of RAM and 8 virtual CPUs. Kafka JVM heap settings were 256–512 MiB.

## Results

| Upstream test | Consumer | Ducktape status | Case duration (s) | Peak sampled container memory (MiB) |
| --- | --- | --- | ---: | ---: |
| `PluggableConsumerTest.test_start_stop` | Java | PASS | 22.82 | 688.7 |
| `PluggableConsumerTest.test_start_stop` | aiokafka | PASS | 22.90 | 586.8 |
| `OffsetValidationTest.test_group_consumption` | Java | PASS | 44.91 | 1433.9 |
| `OffsetValidationTest.test_group_consumption` | aiokafka | PASS | 41.09 | 1315.2 |

The group test used a real Java producer, two brokers, one controller and three consumer processes. In its aiokafka run, the adapter independently recorded three startups, three shutdowns, 4,823 delivered records and 788 successful explicit commits. The unchanged upstream test asserted that total records consumed matched the consumed position and that the last committed offset matched that position. All four cases reported zero cleanup errors.

The durations include case setup, execution and cleanup. The memory figures are the largest sampled sums of Docker-reported container usage (including the driver) during each case. They are snapshots, and do not measure total VM usage, build-time peaks or host memory pressure. The tested seven-worker topology fit comfortably within the allocated VM resources. Larger tests, other Kafka versions and performance comparisons require separate measurement.

## Reproduction and evidence

```bash
python3 run_poc.py \
  --aiokafka-source ../aiokafka \
  --aiokafka-ref b307235066732c28d3a0a09e4c710837575832fc
```

The local raw results are under `results/20261229T132544Z-03dfc6/` (ignored by Git). The `summary.json` records all four cases, and each case has an original Ducktape `report.json`, JUnit XML, logs and resource samples. The aiokafka cases also include the adapter's JSON event stream. The inputs and worker image ID are recorded in `inputs.json`.

Earlier runs of the two cases also passed after correcting an infrastructure issue. The JVM's `JAVA_TOOL_OPTIONS` banner on stderr interfered with Ducktape's numeric process-ID parsing, causing both Java and aiokafka smoke setups to fail. Applying the CPU option in `KAFKA_HEAP_OPTS` fixed the environment without modifying Kafka's system tests. The initial failed results are retained in `results/20261229T132022Z-dfc719/`.

## Milestone 1 boundary

The proof of concept establishes independent real-broker validation for one historical Kafka suite/broker combination and one aiokafka revision. Milestone 2 extends this foundation to independent producer validation.

## Milestone 2 – producer and consumer matrix

On 2026-12-29, all four client configurations passed the unchanged Kafka `ReplicationTest.test_replication_with_broker_failure` scenario. The Kafka and aiokafka revisions, broker image, Docker VM and upstream Ducktape version were the same as milestone 1.

The selected upstream parameters were isolated KRaft, `clean_shutdown`, partition leader, plaintext and `enable_idempotence=True`. Each run used three brokers, one controller, one producer and one consumer. The topic had three partitions with replication factor three and minimum ISR two. The producer's acknowledgements and the consumer's individual record events were checked by Kafka's original `validate_delivery` function, which requires all acknowledged values to have been consumed and rejects duplicates with idempotence enabled.

| Producer | Consumer | Ducktape status | Acked records | Consumed records | Case duration (s) | Peak sampled container memory (MiB) |
| --- | --- | --- | ---: | ---: | ---: | ---: |
| Java | Java | PASS | 5,223 | 5,223 | 40.74 | 1,826.5 |
| Java | aiokafka | PASS | 5,240 | 5,240 | 40.61 | 1,742.9 |
| aiokafka | Java | PASS | 5,180 | 5,180 | 40.64 | 1,888.6 |
| aiokafka | aiokafka | PASS | 5,148 | 5,148 | 36.54 | 1,701.6 |

The upstream debug logs identify the leader of partition zero as broker 1 and show a SIGTERM to that broker in each run, before the producer was stopped. The targeted broker's server logs confirm that its shutdown completed. The two aiokafka producer runs recorded every reported acknowledgement and zero send errors. The aiokafka consumers emitted one record event per delivered record and reported successful explicit commits. All cases recorded zero cleanup errors.

The largest sampled aggregate container memory was about 1.84 GiB. See the limitations of these resource measurements under milestone 1. Record counts and case durations reflect the individual workload runs and are not a throughput comparison.

### Reproduction

```bash
python3 run_poc.py \
  --aiokafka-source ../aiokafka \
  --aiokafka-ref b307235066732c28d3a0a09e4c710837575832fc \
  --test replication --producer both --consumer both
```

The local raw results are under `results/20261229T140231Z-57df4e/` (ignored by Git). The combined `summary.json`, original Ducktape reports and role-specific aiokafka event streams record the validation evidence.

The tested producer profile requests idempotence, all acknowledgements and an effectively unbounded Java retry count. aiokafka uses its native idempotent retry behavior and request ordering. This run validates delivery across a real graceful partition-leader shutdown for the selected versions. Further fault modes, versions, security settings and unsupported Java-specific producer properties remain future coverage.

### Regression checks

- The original consumer smoke test passed using `--test smoke --client aiokafka`, confirming the existing command and lifecycle behavior. Local results: `results/20261229T140536Z-37b9f2/`.
- The original group consumption test passed with `--test group --producer aiokafka --consumer aiokafka`. The producer acknowledged 5,097 records with zero send errors, and three consumers delivered 5,068 records and reported 829 successful explicit commits. The producer remains active through consumer shutdown and stops during teardown, so this scenario checks consumed count, position and committed offset consistency. It also exercises the native non-idempotent producer profile. Local results: `results/20261229T140558Z-4acc21/`.
