# Proof of concept validation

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

## Milestone boundary

The proof of concept establishes independent real-broker validation for one historical Kafka suite/broker combination and one aiokafka revision. The next milestone is a VerifiableProducer adapter and the four producer/consumer combinations, followed by full-suite applicability inventory and expansion.
