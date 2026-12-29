# aiokafka integration testing

The goal is to integrate the complete Apache Kafka system test suite (`apache/kafka/tests`) with aiokafka, using Kafka's own scenarios and assertions as independent evidence of client correctness against real brokers.

## Project roadmap

See [PLAN.md](PLAN.md) for milestones, the version matrix and acceptance criteria. [EVALUATION.md](EVALUATION.md) records the original assessment of aiokafka's coverage gaps and production failure scenarios.

## Implemented system tests

The first milestone passed all four cases on the MacBook M1. See [VALIDATION.md](VALIDATION.md) for the recorded evidence and resource measurements.

The first milestone targets Kafka's pluggable consumer interface and two upstream tests with the classic group protocol. It runs Java clients as a reference and substitutes aiokafka for the consumer in a separate run. All scenarios use real Kafka brokers and separate client processes.

The producer milestone adds `ReplicationTest.test_replication_with_broker_failure` using the upstream isolated KRaft, plaintext, idempotent producer and clean leader shutdown scenario. The original test checks delivery of every acknowledged record and the absence of duplicates after the failure. All four producer and consumer combinations passed on the MacBook M1.

### Run locally

Requirements are Docker (running with access to the daemon), Git and Python 3.11 or newer. No host Java or Ducktape installation is needed. The runner downloads the pinned Kafka test suite if necessary and builds a Linux worker image from the released Kafka distribution and an exported revision of your aiokafka source checkout.

```bash
python3 run_poc.py \
  --aiokafka-source ../aiokafka \
  --aiokafka-ref b307235066732c28d3a0a09e4c710837575832fc
```

By default this runs the smoke and group cases with Java and aiokafka consumers, then the replication case with all four client combinations. Docker builds and the downloaded suite are cached. Choose `--test smoke`, `--test group`, or `--test replication` to run a single scenario. `--timeout` sets the per-case test deadline in seconds (default 600).

Run only the replication matrix:

```bash
python3 run_poc.py --aiokafka-source ../aiokafka \
  --test replication --producer both --consumer both
```

| Producer | Consumer | Evidence |
| --- | --- | --- |
| Java | Java | Reference baseline |
| Java | aiokafka | Independent consumer validation |
| aiokafka | Java | Independent producer validation |
| aiokafka | aiokafka | End-to-end interoperability |

Select `java`, `aiokafka` or `both` independently for `--producer` and `--consumer`. The original `--client` flag is an alias for `--consumer`. Group consumption defaults to the Java producer and accepts the full matrix explicitly. The smoke scenario uses only a consumer.

The first combination uses Kafka 4.1.1 and Ducktape 0.12.0. Select `--suite-dir` and `--suite-ref` to use another clean Apache Kafka checkout/revision, `--broker-image` to select the released broker binaries, and `--aiokafka-ref` to select a client commit or tag. The default Kafka broker image is pinned by digest. Other combinations require compatible upstream test dependencies, broker binaries and client capabilities; mixed-version clusters are planned for later milestones.

### Results

Each invocation creates a distinct `results/<run-id>/` directory containing:

- `inputs.json` with the selected revisions, broker image, worker image ID and Docker VM configuration.
- `build.log` with the image build output.
- Per-case original Ducktape reports (including JUnit XML), test and Kafka logs, console output, independent aiokafka event logs and sampled Docker resource usage.
- `summary.json` with the outcome, upstream report status, adapter participation and peak sampled container memory for each case.

A case passes only after the selected upstream assertions succeed. aiokafka cases additionally require role-specific startup and shutdown events from every expected client. Producer participation requires actual acknowledged records, while group and replication consumer participation requires actual records and successful commits. The replication test receives individual record events for its own delivery validation. A failed or inconclusive case makes the command exit nonzero. The original reports and event logs remain available for diagnosis.

The runner creates uniquely named disposable workers and a private bridge network per case and removes them after execution. It retains the cached image and results for subsequent runs. Test source is mounted read-only and the selected local aiokafka revision is packaged using `git archive`.

The consumer adapter supports classic range assignment, plaintext connections, explicit synchronous commits and verbose record events. The producer adapter supports plaintext, acknowledged sends, idempotence, throughput and record limits, and the upstream numeric value and repeating-key format. The upstream idempotent producer profile requests a million retries and up to five in-flight requests. aiokafka uses its native idempotent retry and request ordering behavior. Other Java-specific retry counts and unsupported producer options fail explicitly. Additional client capabilities are future milestones.
