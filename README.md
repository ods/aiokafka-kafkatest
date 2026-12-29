# aiokafka integration testing

The goal is to integrate the complete Apache Kafka system test suite (`apache/kafka/tests`) with aiokafka, using Kafka's own scenarios and assertions as independent evidence of client correctness against real brokers.

## Project roadmap

See [PLAN.md](PLAN.md) for milestones, the version matrix and acceptance criteria. [EVALUATION.md](EVALUATION.md) records the original assessment of aiokafka's coverage gaps and production failure scenarios.

## Proof of concept

The first milestone passed all four cases on the MacBook M1. See [VALIDATION.md](VALIDATION.md) for the recorded evidence and resource measurements.

The first milestone targets Kafka's pluggable consumer interface and two upstream tests with the classic group protocol. It runs Java clients as a reference and substitutes aiokafka for the consumer in a separate run. All scenarios use real Kafka brokers and separate client processes.

### Run locally

Requirements are Docker (running with access to the daemon), Git and Python 3.11 or newer. No host Java or Ducktape installation is needed. The runner downloads the pinned Kafka test suite if necessary and builds a Linux worker image from the released Kafka distribution and an exported revision of your aiokafka source checkout.

```bash
python3 run_poc.py \
  --aiokafka-source ../aiokafka \
  --aiokafka-ref b307235066732c28d3a0a09e4c710837575832fc
```

By default this runs both cases sequentially, each first with Java and then with aiokafka. Docker builds and the downloaded suite are cached. Choose `--test smoke` for the fast lifecycle check, `--test group` for group consumption, or `--client java` / `--client aiokafka` for a single client configuration. `--timeout` sets the per-case test deadline in seconds (default 600).

The first combination uses Kafka 4.1.1 and Ducktape 0.12.0. Select `--suite-dir` and `--suite-ref` to use another clean Apache Kafka checkout/revision, `--broker-image` to select the released broker binaries, and `--aiokafka-ref` to select a client commit or tag. The default Kafka broker image is pinned by digest. Other combinations require compatible upstream test dependencies, broker binaries and client capabilities; mixed-version clusters are planned for later milestones.

### Results

Each invocation creates a distinct `results/<run-id>/` directory containing:

- `inputs.json` with the selected revisions, broker image, worker image ID and Docker VM configuration.
- `build.log` with the image build output.
- Per-case original Ducktape reports (including JUnit XML), test and Kafka logs, console output, independent aiokafka event logs and sampled Docker resource usage.
- `summary.json` with the outcome, upstream report status, adapter participation and peak sampled container memory for each case.

A case passes only after the selected upstream assertions succeed. aiokafka cases additionally require real startup/shutdown events from every expected client and, for the group case, observed consumption and successful commits. A failed or inconclusive case makes the command exit nonzero. The original reports and event logs remain available for diagnosis.

The runner creates uniquely named disposable workers and a private bridge network per case and removes them after execution. It retains the cached image and results for subsequent runs. Test source is mounted read-only and the selected local aiokafka revision is packaged using `git archive`.

The minimal adapter supports classic range assignment, plaintext connections, and explicit synchronous commits. Additional verifiable-client options and producer integration are future milestones.
