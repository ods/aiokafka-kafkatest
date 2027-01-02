# aiokafka integration testing

The goal is to integrate the complete Apache Kafka system test suite (`apache/kafka/tests`) with aiokafka, using Kafka's own scenarios and assertions as independent evidence of client correctness against real brokers.

## Project roadmap

See [PLAN.md](PLAN.md) for milestones, the version matrix and acceptance criteria. [EVALUATION.md](EVALUATION.md) records the original assessment of aiokafka's coverage gaps and production failure scenarios.

## Implemented system tests

The first milestone passed all four cases on the MacBook M1. See [VALIDATION.md](VALIDATION.md) for the recorded evidence and resource measurements.

The first milestone targets Kafka's pluggable consumer interface and two upstream tests with the classic group protocol. It runs Java clients as a reference and substitutes aiokafka for the consumer in a separate run. All scenarios use real Kafka brokers and separate client processes.

The producer milestone adds `ReplicationTest.test_replication_with_broker_failure` using the upstream isolated KRaft, plaintext, idempotent producer and clean leader shutdown scenario. The original test checks delivery of every acknowledged record and the absence of duplicates after the failure. All four producer and consumer combinations passed on the MacBook M1.

### Run locally

Requirements are Docker (running with access to the daemon), Git, Zstandard's `zstd` CLI and Python 3.11 or newer. No host Java or Ducktape installation is needed. The runner downloads the pinned Kafka test suite if necessary and builds a Linux worker image from the released Kafka distribution and an exported revision of your aiokafka source checkout.

```bash
python3 run_suite.py \
  --aiokafka-source ../aiokafka \
  --aiokafka-ref b307235066732c28d3a0a09e4c710837575832fc
```

By default this runs all configured profiles. Group scenarios run with a Java producer and both supported consumer implementations, and replication and partition reassignment scenarios run with all four client combinations. Transaction scenarios use both seed producers and supported verifying consumers, with the Java copier by default. Docker builds and the downloaded suite are cached. Repeat `--test` to select specific profiles. `--timeout` sets the per-case test deadline in seconds (default 600).

On macOS, prefix the runner command with `caffeinate -i` to prevent idle system sleep for the duration of a run. Host suspension can interrupt Docker workloads and distort recovery timing. Per-case results record the maximum interval between resource samples to help identify such interruptions.

After evidence collection, each case's Ducktape artifacts are compressed into `ducktape.tar.zst`. The runner verifies every archived file against its SHA-256 hash before removing the source copy. `ducktape.manifest.json` records the paths, sizes and hashes. The upstream report, case result, client event files and resource samples remain directly accessible. The evidence readers stream both archived and uncompressed Ducktape logs; other tools can restore an archive from its case directory with `zstd -dc ducktape.tar.zst | tar -xf -`. If compression or verification fails, the runner records the error and retains unverified source files.

Run only the replication matrix:

```bash
python3 run_suite.py --aiokafka-source ../aiokafka \
  --test replication --producer both --consumer both
```

| Producer | Consumer | Evidence |
| --- | --- | --- |
| Java | Java | Reference baseline |
| Java | aiokafka | Independent consumer validation |
| aiokafka | Java | Independent producer validation |
| aiokafka | aiokafka | End-to-end interoperability |

Select `java`, `aiokafka` or `both` independently for `--producer` and `--consumer`. The original `--client` flag is an alias for `--consumer`. Group consumption defaults to the Java producer and accepts the full matrix explicitly. The smoke scenario uses only a consumer.

The first combination uses Kafka 4.1.1 and Ducktape 0.12.0. Select `--suite-dir` and `--suite-ref` to use another clean Apache Kafka checkout/revision, `--broker-image` to select the released broker binaries, and `--aiokafka-ref` to select a client commit or tag. The default Kafka broker image is pinned by digest. Other combinations require compatible upstream test dependencies, broker binaries and client capabilities. The mixed-version profiles below are reviewed for the pinned Kafka 4.1.1 suite and broker image.

### Reliability scenarios

The classic group recovery profiles use explicit offset commits, and the plaintext replication profiles use idempotent producers. Each requests seven workers and runs the original upstream assertions.

| Profile | Fault or recovery scenario |
| --- | --- |
| `consumer-failure` | Gracefully stop the partition owner and verify delivery after reassignment |
| `consumer-bounce-all` | Stop and restart the entire group five times |
| `consumer-bounce-rolling` | Restart each group member in turn, for five rounds |
| `broker-failure-clean` | Graceful broker shutdown while the group is processing records |
| `broker-failure-hard` | Kill a broker while the group is processing records |
| `replication` | Graceful leader shutdown |
| `replication-hard-shutdown` | Kill the partition leader |
| `replication-clean-bounce` | Restart the current partition leader five times |
| `replication-hard-bounce` | Kill and restart the current partition leader five times |

For example, run a group recovery test with both consumer implementations and a hard leader shutdown with all four client combinations:

```bash
python3 run_suite.py --aiokafka-source ../aiokafka --test consumer-failure --test replication-hard-shutdown
```

The runner verifies expected consumer lifetimes on each worker, including all six lifetimes per member for the bounce scenarios. The result also retains upstream service starts and SSH signal commands, distinguishes teardown, and checks the expected fault and restart counts before marking the scenario passed. The underlying Ducktape logs provide their context. All 22 executions in the first reliability slice passed, including all four client combinations for each of the three new replication profiles. See [VALIDATION.md](VALIDATION.md) for the executed cases, fault evidence and resource measurements.

Additional classic-group recovery profiles:

| Profile | Scenario |
| --- | --- |
| `consumer-failure-auto-commit` | Stop the partition owner with native auto-commit enabled |
| `broker-failure-{clean,hard}-auto-commit` | Broker shutdown with native auto-commit enabled |
| `broker-rolling-bounce` | Restart both brokers five times, checking group stability |
| `{static,dynamic}-consumer-bounce-{all,rolling}` | Restart two of three members with eager assignment and compare revocations |
| `static-consumer-rejoin-{all,rolling}` | Restart static members, then both brokers to migrate the coordinator |
| `static-fencing-{1,2}-{stable,all}` | Introduce one or two consumers with conflicting static instance IDs |
| `reassign-{live,bounce}-{zero,retained}` | Reassign 20 partitions, optionally after seeding old data and while restarting brokers |

The automatic commit adapter records successful native client commit responses in its evidence file, preserving the upstream auto-commit event contract. Static membership uses the supplied `group.instance.id` and records actual fencing errors. The coordinator migration profiles also check native coordinator discoveries in retained logs. The reassignment profiles use the original ConsoleConsumer service; a driver-scoped bridge switches its CLI and process lookup to the aiokafka console adapter when requested, preserving the upstream record parser, lifecycle and test assertions. The producer adapter supports the original timestamped seeding workload. The classic protocol is the supported group protocol for these profiles.

For example, run the two static fencing cases with a stable existing group:

```bash
python3 run_suite.py --aiokafka-source ../aiokafka --test static-fencing-1-stable --test static-fencing-2-stable
```

The upstream validation failures discovered in milestone 4 are retained with their original failure summaries and logs. See [VALIDATION.md](VALIDATION.md) for the observed differences.

For a diagnostic comparison of rolling broker recovery with Java's 45-second default session timeout, run:

```bash
python3 run_suite.py --aiokafka-source ../aiokafka --test broker-rolling-bounce \
  --producer java --consumer aiokafka --aiokafka-session-timeout-ms 45000
```

The optional diagnostic setting is recorded in the run inputs and per-case results. It applies to aiokafka VerifiableConsumer profiles and preserves explicit session timeouts supplied by the upstream scenario. The regular profiles continue to use their existing defaults.

### Transaction scenarios

The `transactions-ordered-broker-bounce` profile uses the original `TransactionsTest.test_transactions` ordered, classic-group, transaction-v1 case. It checks both concurrent and subsequent `read_committed` consumption of a transactional copy of 33,333 seed messages while brokers restart. The seed producer, transactional copier and both verifying consumers can be selected independently. All eight combinations passed. See [VALIDATION.md](VALIDATION.md) for evidence and coverage limits.

Run the Java reference:

```bash
python3 run_suite.py --aiokafka-source ../aiokafka --test transactions-ordered-broker-bounce \
  --producer java --consumer java
```

Select `--consumer aiokafka` to use aiokafka for both read-committed verifying consumers and `--producer aiokafka` to substitute the seed producer. The copier defaults to Java. To isolate the aiokafka transactional copier between Java seed and verification clients, run:

```bash
python3 run_suite.py --aiokafka-source ../aiokafka --test transactions-ordered-broker-bounce \
  --producer java --consumer java --transactional-copier aiokafka
```

The aiokafka copier uses assigned-partition consumption, atomic offset commits through `send_offsets_to_transaction`, random transaction aborts and rewinding to the broker's committed position. The adapter handles the contiguous input seeded by this profile. Use `--producer both --consumer both --transactional-copier aiokafka` to select all four aiokafka-copier combinations, or `--transactional-copier both` to include the four Java-copier combinations as well.

The other ordered transaction profiles use the same upstream workload and client combinations:

| Profile | Fault |
| --- | --- |
| `transactions-ordered-copier-bounce` | Clean copier restarts (SIGTERM) |
| `transactions-ordered-copier-hard-bounce` | Copier crashes (SIGKILL) and restarts |
| `transactions-ordered-broker-hard-bounce` | Sequential hard kills and restarts of all three brokers |

For copier bounces the original test attempts three restarts, skipping those after copying has finished. The runner requires at least one actual restart, checks the signal and associates the restarted aiokafka process with its transactional ID and broker group offset. A hard kill can interrupt an offset commit or its event recording. The runner accepts a recovered position only at the last confirmed commit or the end of a staged batch whose commit was initiated, and still requires the original upstream equality, ordering and duplicate checks and final broker offset verification. Broker bounces require evidence that at least one actual broker shutdown occurred during copying.

All eight client combinations passed for each of the three profiles. See [VALIDATION.md](VALIDATION.md) for the results and fault timing.

The corresponding `transactions-multipartition-*` profiles set upstream `check_order=False`. They seed 100,000 records across two input partitions, use two independent assigned-partition copiers sharing a group ID with distinct transactional IDs, and create three output partitions. Each copier preserves its input partition when producing. The upstream assertions check record-set equality and absence of duplicates for both read-committed consumers. The runner verifies the two copier identities, tracks their restarts separately, and for aiokafka copiers reconciles each partition's committed offsets with their actual final positions. The partition totals must add up to 100,000. The original test may skip a copier restart if that copier has completed, so the runner requires at least one actual restart across the two copiers for client-bounce profiles. Broker-bounce profiles require an actual outage while at least one copier is active.

All eight client combinations passed for each multi-partition profile. Both copiers were active at the first broker shutdown and finished before the second. Each copier restarted two or three times in the copier-bounce profiles. See [VALIDATION.md](VALIDATION.md) for the results and timing limits.

Run the four Java reference combinations:

```bash
python3 run_suite.py --aiokafka-source ../aiokafka \
  --test transactions-multipartition-broker-bounce \
  --test transactions-multipartition-broker-hard-bounce \
  --test transactions-multipartition-copier-bounce \
  --test transactions-multipartition-copier-hard-bounce \
  --producer java --consumer java --transactional-copier java
```

The remaining 24 isolated-KRaft, classic-group parameterizations of `TransactionsTest.test_transactions` are also configured. Append one of the following suffixes to any of the eight ordered or multi-partition profile names:

| Suffix | Upstream parameters |
| --- | --- |
| `-group-metadata` | `use_group_metadata=True`, `use_transactions_v2=False` |
| `-v2` | `use_group_metadata=False`, `use_transactions_v2=True` |
| `-group-metadata-v2` | `use_group_metadata=True`, `use_transactions_v2=True` |

These profiles use the original Java transactional copier. The pinned aiokafka revision has group-ID-based transactional offset commits and legacy transaction requests. Each new profile supports four combinations of seed producer and verifying consumers. For example, run a Java reference for a v2 multi-partition hard broker bounce:

```bash
python3 run_suite.py --aiokafka-source ../aiokafka \
  --test transactions-multipartition-broker-hard-bounce-v2 \
  --producer java --consumer java --transactional-copier java
```

Use `--transactional-copier both` to include the aiokafka copier wherever its contract is supported. An explicit aiokafka copier selection for a group-metadata or v2 profile is rejected before setup. The runner verifies the actual group-metadata option at each copier start and the transaction protocol used to stage offsets from each Java copier's log, in addition to the existing delivery and fault checks. The group-metadata variants still use manual assignment. All 96 isolated-KRaft combinations for these 24 additional profiles passed against real brokers. See [VALIDATION.md](VALIDATION.md) for results and coverage limits.

For isolated KRaft, the driver bridge forwards the requested transaction version to the isolated controller before its storage is formatted. This corrects the upstream service setup for transaction-v2 scenarios. See [VALIDATION.md](VALIDATION.md) for the observed protocol evidence.

Append `-combined-kraft` to any of the 32 classic-group transaction profile names to select the corresponding upstream combined-KRaft case. These cases use three brokers, including one that also hosts the sole controller. The runner checks the actual `process.roles` setting at each Kafka start and confirms that every broker, including the combined controller, restarts in broker-bounce cases. Copier-bounce cases require an actual copier restart while the three Kafka processes remain running. For example:

```bash
python3 run_suite.py --aiokafka-source ../aiokafka \
  --test transactions-multipartition-broker-hard-bounce-v2-combined-kraft \
  --producer java --consumer java --transactional-copier java
```

The 32 combined-KRaft profiles support 160 configured combinations, including 32 Java references and 128 with aiokafka substitutions. The eight group-ID transaction-v1 cases support all eight client combinations each. The 24 group-metadata or v2 cases support four combinations each with the Java copier. All 160 combinations passed real-broker validation, including shutdown of the sole controller while copying was active and its subsequent restart in every broker-bounce case. Together with isolated KRaft, all 320 configured classic-group transaction combinations have passed. See [VALIDATION.md](VALIDATION.md) for the results and fault timing.

Append `-consumer-protocol` to any classic-group transaction profile (after `-combined-kraft` where applicable) to select the corresponding KIP-848 case. The upstream group protocol parameter applies to the two read-committed verifying consumers. They require Java because the pinned aiokafka client implements classic group membership. The seed producer and the group-ID transaction-v1 assigned-partition copier can still use aiokafka.

```bash
python3 run_suite.py --aiokafka-source ../aiokafka \
  --test transactions-multipartition-broker-hard-bounce-combined-kraft-consumer-protocol \
  --producer both --consumer java --transactional-copier both
```

With `--consumer both`, the runner includes the aiokafka verifying consumers in supported profiles and selects Java for the KIP-848 profiles. An explicit `--consumer aiokafka` selection covering any KIP-848 profile is rejected before setup. A passing KIP-848 result requires the effective Java consumer configuration and a stable positive-epoch membership transition for each actual verifying consumer. The existing upstream delivery assertions, copier checks and fault evidence still apply.

The 64 KIP-848 profiles have 160 supported combinations, including 64 Java references, 64 aiokafka seed-producer-only combinations, and 32 aiokafka transactional-copier combinations. All 160 passed against real brokers. The latter exercise transactional copying observed by consumers using the newer protocol. See [VALIDATION.md](VALIDATION.md) for results and fault timing.

#### Group-mode copying

The four `group-mode-transactions-*` profiles select Kafka's `GroupModeTransactionsTest.test_transactions` with isolated KRaft. Three Java copiers subscribe to nine input partitions in the same classic consumer group, copy 100,000 seeded records to nine output partitions and commit group offsets transactionally. Both verifying consumers read the output with `read_committed` and print the actual record partition. The original assertions check equality, order and absence of duplicates within each partition.

| Profile | Fault |
| --- | --- |
| `group-mode-transactions-broker-bounce` | Clean broker restart |
| `group-mode-transactions-broker-hard-bounce` | Hard broker restart |
| `group-mode-transactions-copier-bounce` | Clean group member restart |
| `group-mode-transactions-copier-hard-bounce` | Hard group member restart |

Each profile supports the four seed-producer and verifying-consumer combinations with Java copiers. The aiokafka copier is unsupported because this scenario requires member and generation metadata when committing offsets in a transaction. The runner checks actual classic-group synchronization and transactional offset staging with positive generations and member IDs, along with copier progress, faults, successful commits and aborts and per-partition delivery.

Kafka 4.1.1's group-mode test has two defects in the inputs to its final assertions. The runner uses a hash-checked copy of that test with those inputs corrected, retaining the original assertions and the unmodified upstream checkout. Each case saves the corrected source and its patch and hashes for review. Java references use the same correction. See [VALIDATION.md](VALIDATION.md) for the exact changes.

For example, select the Java reference for a hard copier bounce:

```bash
python3 run_suite.py --aiokafka-source ../aiokafka \
  --test group-mode-transactions-copier-hard-bounce \
  --producer java --consumer java --transactional-copier java
```

All 16 combinations passed against real brokers. One initial attempt was inconclusive because the copier completion and restart events overlapped; the retry passed. The nine input partitions received seeded records on seven partitions because of the upstream repeating-key partition mapping.

#### Mixed broker versions

The eight `mixed-version-transactions-<version>` profiles select `TransactionsMixedVersionsTest.test_transactions_mixed_versions` for Kafka 4.0.0, 3.9.1, 3.8.1, 3.7.2, 3.6.2, 3.5.2, 3.4.1 and 3.3.2. The cluster has one Kafka 4.1.1 broker, two brokers and one isolated controller at the older version. The current broker leads the input and output topics, and an older broker leads all 50 transaction-state partitions. The upstream workload seeds 1,000 records and copies them in transactions of five records with random aborts. The two read-committed verifying consumers check equality and absence of duplicates.

The runner downloads the selected historical release and its published SHA-512 checksum from Apache's archive using `curl`. Verified archives are cached in `.work/historical-kafka/`. A derived worker image installs the release at the upstream path, `/opt/kafka-<version>`, alongside the existing current Kafka installation. Each run records the archive digest, download URL and derived image ID. Existing per-worker memory limits and serial execution apply.

Each profile supports the four producer and verifying-consumer combinations with a Java transactional copier. The runner checks actual broker versions, replica placement, leader and coordinator placement, successful transaction commits and aborts, and delivery to both consumers. The scenario starts a static mixed-version cluster, with no scheduled broker or copier restarts. For example, select the Kafka 3.9.1 Java reference:

```bash
python3 run_suite.py --aiokafka-source ../aiokafka \
  --test mixed-version-transactions-3.9.1 \
  --producer java --consumer java --transactional-copier java
```

All 32 supported combinations passed against real brokers. Group-metadata-based transactional offset commits remain unsupported for the aiokafka copier.

#### Rolling broker upgrades

The eight `upgrade-transactions-<version>` profiles select `TransactionsUpgradeTest.test_transactions_upgrade` for the same historical releases. The upstream workload starts all three brokers and the isolated controller on the old version, seeds 4,500 records, then copies messages transactionally while a read-committed consumer observes the output. It upgrades the controller and each broker to Kafka 4.1.1, waiting for the input and output replicas to rejoin after each restart. After raising the metadata and transaction feature levels, it restarts the brokers once more and verifies both consumer streams.

The runner reuses the verified historical distributions and supports four producer and verifying-consumer combinations with the Java group-metadata copier. It checks both rolling rounds against the SSH traces and server startup logs, the final feature levels returned by Kafka's feature tool, transaction outcomes and delivery. A passing result requires the first controller shutdown to occur while copying is active, with the concurrent consumer running through the rollout. Copying can finish before activating transaction protocol v2, so the recorded protocol counts and event sequence determine whether that transition was exercised. The default per-case timeout is 1,200 seconds for these profiles.

For example, select the Kafka 3.9.1 Java reference:

```bash
python3 run_suite.py --aiokafka-source ../aiokafka \
  --test upgrade-transactions-3.9.1 \
  --producer java --consumer java --transactional-copier java
```

All 32 supported combinations are configured and await validation. The 32 aiokafka copier substitutions remain unsupported because the upstream test requires group-metadata-based transactional offset commits. See [VALIDATION.md](VALIDATION.md) for the execution plan.

## Full-suite inventory

The inventory command collects and classifies Kafka's default `tests/kafkatest/` scope inside one disposable Docker container with its network disabled. No brokers are required for collection. Ducktape 0.12.0 expands the original decorators and parameters, and the collector verifies every context against the upstream CLI. Python on the host uses only the standard library.

```bash
python3 suite_inventory.py collect \
  --aiokafka-source ../aiokafka \
  --aiokafka-ref b307235066732c28d3a0a09e4c710837575832fc
```

Kafka 4.1.1 contains **1,028 cases across 145 methods** in the default scope, including 897 main system cases, 74 benchmarks and 57 sanity checks. Each inventory preserves the previously pinned version inputs and the classifier source hashes in a distinct `results/<run-id>-inventory-<id>/` directory.

| Applicability | Cases | Meaning |
| --- | ---: | --- |
| `applicable` | 353 | At least one target role is a candidate for independent aiokafka validation |
| `unsupported` | 290 | The target roles require unsupported aiokafka capabilities |
| `unaffected` | 320 | A different implementation or Kafka tool is the operation under test |
| `needs_review` | 65 | A faithful client contract, assertion mapping or capability assessment needs review |

These are applicability classifications for the reviewed aiokafka revision, separate from execution outcomes. Of the 353 applicable cases, 108 also contain a target role that is unsupported, unaffected or requires review. For example, an aiokafka read-committed consumer can participate in a transaction scenario while the transactional message copier continues to run Java. The roles and proposed substitutions are explicit in each record. Supporting workload and diagnostic roles receive separate participation labels. Benchmarks report performance measurements and deserve separate interpretation from correctness assertions.

Each inventory contains:

- `collection.json` with original Ducktape IDs, exact injected parameters, effective parameter defaults, source references and hashes, ignored cases and requested cluster size/spec. It also lists test-like helper files without cases, the Trogdor task specifications in `tests/spec` and the Python project checks in `tests/unit`.
- `inventory.json` with the reviewed operation, role interfaces, participation, applicability reasons, capability requirements, broker and environmental prerequisites, and planned client combinations.
- `summary.json` with case counts, applicability, worker allocation, and matrix readiness. The pinned inventory has 3,564 entries, including all 1,028 Java-reference entries. The configured runner now has 674 entries across 177 profiles, including 480 entries for all 128 parameterizations of `TransactionsTest.test_transactions` in both KRaft topologies, 16 entries for group-mode copying, 32 entries for mixed broker versions and 32 entries for rolling broker upgrades. Other entries retain an explicit adapter, capability, review or runner blocker.

The classification catalog in [inventory/rules.py](inventory/rules.py), with parameter-level rules in [inventory/classify.py](inventory/classify.py), was reviewed against Kafka 4.1.1 and 4.1.0. Other suite revisions can be collected and compared, and their roles remain `needs_review` until the scenario and service changes are reviewed. Unsupported client capability assessments also require rechecking when the selected aiokafka revision changes. The catalog is deliberately conservative about capabilities and Java-specific assertions. Collection can be regenerated without launching any workloads.

### Select execution plans

Use the path printed by `collect` for subsequent offline queries. For example, select the configured consumer target combinations that require up to seven workers:

```bash
python3 suite_inventory.py select results/<inventory-run-id>/inventory.json \
  --suite-area tests --max-workers 7 --readiness runner_configured \
  --coverage target --client consumer=aiokafka
```

Filters include `--case` (case-ID substring), `--suite-area` (`tests`, `benchmarks`, `sanity_checks`), `--parameters` (JSON object of effective parameters), `--applicability`, `--readiness`, `--coverage`, `--client ROLE=CLIENT` and `--max-workers`. The output is a JSON execution selection. Configured entries include exact `runner_args` for `run_suite.py`. The remaining entries are planning data for later adapter and infrastructure work. No test execution occurs during selection.

### Collect and compare another suite revision

```bash
python3 suite_inventory.py collect \
  --aiokafka-source ../aiokafka \
  --aiokafka-ref b307235066732c28d3a0a09e4c710837575832fc \
  --suite-dir .work/kafka-4.1.0 --suite-ref 4.1.0

python3 suite_inventory.py compare \
  results/<older-inventory-run-id>/inventory.json \
  results/<newer-inventory-run-id>/inventory.json
```

This produces added and removed case IDs and changed fields for matching cases, including source hashes, parameter defaults, topology, role classification and execution matrix. The broker image and aiokafka source revision can be selected independently. A different suite/broker pair may require additional runner support before cases become executable. See [VALIDATION.md](VALIDATION.md) for the validated cross-release comparison.

Run the inventory logic checks with `python3 -m unittest discover -s tests`.

## Real-broker run results

Each invocation creates a distinct `results/<run-id>/` directory containing:

- `inputs.json` with the selected revisions, broker image, worker image ID and Docker VM configuration.
- `build.log` with the image build output.
- Per-case original Ducktape reports (including JUnit XML), test and Kafka logs, console output, independent aiokafka event logs and sampled Docker resource usage.
- `summary.json` with the outcome, upstream report status, adapter participation and peak sampled container memory for each case.

A case passes only after the selected upstream assertions succeed. aiokafka cases additionally require role-specific startup and shutdown events from every expected client. Producer participation requires actual acknowledged records, while group and replication consumer participation requires actual records and successful commits. The replication test receives individual record events for its own delivery validation. A failed or inconclusive case makes the command exit nonzero. The original reports and event logs remain available for diagnosis.

The runner creates uniquely named disposable workers and a private bridge network per case and removes them after execution. It retains the cached image and results for subsequent runs. Test source is mounted read-only and the selected local aiokafka revision is packaged using `git archive`.

The verifiable consumer adapter supports classic range assignment, static membership, plaintext connections, native automatic commits, explicit synchronous commits and verbose record events. The console consumer adapter supports classic plaintext record validation, read-committed isolation and partition-aware formatting for group-mode transactions. The producer adapter supports plaintext, acknowledged sends, idempotence, throughput and record limits, explicit older message timestamps, and the upstream numeric value and repeating-key format. The upstream idempotent producer profile requests a million retries and up to five in-flight requests. aiokafka uses its native idempotent retry and request ordering behavior. Other Java-specific retry counts and unsupported producer options fail explicitly. Additional client capabilities are future milestones.
