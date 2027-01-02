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
python3 run_suite.py \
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
python3 run_suite.py \
  --aiokafka-source ../aiokafka \
  --aiokafka-ref b307235066732c28d3a0a09e4c710837575832fc \
  --test replication --producer both --consumer both
```

The local raw results are under `results/20261229T140231Z-57df4e/` (ignored by Git). The combined `summary.json`, original Ducktape reports and role-specific aiokafka event streams record the validation evidence.

The tested producer profile requests idempotence, all acknowledgements and an effectively unbounded Java retry count. aiokafka uses its native idempotent retry behavior and request ordering. This run validates delivery across a real graceful partition-leader shutdown for the selected versions. Further fault modes, versions, security settings and unsupported Java-specific producer properties remain future coverage.

### Regression checks

- The original consumer smoke test passed using `--test smoke --client aiokafka`, confirming the existing command and lifecycle behavior. Local results: `results/20261229T140536Z-37b9f2/`.
- The original group consumption test passed with `--test group --producer aiokafka --consumer aiokafka`. The producer acknowledged 5,097 records with zero send errors, and three consumers delivered 5,068 records and reported 829 successful explicit commits. The producer remains active through consumer shutdown and stops during teardown, so this scenario checks consumed count, position and committed offset consistency. It also exercises the native non-idempotent producer profile. Local results: `results/20261229T140558Z-4acc21/`.

## Milestone 3 – automated full-suite inventory

On 2026-12-29, the collector ran against the complete default scope of Kafka's `tests/docker/run_tests.sh`, `tests/kafkatest/`, with the existing Docker image and Ducktape 0.12.0. The structured loader's complete test context list matched the independently executed `--collect-only --collect-num-nodes` CLI exactly. Both suite checkouts remained clean. Collection reused the 4.1.1 worker image and launched no Kafka brokers.

| Suite release | Main system cases | Benchmarks | Sanity checks | Total cases | Methods | Upstream ignored |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 4.1.1 | 897 | 74 | 57 | 1,028 | 145 | 0 |
| 4.1.0 | 899 | 74 | 57 | 1,030 | 146 | 2 |

For both releases, all collected cases have a unique ID, a reviewed scenario mapping, a role-level applicability classification, and a Java-reference matrix entry. The 4.1.1 classification is summarized below. The extra 4.1.0 cases are two ignored Streams scenarios.

| Area | Applicable | Unsupported | Unaffected | Needs review | Total |
| --- | ---: | ---: | ---: | ---: | ---: |
| Client | 54 | 223 | 0 | 20 | 297 |
| Core | 213 | 45 | 48 | 23 | 329 |
| Connect | 0 | 0 | 145 | 0 | 145 |
| Streams | 0 | 0 | 121 | 0 | 121 |
| Tools | 0 | 0 | 4 | 1 | 5 |
| Benchmarks | 68 | 6 | 0 | 0 | 74 |
| Sanity checks | 18 | 16 | 2 | 21 | 57 |
| **Total** | **353** | **290** | **320** | **65** | **1,028** |

Of the 353 applicable cases, 108 have another target role that is unsupported, unaffected or needs review. The 4.1.1 case inventory has 3,564 planned matrix entries: 1,028 Java references, 2,015 combinations targeting at least one operation under test, and 521 combinations involving supporting clients only. Planned target entries include currently blocked substitutions. At the end of milestone 3, 10 matrix entries in the three proof-of-concept profiles were configured in the runner. Applicability and readiness do not measure pass rate or executed coverage.

The declared cluster allocations range from 2 to 12 workers. There are 446 cases with at most seven allocated workers and 582 with larger allocations. The three previously measured proof-of-concept profiles were feasible on the M1. Benchmarks involving millions of records and resource-intensive larger clusters require separate runtime and memory measurements.

### Cross-release comparison

Kafka 4.1.0 was checked out separately at `13f70256db3c994c590e5d262a7cc50b9e973204`. The changes under `tests/kafkatest` going to 4.1.1 were reviewed. They involve the version constants, a removed ignored Streams test, and the VerifiableProducer sanity check's Java process-version assertion. The same role catalog covers both releases.

The comparison reports two added case IDs, four removed IDs and 52 matching cases with changed fields, including source hashes and the readiness of the three pinned proof-of-concept profiles. Two of the added and two of the removed IDs are the Streams upgrade cases with different explicit snapshot-version parameters. The other two removed IDs are upstream-ignored 4.1.0 Streams cases. No matching case changed applicability. A separate 4.1.0 broker run has not been performed.

### Selection handoff to real Kafka

Selected an entry for `OffsetValidationTest.test_group_consumption` from the generated inventory with `producer=aiokafka`, `consumer=java`, and readiness `runner_configured`. Executed the emitted `runner_args` with the existing proof-of-concept runner. The unmodified upstream scenario passed against real brokers. The aiokafka producer independently recorded one startup, one shutdown, 5,410 acknowledged records and zero send errors. The full case took 40.76 seconds, with a sampled peak aggregate container memory of 1,643.6 MiB and zero cleanup errors. This also completes the remaining group producer/consumer configuration from milestone 2.

Ten inventory regression checks passed, covering exact configuration matching, unsupported protocol and transaction requirements, historical Java-client parameters, supporting versus target participation, ignored cases, benchmark and sanity-check roles, stable case identity, selection, and comparison. Full-scope collection verified both releases independently against the Ducktape CLI. The Docker worker and network checks confirmed successful cleanup after the real test.

Local evidence (ignored by Git):

- `results/20261229T144207Z-inventory-062b7d/` — Kafka 4.1.1 raw collection, classified inventory, summary, selected consumer entries and `compare-from-kafka-4.1.0.json`.
- `results/20261229T144222Z-inventory-e7301d/` — Kafka 4.1.0 raw collection, classified inventory and summary.
- `results/20261229T143652Z-0446f5/` — actual selected group test's upstream report, adapter events, resource samples and summary.

## Milestone 4 – first reliability slice

On 2026-12-29, all 22 selected configurations of eight additional upstream cases passed against real Kafka 4.1.1 brokers and the same pinned aiokafka revision as milestones 1–3. Every case used isolated KRaft and seven allocated workers. The group scenarios used the classic protocol with explicit synchronous commits and a Java workload producer. The replication scenarios used plaintext, idempotent producers and all four producer/consumer combinations.

| Group recovery profile | Java consumer | aiokafka consumer | aiokafka records consumed | Peak sampled memory (MiB), max of both |
| --- | --- | --- | ---: | ---: |
| `consumer-failure` | PASS | PASS | 2,890 | 1,666.1 |
| `broker-failure-clean` | PASS | PASS | 2,376 | 1,445.4 |
| `broker-failure-hard` | PASS | PASS | 6,328 | 1,439.1 |
| `consumer-bounce-all` | PASS | PASS | 6,237 | 1,640.2 |
| `consumer-bounce-rolling` | PASS | PASS | 24,515 | 1,837.0 |

Each group bounce run with aiokafka observed six complete process lifetimes on each of three consumer workers (18 startups and 18 shutdowns). Kafka's original tests verified the consumed position, total records and, for the failure cases, the committed offset. The upstream broker failure assertions also verified that failover did not cause an unexpected group rebalance.

| Replication profile | Java / Java | Java / aiokafka | aiokafka / Java | aiokafka / aiokafka | Peak sampled memory (MiB), max of four |
| --- | --- | --- | --- | --- | ---: |
| `replication-hard-shutdown` | PASS | PASS | PASS | PASS | 1,898.6 |
| `replication-clean-bounce` | PASS | PASS | PASS | PASS | 2,183.9 |
| `replication-hard-bounce` | PASS | PASS | PASS | PASS | 2,234.1 |

The upstream replication workload drove one hard leader shutdown, five graceful leader restarts or five SIGKILLs followed by restarts, depending on the profile. The original delivery assertions verified that all acknowledged records were consumed and that no duplicates occurred. The all-aiokafka runs independently reported matching producer acknowledgements and consumed records of 5,150, 68,789 and 97,463 respectively. All six aiokafka producer runs reported zero send errors. These counts describe the individual workloads and are not throughput comparisons.

The runner now extracts service starts and SSH signal commands from the original Ducktape logs, identifies their roles, and excludes teardown when verifying fault counts. It requires the expected process lifetimes per aiokafka consumer worker. The original Java-producer batch began before these additional checks were implemented. All 22 retained runs were rechecked with the final evidence functions and each passed, with the derived `rechecked-evidence.json` retained alongside the original results. No upstream files were modified.

The longest case took 193.38 seconds and the peak sampled aggregate container memory for a single case was 2,234.1 MiB (about 2.18 GiB). The Docker VM reported 7.75 GiB of memory and eight CPUs. Some replication runs overlapped in two isolated clusters, so the memory figures are per-case samples rather than an aggregate host peak or a benchmark. All runs reported zero cleanup errors.

A fresh full-scope inventory matched all 1,028 upstream parameterizations and now classifies 42 matrix entries across 11 profiles as runner configured. The selection command returned 21 target entries for aiokafka consumer substitutions with at most seven workers. Twelve local regression checks passed. The five new group profiles have also been configured for aiokafka workload producers, but these ten additional group matrix combinations were outside this validation batch. Static membership, automatic commits, rolling broker restarts, coordinator-specific recovery, and further replication configurations remain in milestone 4.

Local evidence (ignored by Git):

- `results/20261229T173013Z-72d5d3/` — 16 Java producer reference and aiokafka consumer runs.
- `results/20261229T174220Z-ca6196/` — six aiokafka producer replication runs.
- `results/20261229T175000Z-inventory-7a7e3f/` — updated full-scope inventory and collection evidence.

## Milestone 4 – remaining classic recovery and partition reassignment

On 2026-12-29, Kafka 4.1.1 and the pinned aiokafka revision were used for 14 additional classic-group profiles. The Java references all passed. The aiokafka consumer passed 11 profiles and failed three upstream recovery assertions. The workload producers in these group scenarios were Java. The 10-worker allocations for the static fencing profiles were successfully provisioned on the M1.

| Profile | Java consumer | aiokafka consumer |
| --- | --- | --- |
| `consumer-failure-auto-commit` | PASS | PASS |
| `broker-failure-clean-auto-commit` | PASS | PASS |
| `broker-failure-hard-auto-commit` | PASS | PASS |
| `broker-rolling-bounce` | PASS | FAIL (both runs) |
| `static-consumer-bounce-all` | PASS | PASS |
| `static-consumer-bounce-rolling` | PASS | PASS |
| `dynamic-consumer-bounce-all` | PASS | PASS |
| `dynamic-consumer-bounce-rolling` | PASS | PASS |
| `static-consumer-rejoin-all` | PASS | PASS |
| `static-consumer-rejoin-rolling` | PASS | PASS |
| `static-fencing-1-stable` | PASS | FAIL / PASS |
| `static-fencing-1-all` | PASS | PASS |
| `static-fencing-2-stable` | PASS | FAIL (both runs) |
| `static-fencing-2-all` | PASS | PASS |

### Native automatic commits and coordinator migration

The three automatic-commit runs passed with native aiokafka auto-commit enabled, consuming 2,636, 2,604 and 5,773 records and independently recording three, two and two successful automatic offset commit responses, respectively. The upstream Java verifiable event stream has no explicit commit events when auto-commit is enabled. The adapter therefore records these native successful responses only in the independent event file.

Both static rejoin tests passed with six complete consumer lifetimes and two broker restarts in each run. Each of the three aiokafka workers discovered coordinator IDs in the sequence `2, 2, 2, 1` for the all-member rejoin and `1, 1, 2, 1` for the rolling rejoin. The hard broker failure with automatic commits also showed all three consumers switching from coordinator 1 to 2. These are native client discovery logs, together with the original upstream membership and consumption assertions.

### Observed aiokafka failures

**Rolling broker restart.** The Java reference completed all ten restarts without unexpected rebalances. The first aiokafka attempt completed six broker shutdowns, then failed `await_all_members` with `Consumers failed to join in a reasonable amount of time`. The affected workers repeatedly logged `Unable to update metadata from [2]` and connection failures to broker 2 while it was unavailable. The pinned client's `client.py` chooses metadata request nodes from the current broker list, and `cluster.py` replaces that list with the brokers returned in each metadata response. This is a plausible explanation for losing contact with the cluster during consecutive broker restarts. The upstream scenario specifies `metadata.recovery.strategy=none` for Java, and the adapter uses the pinned aiokafka client's native behavior, which has no automatic rebootstrap after initial discovery. The dynamic group uses aiokafka's native default session timeout (10 seconds), whereas Java defaults to 45 seconds. The failure should be reproduced in isolation before attributing the difference exclusively to metadata recovery.

**Static instance fencing in a stable group.** The one-conflict case timed out waiting for the conflict consumer to join. Its original consumer received `UnknownMemberIdError` during an offset commit and attempted to rejoin. The new claimant was then fenced and stopped, whereas the upstream classic-group assertion expects the original consumer to stop. The two-conflict case timed out waiting for the two original fenced consumers to stop, and only one native fencing exception was recorded. Both simultaneous-start variants passed with exactly the expected number of native fencing errors.

A likely protocol-level explanation for the stable fencing failures is that the pinned aiokafka client uses heartbeat request versions 0–1 and offset commit versions 2–3, which omit `group.instance.id`. Its join and sync paths handle static membership and fencing, but its offset-commit `UnknownMemberIdError` path resets the generation and attempts another join. The observed original/new member identities and broker responses are retained in the upstream logs and independent event files. This is a source-based diagnosis, and the tests do not alter or patch the aiokafka client to work around it.

### Isolated reproduction

The three failures were rerun sequentially with a temporary macOS idle-sleep assertion. The maximum resource-sampling gap was 4.19 seconds for rolling broker restarts and 4.09 seconds for both static fencing cases. All test workers were cleaned up successfully.

| Profile | Isolated result | Evidence |
| --- | --- | --- |
| `broker-rolling-bounce` | FAIL | All ten broker restarts completed, then the upstream assertion reported nine unexpected rebalances. |
| `static-fencing-1-stable` | PASS | The original consumer with the conflicting instance ID received a fencing error and stopped. |
| `static-fencing-2-stable` | FAIL | Upstream again timed out waiting for both original consumers to stop. Only one native fencing event occurred. |

For rolling broker restarts, all three consumers migrated between coordinators, consumed 69,939 records and successfully committed 18,473 times. Their logs contained six heartbeat session expiration messages and 529 metadata update failures. The broker coordinator logs independently show member removals due to heartbeat expiry and subsequent group generations, reaching generation 10 before teardown. The observed unexpected rebalances are real broker-side rebalances. The 10-second native aiokafka session timeout remains a configuration difference from the 45-second Java default.

For two-conflict static fencing, the original consumer for instance 1 stopped with a fencing error. The original and conflicting consumer for instance 2 remained alive and recorded 22 and 21 assignments, respectively. The actual broker coordinator log recorded three replacements of instance 1 and 42 replacements of instance 2 by joins using an unknown member ID. This demonstrates repeated static membership replacement while the existing group is supposed to remain stable. The single-conflict isolated pass also involved three replacements of instance 1 before the original consumer was fenced. Its initial failure and subsequent pass demonstrate timing-dependent behavior; both outcomes are retained.

The isolated results are retained in `results/20261229T185256Z-8ec9ba/`. No changes were made to the upstream test source or aiokafka client under test.

### Rolling broker recovery with equal session timeouts

A separate diagnostic used `--aiokafka-session-timeout-ms 45000` to match Java's default 45-second timeout. The unchanged upstream rolling-broker test passed all ten restarts with zero unexpected rebalances. Each of the three consumers discovered coordinators in the sequence `1, 2, 1, 2, 1, 2, 1, 2, 1, 2, 1`. They consumed 65,024 records and successfully committed 17,133 times. The independent logs contained zero heartbeat expiration messages despite 170 metadata update failures. The peak sampled memory was 1,463.4 MiB and the maximum resource-sampling gap was 4.24 seconds.

The longer session timeout allowed the group to survive the observed recovery delays in this run. The two native-default failures and the diagnostic pass are separate results. This demonstrates sensitivity to session timeout under broker rolling restarts, while one passing matched-timeout attempt leaves the risk of metadata recovery failures open. The selected timeout is recorded in the invocation, run inputs and result. The upstream assertions and the pinned client remain unchanged. The diagnostic result is retained in `results/20261229T185907Z-c8c538/`.

Local evidence (ignored by Git):

- `results/20261229T180144Z-800d98/` — all 14 aiokafka group cases, including the failures and native client logs.
- `results/20261229T180153Z-cd7599/` — all 14 Java group reference cases.

### Partition reassignment

The four classic-group upstream reassignment parameterizations are configured for all four client combinations. A driver-scoped console bridge switches the ConsoleConsumer service executable and real process lookup while retaining its original output parser and lifecycle. The original source, broker reassignment commands and delivery assertions remain unchanged. The retained-offset cases use a separate timestamped producer before the main workload; both producer lifetimes and their acknowledgements are independently accounted for.

| Profile | Java / Java | Java / aiokafka | aiokafka / Java | aiokafka / aiokafka |
| --- | --- | --- | --- | --- |
| `reassign-live-zero` | PASS | PASS | PASS | PASS |
| `reassign-live-retained` | PASS | PASS | PASS | PASS |
| `reassign-bounce-zero` | PASS | PASS | PASS (retry) | PASS |
| `reassign-bounce-retained` | PASS | PASS | PASS | PASS |

All 14 reassignment runs completed before the pause passed. The final evidence checks matched independent adapter counts to the upstream validator's record totals and identified the primary producer separately from the seed. The all-aiokafka cases acknowledged 11,997, 10,660, 14,633 and 12,771 main-workload records, respectively. All four passed the original delivery assertions. The non-idempotent upstream profile permits duplicates; the consumed totals were 11,997, 10,663, 14,640 and 12,771, respectively.

The initial producer-isolation `reassign-bounce-zero` run experienced a simultaneous approximately 140-second resource-sampling gap with another cluster during broker restarts. It was still in Ducktape teardown when development was paused and was interrupted by request; no final upstream report was available. Its partial producer evidence contains 9,470 acknowledgements and zero send errors. This run is inconclusive. The other concurrent run completed successfully after the gap during its broker startup. The macOS power log subsequently confirmed 138 seconds of idle sleep during that interruption.

Both outstanding producer-isolation cases passed in sequential clusters on resumption. All 16 reassignment configurations now have a passing upstream result, with verified adapter participation and fault evidence. Both cases executed reassignment, restarted two brokers and verified completion. With zero starting offsets the main producer acknowledged 11,969 records and Java consumed exactly 11,969. With retained offsets the separate seed acknowledged 83,803 records, the main producer acknowledged 14,063 and Java consumed 14,069 (duplicates are allowed). Neither case reported send errors or cleanup errors.

The zero-offset retry had a 136.25-second resource-sampling gap after the main producer stopped, corresponding to 134 seconds of macOS idle sleep. Its upstream delivery assertions and fault checks passed. A temporary `caffeinate -i` assertion was used for the remainder of the run. The retained-offset case's maximum sampling gap was 4.19 seconds and its peak sampled container memory was 3,618.4 MiB. The two results are retained in `results/20261229T184550Z-69e05a/`.

An uninterrupted repeat of the zero-offset case also passed with `caffeinate -i` active throughout. The aiokafka producer acknowledged 12,924 records with zero send errors and the Java consumer read 13,031 records, including permitted duplicates. The test recorded both broker restart faults and successful reassignment verification. Peak sampled memory was 3,368.2 MiB and the maximum resource-sampling gap was 4.13 seconds. The passing result is retained in `results/20261229T190159Z-a70f8a/`.

### Inventory and resource results at the pause point

The refreshed inventory contains the same 1,028 upstream cases and 3,564 matrix entries with unchanged applicability counts, including 114 runner-configured entries across 29 profiles. The selector returned 57 consumer-target entries across 11 upstream methods with at most ten workers. All 42 completed executions from this slice were rechecked with the final participation, fault and applicable console-delivery checks. There were 39 passes and three upstream failures; the separate interrupted reassignment is excluded from that count. Fourteen local regression checks passed. The highest sampled memory for a single case was 3,921.5 MiB (about 3.83 GiB), for Java retained-offset reassignment with broker restarts. Multiple clusters ran concurrently during part of the validation; these are per-case memory measurements.

Additional local evidence (ignored by Git):

- `results/20261229T180755Z-a721c7/`, `results/20261229T181020Z-e2a73c/` — all-aiokafka reassignment runs.
- `results/20261229T181741Z-733fbd/` — Java reassignment references.
- `results/20261229T181930Z-2102cf/` — Java producer and aiokafka console consumer runs.
- `results/20261229T182915Z-9e3e4b/`, `results/20261229T183050Z-ffafd3/` — aiokafka producer and Java console consumer runs, including the interrupted case.
- `results/20261229T183039Z-inventory-b2ba94/` — updated full inventory and collection evidence.

### Validation after resumption

Seven additional real-broker executions completed after resumption, comprising five passes and two upstream failures. This includes the separately configured rolling-broker diagnostic and the uninterrupted reassignment repeat. Across all milestones, 74 default combinations and two additional group workload-producer combinations have completed a run, out of 114 runner-configured entries. Of the 74 default combinations, 72 have passed at least once under the original configuration. The two remaining default combinations are the rolling-broker and two-conflict stable fencing cases. The single-conflict stable fencing case includes both a failure and a pass. These counts describe the configured subset of the full inventory and preserve the individual run outcomes. Fourteen local regression checks passed after the runner's diagnostic option was added.

### Remaining aiokafka workload-producer combinations

On 2026-12-30, the remaining 38 configured combinations ran sequentially against Kafka 4.1.1 and the pinned aiokafka revision. Each of the 19 group profiles used an aiokafka producer, once with a Java consumer and once with an aiokafka consumer. The original upstream tests and assertions ran against real brokers. Thirty-six combinations passed and two failed upstream assertions.

| Profile | Java consumer | aiokafka consumer |
| --- | --- | --- |
| `consumer-bounce-all` | PASS | PASS |
| `consumer-bounce-rolling` | PASS | PASS |
| `consumer-failure` | PASS | PASS |
| `broker-failure-clean` | PASS | PASS |
| `broker-failure-hard` | PASS | PASS |
| `consumer-failure-auto-commit` | PASS | PASS |
| `broker-failure-clean-auto-commit` | PASS | PASS |
| `broker-failure-hard-auto-commit` | PASS | PASS |
| `broker-rolling-bounce` | PASS | FAIL |
| `static-consumer-bounce-all` | PASS | PASS |
| `dynamic-consumer-bounce-all` | PASS | PASS |
| `static-consumer-rejoin-all` | PASS | PASS |
| `static-consumer-bounce-rolling` | PASS | PASS |
| `dynamic-consumer-bounce-rolling` | PASS | PASS |
| `static-consumer-rejoin-rolling` | PASS | PASS |
| `static-fencing-1-all` | PASS | PASS |
| `static-fencing-1-stable` | PASS | PASS |
| `static-fencing-2-all` | PASS | PASS |
| `static-fencing-2-stable` | PASS | FAIL |

The all-aiokafka rolling-broker run completed ten broker restarts, then failed the upstream assertion with eight unexpected group rebalances. Its producer acknowledged 71,109 records with zero send errors. The three consumers logged seven heartbeat session expirations, and the broker logs recorded five rebalance preparations caused by heartbeat expiration. This is consistent with the earlier failures using a Java workload producer. That earlier series includes a passing diagnostic with a 45-second aiokafka session timeout.

The all-aiokafka two-conflict stable-fencing run timed out waiting for the conflict consumers to join. One original consumer was fenced. The remaining original and conflicting consumer for instance 2 each recorded 22 and 21 assignments, respectively, and the broker logged 42 replacements of that instance ID. This repeats the competing membership pattern observed with a Java workload producer, although the upstream timeout occurred at a different assertion. The one-conflict stable case passed with both consumers in this batch, following both a failure and a pass with a Java producer in earlier runs.

The aiokafka producers acknowledged 477,600 records in aggregate and reported zero send errors. The upstream group tests check their own consumption, position and membership assertions, and the producer remains active during consumer shutdown in some scenarios. Acknowledgement and consumption totals therefore describe different workloads and are not compared as an end-to-end delivery assertion. The longest resource-sampling interval was 4.93 seconds, peak sampled per-case memory was 1,744.4 MiB, and no cleanup errors were reported. The retained results, original Ducktape reports, logs and adapter events are in `results/20261230T084756Z-54a1f9/`.

All 114 configured matrix combinations have now been executed. Across the retained results, 110 have passed at least once under their normal settings. The other four pair either producer with an aiokafka consumer in the rolling-broker or two-conflict stable-fencing scenario. This accounting covers the configured subset of the full inventory. The initial failure of the one-conflict stable case remains recorded despite later passes.

## Milestone 5 – first transaction profile

On 2026-12-30 the runner added the ordered, clean broker bounce parameterization of `core/transactions_test.py::TransactionsTest.test_transactions` under isolated KRaft, classic consumer groups, `use_group_metadata=False` and `use_transactions_v2=False`. The test requests nine workers and uses eight in this parameterization (one controller, three brokers, one seed producer, one transactional copier and two verifying consumers).

The upstream Java copier enables random transaction aborts while copying 33,333 messages from a single input partition to a single output partition. Its two consumers use `read_committed` and separate groups, one consuming during copying and the other reading the completed output. The original upstream assertions compare the input and both output sequences for equality, order and absence of duplicate messages. The console adapter now supports the upstream invocation without an idle timeout and records each consumer's group ID and isolation level. The runner validates both output streams and successful transaction commit and abort responses from the copier's own logs.

| Producer | Consumer | Transactional copier | Outcome |
| --- | --- | --- | --- |
| Java | Java | Java | PASS |
| Java | aiokafka | Java | PASS |
| aiokafka | Java | Java | PASS |
| aiokafka | aiokafka | Java | PASS |

The initial all-Java reference passed the upstream assertions, but the runner marked it inconclusive because the upstream console service removed stdout during cleanup before it could be collected independently. The driver now enables the existing Ducktape log collection for console stdout and stderr. The repeated reference passed both upstream assertions and runner evidence checks. Three distinct brokers restarted cleanly, the copier completed, and both retained console streams contained the full sequence from 0 to 33,332 in order. The copier logged 45 successful commit and 30 successful abort `EndTxn` responses. Peak sampled memory was 1,914.5 MiB, the maximum resource-sampling gap was 4.21 seconds, and all workers were cleaned up. The full run took 263.33 seconds, including the upstream service log collection and runner cleanup.

| Evidence | Local result directory |
| --- | --- |
| Initial all-Java reference with missing stdout evidence | `results/20261230T093658Z-ee7c79/` |
| All-Java reference with full evidence | `results/20261230T094218Z-02b5db/` |
| Java producer and aiokafka consumers | `results/20261230T094946Z-64f192/` |
| aiokafka producer with Java and aiokafka consumers | `results/20261230T095411Z-cf015e/` |
| Refreshed inventory | `results/20261230T094435Z-inventory-60b9da/` |

The inventory matches the new profile to one exact collected case and records four configured combinations with the Java copier. The copier's four aiokafka substitutions remain `adapter_needed`. This brings the configured total to 118 entries across 30 profiles, with the full inventory still containing 1,028 cases and 3,564 matrix combinations. All 17 local regression tests passed when the profile was added, including the transaction participation and successful EndTxn response checks. The console argument parser was also verified in a network-isolated container without starting a client.

The three aiokafka combinations were run sequentially against the same Kafka 4.1.1 and aiokafka revisions as the reference. All passed the original upstream assertions and runner evidence checks. Each of the two aiokafka seed producers acknowledged 33,333 records with zero send errors. Each aiokafka verifying consumer reported `read_committed` and read 33,333 records; both retained output streams in each run matched the ordered input without duplicates. The Java copier recorded 45 successful commits in each run and respectively 36, 18 and 22 successful aborts for Java/aiokafka, aiokafka/Java and aiokafka/aiokafka. All three brokers restarted, no cleanup errors were reported, and peak sampled per-case memory was 2,050.5 MiB with a maximum sampling gap of 4.25 seconds. The runs took 255.40, 255.41 and 251.32 seconds respectively, including collection and cleanup.

These results provide evidence for aiokafka's read-committed consumption of transactions produced by Java, including aborted transactions, and for aiokafka seed production. They do not test aiokafka's transactional producer or atomic offset commits: the copier is still Java, and seed records are not transactional. The copier finished after the first broker restart but before the second in all three runs, so successful completion does not establish that it continued copying through all three restarts. These are individual runs of one single-partition parameterization, not proof for other workloads, timing or failure modes.

With these four passing combinations included, all 118 entries configured at step 1 had been executed and 114 had passed at least once under their normal settings. The four unresolved entries remain the milestone 4 rolling-broker and two-conflict stable-fencing cases described above.

## Milestone 5 – aiokafka transactional copier

The second step implements the `TransactionalMessageCopier` command and JSON progress contract for the existing ordered case. The upstream service retains process supervision, fault injection and test assertions. The driver substitutes only the copier executable and PID lookup when `--transactional-copier aiokafka` is selected. The adapter initializes a transactional producer before positioning the assigned input consumer, disables consumer auto-commit and uses `read_committed` isolation. It sends each batch to the corresponding output partition, stages the next input offset with the same transaction and then commits or randomly aborts. Following an abort it reads the group offset from Kafka and seeks back to that position. An offset beyond the last confirmed commit fails the adapter. A failed commit propagates to the test because its outcome may be ambiguous.

The runner requires successful native commit and random-abort calls, ordered offset staging and commit evidence covering all 33,333 input records, a broker group-offset readback after aborts and at completion, and participation by the assigned copier worker. The existing upstream delivery and fault checks also apply. The adapter is scoped to contiguous seeded input, plaintext, manual assignment and group-ID-based transactional offsets. The group-mode and group-metadata options are rejected.

| Seed producer | Verifying consumers | Transactional copier | Outcome |
| --- | --- | --- | --- |
| Java | Java | aiokafka | PASS |
| Java | aiokafka | aiokafka | PASS |
| aiokafka | Java | aiokafka | PASS |
| aiokafka | aiokafka | aiokafka | PASS |

All 18 local regression checks passed when the adapter was added. The updated tests verify that inventory selections specify the copier independently and that missing transaction staging or final offset evidence prevents a successful result. In a network-isolated container the adapter parsed the command generated by the actual upstream service, the driver selected the aiokafka PID lookup, and the bridge rejected group-metadata mode. No Kafka client or broker was started for that check.

The refreshed inventory in `results/20261230T101259Z-inventory-a4cba7/` contains 122 configured combinations across 30 profiles. The complete matrix remains 3,564 entries across 1,028 upstream cases.

On 2026-12-30 all four aiokafka-copier combinations ran sequentially against the pinned Kafka 4.1.1 and aiokafka revisions. Each passed both the upstream assertions and runner evidence checks. The copier committed 33,333 records in 45 transactions in each run, and the broker group offset matched the last committed position after each random abort and at completion. The two verifying consumers each received the complete ordered sequence without duplicates. The aiokafka seed producers each acknowledged 33,333 records without send errors.

| Seed producer | Verifying consumers | Random aborts | Duration, seconds | Peak sampled memory, MiB |
| --- | --- | ---: | ---: | ---: |
| Java | Java | 23 | 259.56 | 1,929.2 |
| Java | aiokafka | 20 | 251.82 | 1,702.9 |
| aiokafka | Java | 14 | 256.54 | 1,858.8 |
| aiokafka | aiokafka | 17 | 252.34 | 1,823.1 |

All three brokers restarted in every run. The copier finished after the first broker was signaled and before the second was signaled, so the runs do not establish copying through all three restarts. These results cover one ordered, single-partition case with clean broker bounces and group-ID-based transactional offset commits. Copier crashes, hard broker bounces and multiple partitions remain unvalidated. There were no reported cleanup errors, and the longest resource-sampling gap was 4.31 seconds. Retained logs, upstream reports and adapter events are in `results/20261230T101431Z-276286/`.

All 122 configured combinations have now been executed. Of these, 118 have passed at least once under their normal settings. The four without a pass remain the milestone 4 rolling-broker and two-conflict stable-fencing cases described above.

## Milestone 5 – ordered copier and hard broker bounces

The third transaction step adds the three remaining ordered parameterizations of `TransactionsTest.test_transactions` in Kafka 4.1.1 with the same single input and output partition, 33,333 seed records, isolated KRaft, classic consumer groups, transaction protocol v1 and group-ID-based transactional offsets. The profiles are `transactions-ordered-copier-bounce` (clean restarts), `transactions-ordered-copier-hard-bounce` (SIGKILL and restart) and `transactions-ordered-broker-hard-bounce` (sequential SIGKILL and restart of three brokers). The original test retains its progress thresholds, timeouts, supervision, fault injection and delivery assertions.

The aiokafka copier now explicitly reads the broker's committed input offset and seeks to it after initializing the producer with the same transactional ID on each process start. Its event stream includes the process ID and the start of each commit attempt. The runner matches process lifetimes with upstream start and signal events, requiring an orderly shutdown after SIGTERM and accepting an interrupted lifetime after SIGKILL. When a commit was initiated but its response was not logged before a kill, the new process may recover either the last confirmed offset or the end of that batch. The original delivery assertions and final broker offset verification remain mandatory. In particular, a staged offset without an initiated commit cannot justify advancing the recovered position.

The original client-bounce test requests three restarts and skips any after completion. The runner requires an actual restart before completion, verifies the signal and process identity, and records the actual number of restarts. For broker bounces it requires all three brokers to be signaled and restarted, including at least one shutdown during active copying.

All 21 local regression checks passed, including rejection of unaccounted offset jumps, incomplete clean shutdowns, missing commit initiation and restart evidence without a corresponding fault. A new complete upstream collection in `results/20261230T104324Z-inventory-fc9d67/` verified the three exact parameterizations and all eight combinations per profile. This brings the configured total to 146 entries across 33 profiles, while the full matrix remains 3,564 entries across 1,028 upstream cases.

The three new Java references ran sequentially against the same pinned Kafka 4.1.1 cluster. All passed the original upstream assertions and runner evidence checks. Both retained consumer streams in each run independently matched the integer sequence from 0 to 33,332, including order and absence of duplicates.

| Profile | Actual faults | Successful commits | Successful aborts | Duration (s) | Peak memory (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Copier clean bounce | 3 SIGTERM restarts | 45 | 18 | 227.37 | 2,071.8 |
| Copier hard bounce | 3 SIGKILL restarts | 45 | 22 | 275.45 | 2,129.7 |
| Broker hard bounce | 3 SIGKILL restarts | 45 | 29 | 301.54 | 1,798.3 |

Both copier-bounce references ran four process lifetimes, with all three planned restarts occurring before copy completion. In the hard broker reference the copy completed after the first broker was killed and before that broker restarted. The output was verified after all three brokers had returned. This establishes copying while one broker was down, followed by delivery verification after cluster recovery. The timing leaves recovery of an active copier across multiple broker restarts untested by this particular reference.

All runs completed cleanup without errors. The largest observed memory sample gap was 4.19 seconds. The original reports, logs and resource samples are retained in `results/20261230T104024Z-573c0d/`. The final runner fault checks were also replayed against all three new references and the eight previously passing ordered transaction results, and all passed. The upstream test files and pinned aiokafka source were unchanged.

At this pause point, 125 of the 146 configured combinations have been executed, with 121 having passed at least once under normal settings and four unresolved milestone 4 combinations. The 21 new combinations using aiokafka in any role are awaiting their integration runs. The local checks verify the adapter's evidence requirements, and the Java references establish the real-broker baselines for those runs.

On 2026-12-30 all 21 remaining aiokafka combinations ran sequentially against the pinned Kafka 4.1.1 and aiokafka revisions. The invocation also repeated the three Java-only references. All 24 cases passed the upstream assertions and runner evidence checks.

| Profile | Client combinations passed | Faults before copy completion | Successful commits per case | Random aborts per case |
| --- | ---: | ---: | ---: | ---: |
| Copier clean bounce | 8 of 8 | 3 SIGTERM restarts | 45 | 17–28 |
| Copier hard bounce | 8 of 8 | 3 SIGKILL restarts | 45 | 15–28 |
| Broker hard bounce | 8 of 8 | 1 of 3 SIGKILLs | 45 | 16–35 |

Each case used 33,333 seed records. Both retained consumer streams in every case independently matched the complete sequence from 0 to 33,332, in order and without duplicates. Every aiokafka seed producer acknowledged all records without send errors. The aiokafka copier runs met the native transaction, restart and broker offset evidence requirements. Each copier-bounce case recorded all three restarts before copying finished.

Every broker-bounce case killed and restarted all three brokers. In each, the copier completed after the first broker was killed and before the second was killed. The original delivery checks completed after the broker bounces. These results establish copying during the first outage and subsequent delivery after recovery; they do not establish active copying through all three broker restarts.

No cleanup errors were reported. Peak sampled container memory across the 24 cases was 2,115.8 MiB and the longest resource-sampling gap was 4.62 seconds. Logs, reports, events and resource samples are retained in `results/20261230T105752Z-2fc441/`. All 146 configured combinations have now been executed, and 142 have passed at least once under normal settings. The four unresolved combinations are the milestone 4 rolling-broker and two-conflict stable-fencing cases described above.


### Multi-partition transaction profiles

The four upstream `TransactionsTest.test_transactions` cases with `check_order=False`, isolated KRaft, classic groups, transaction protocol v1 and group-ID offset commits are configured. Each uses nine allocated workers, 100,000 seed records, two input partitions, three output partitions, two assigned-partition copiers with distinct transactional IDs and a shared consumer group, and both verifying consumers in `read_committed` mode. Both copiers preserve their input partition when producing. The unchanged upstream assertions validate record-set equality and absence of duplicates in both output streams.

The existing copier adapter already implements one assigned partition per process. The runner now identifies each copier from its actual remote command, associates completion and restart events with its worker, and reconciles each aiokafka copier's transaction history and final broker offset across restarts. Each partition must have a positive final offset, and the sum of those offsets must equal 100,000. The partition sizes may differ. The original test skips restarts of completed copiers, so an actual restart on at least one of the two copiers is required for client-bounce profiles. Broker-bounce profiles require at least one copier to be active at the first broker kill or clean shutdown.

Pre-execution checks passed:

- Classified the retained Kafka 4.1.1 collection from `results/20261230T104324Z-inventory-fc9d67/` using the updated runner catalog. All four new profiles matched exact collected cases and each has eight configured client combinations. The full inventory remains 1,028 cases and 3,564 matrix combinations, of which 178 across 37 profiles have configured runner paths.
- All 22 local unit tests passed, including independent progress reconciliation for uneven partition sizes, an interrupted commit on one copier, missing or misattributed completion, inconsistent partition identity and incorrect delivery totals.
- Reprocessed the retained fault evidence from all 24 ordered restart cases in `results/20261230T105752Z-2fc441/` and the aiokafka copier events from the 12 cases that used it. All satisfied the generalized evidence checks.

All four Java references passed in `results/20261230T145232Z-f41abe/`. The full matrix then passed in `results/20261230T151226Z-56063a/`, including the 28 combinations involving aiokafka and four repeated Java references. All 32 cases passed the upstream assertions and runner evidence checks. Both `read_committed` consumers in every case received 100,000 records. An independent audit of all 64 retained console streams confirmed that each contained every integer from 0 through 99,999 exactly once. Every aiokafka seed producer acknowledged 100,000 records without send errors. The cases recorded between 44 and 96 successful random aborts each.

All 16 broker-bounce matrix cases restarted three brokers. In each, both copiers were active at the first shutdown and both finished before the second shutdown. These runs exercise copying during the first outage and delivery after all three restarts. They do not establish active copying through the second or third broker restart.

All 16 copier-bounce matrix cases restarted each of the two copiers at least twice. In 14 cases each copier restarted three times. In the remaining two cases one copier restarted twice and the other three times, because upstream skips restarting a copier that has already completed. All aiokafka copier histories passed the per-partition transaction and final broker-offset checks.

Peak sampled container memory across the 32 matrix cases was 2,591.5 MiB, and the maximum resource-sampling gap was 4.36 seconds. No cleanup errors were reported. All 178 configured combinations have now been executed. Of these, 174 have passed at least once under normal settings. The four remaining combinations without a passing result are the milestone 4 rolling-broker and two-conflict stable-fencing cases described above.

### Group-metadata API and transaction protocol v2 profiles

The next 24 profiles cover every remaining `TransactionsTest.test_transactions` case with isolated KRaft and the classic consumer group protocol. Each uses the existing ordered or multi-partition workload, clean or hard broker/copier bounce, and upstream delivery assertions.

| Group-metadata API | Transaction protocol | Cases | Configured combinations |
| --- | --- | ---: | ---: |
| Enabled | v1 | 8 | 32 |
| Disabled | v2 | 8 | 32 |
| Enabled | v2 | 8 | 32 |
| Total | | 24 | 96 |

These cases retain the Java transactional copier and support independent substitution of the seed producer and both verifying consumers. The group-metadata parameter selects the Java `consumer.groupMetadata()` API in a manually assigned consumer. The v2 parameter enables Kafka's `transaction.version=2` broker feature. The pinned aiokafka client uses `AddOffsetsToTxn`, `TxnOffsetCommit` and `EndTxn` v0 request structures and accepts a group ID in `send_offsets_to_transaction`. Group-metadata copier substitutions remain unsupported. The v2-only aiokafka copier combinations remain `needs_review` pending a separate assessment of compatibility with the upgraded broker protocol. They cannot be selected as configured v2 copier cases.

The runner records the group-metadata option from the actual copier launch command for every process lifetime. It also checks each Java copier's offset-staging log messages for the expected protocol and retains their counts. Missing or contradictory protocol evidence prevents a successful result even if the upstream test passes.

Pre-execution checks passed:

- Reclassified the retained, CLI-verified Kafka 4.1.1 collection from `results/20261230T104324Z-inventory-fc9d67/`. All 61 runner profiles match distinct upstream cases exactly. The full inventory is still 1,028 cases and 3,564 matrix combinations, with 274 configured entries. Of the 192 entries for the 24 new cases, 96 are configured, 64 are unsupported and 32 need review.
- All 23 local unit tests passed, including profile readiness, copier selection, group-metadata command evidence and per-copier Java transaction protocol evidence.
- Replayed fault and Java protocol evidence from 39 retained successful Java-copier executions spanning 32 unique client combinations. All passed the updated checks.

The new execution batch consists of 24 Java references followed by 72 combinations involving aiokafka. The previously executed 178 combinations and their results are unchanged.

The first group-metadata Java reference passed in `results/20261230T180341Z-451f7d/`. The first v2 Java reference passed the upstream assertions but was inconclusive under the runner's protocol check: the isolated controller formatted its metadata with `transaction.version=0` while broker formatting requested version 2. Kafka's upstream `KafkaService` creates the isolated controller without forwarding `use_transactions_v2`. The driver bridge now applies the requested feature setting to the isolated controller before startup. The upstream test and assertions remain unchanged. The corrected v2 Java reference passed in `results/20261230T181356Z-284e7c/`, with 73 v2 offset-staging operations, 45 committed transactions and 28 aborts. Each verifying consumer read 33,333 records.

All 96 combinations subsequently passed with the corrected setup: 24 Java references and 24 combinations for each of the Java producer/aiokafka consumer, aiokafka producer/Java consumer and aiokafka producer/aiokafka consumer assignments. Every case satisfied the upstream assertions and runner evidence checks, including successful commits and random aborts and the expected Java copier protocol. Both read-committed consumers received 33,333 records in each ordered case and 100,000 in each multi-partition case. The aiokafka producers reported no send errors.

All 48 broker-bounce cases restarted three brokers. In all 24 ordered cases and 23 of the 24 multi-partition cases, copying was active at the first shutdown and completed before the second. In the remaining multi-partition case one copier was still active at the second shutdown. All 24 ordered copier-bounce cases recorded three copier restarts. The 24 multi-partition copier-bounce cases recorded four to six restarts across their two copiers, as upstream skips restarts after a copier finishes.

Peak sampled container memory was 2,651.2 MiB, the longest resource-sampling gap was 4.44 seconds, and no cleanup errors were reported. Per-case duration ranged from 218.66 to 334.89 seconds. Results are retained in `results/20261230T180341Z-451f7d/`, `results/20261230T181356Z-284e7c/`, `results/20261230T181827Z-d8108a/`, `results/20261230T200204Z-94a681/`, `results/20261230T215005Z-b08eb7/` and `results/20261230T233953Z-7bb874/`. The first directory also retains the inconclusive v2 attempt before the controller fix. The 274 configured combinations have all been executed, with 270 passing at least once and the four previously documented milestone 4 combinations still unresolved.

### Combined-KRaft transaction profiles

The sixth transaction step configures the 32 classic-group combined-KRaft parameterizations of `TransactionsTest.test_transactions`. The upstream scenario requests nine workers and sets `controller_num_nodes_override=1` for the three-broker Kafka service. With combined KRaft, one broker also hosts the only KRaft controller, and the other two brokers have only the broker role. Restarting all three brokers therefore removes the controller during one of the outages. The input/output partition counts, record volumes, clean and hard broker/copier bounces, group-metadata and transaction-v2 parameters, and upstream assertions are identical to the corresponding isolated-KRaft scenarios.

The runner records the `process.roles` property logged by the upstream Kafka service for each actual process start. It requires three broker workers and one controller role, co-located with a broker for combined KRaft and isolated for isolated KRaft. Every restarted worker must retain its roles. Broker-bounce scenarios require exactly one signal and restart on each broker and copying to be active during the first outage. Copier-bounce scenarios require at least one actual copier restart and no Kafka process restarts. The existing per-copier transaction, protocol and delivery evidence remains required.

| Group-metadata API | Transaction protocol | Cases | Configured combinations |
| --- | --- | ---: | ---: |
| Disabled | v1 | 8 | 64 |
| Enabled | v1 | 8 | 32 |
| Disabled | v2 | 8 | 32 |
| Enabled | v2 | 8 | 32 |
| Total | | 32 | 160 |

The v1 group-ID-based cases allow the aiokafka copier, while group-metadata and v2 cases retain the Java copier under the same capability rules as the isolated-KRaft profiles. Of the 256 matrix entries for the 32 cases, 160 are configured, 64 are unsupported and 32 need review.

Pre-execution checks passed:

- Reclassified the retained, CLI-verified Kafka 4.1.1 collection from `results/20261230T104324Z-inventory-fc9d67/`. All 93 runner profiles match distinct upstream cases exactly. The full inventory remains 1,028 cases and 3,564 matrix combinations, of which 434 have configured runner paths.
- All 24 local unit tests passed, including correct topology recognition for broker and copier bounces, rejection of a combined-controller restart with different roles or a missing signal, and existing client selection and transaction evidence checks.
- Re-extracted fault evidence from all 167 retained passing transaction executions (including repeated references). All passed the updated topology and fault checks.

The execution batch consisted of 32 Java references followed by 128 combinations involving aiokafka. All 160 distinct combinations passed with the pinned Kafka 4.1.1 and aiokafka revisions on 2026-12-31, including the upstream assertions and runner evidence checks.

#### Combined-KRaft run and artifact storage

The initial combined-KRaft run passed all 32 Java references, all 32 Java-producer/aiokafka-consumer combinations and 19 aiokafka-producer/Java-consumer combinations. The next case's upstream report recorded PASS, but Ducktape failed while copying logs because the host volume filled. The following case was interrupted. The 253 GiB results directory was subsequently archived case by case, preserving reports and per-file SHA-256 manifests, and fell to 2.9 GiB.

The runner now compresses and verifies Ducktape artifacts after each case and can stream the evidence from existing archives. All 25 local unit tests passed. Fault, delivery, transaction outcome and protocol evidence re-read from two previously archived cases exactly matched their saved results.

The disk-full case passed on retry in `results/20261231T144840Z-fe7311/`. Both consumers received 33,333 records, the aiokafka producer acknowledged all records without errors, and the Java copier used transaction protocol v2. The runner verified and compressed 2,412,928,122 bytes of Ducktape artifacts to 2,834,278 bytes. The remaining 76 combinations also passed. All 77 successful executions after the interruption were archived automatically, reducing 200.1 GB of Ducktape artifacts to 460.1 MB. All 160 passing case directories have archives and manifests, with 421.4 GB of original artifacts compressed to 944.1 MB in total. The complete results directory, including earlier runs and uncompressed reports and events, occupied 3.9 GiB at the end of the batch.

#### Combined-KRaft validation results

| Seed producer | Verifying consumers | Transactional copier | Passed |
| --- | --- | --- | ---: |
| Java | Java | Java | 32 of 32 |
| Java | aiokafka | Java | 32 of 32 |
| aiokafka | Java | Java | 32 of 32 |
| aiokafka | aiokafka | Java | 32 of 32 |
| Java | Java | aiokafka | 8 of 8 |
| Java | aiokafka | aiokafka | 8 of 8 |
| aiokafka | Java | aiokafka | 8 of 8 |
| aiokafka | aiokafka | aiokafka | 8 of 8 |
| **Total** | | | **160 of 160** |

Every case delivered the complete workload to both `read_committed` consumers under the upstream equality, ordering (where requested) and duplicate assertions. Each stream contained 33,333 records in ordered cases and 100,000 in multi-partition cases. The 80 aiokafka seed producers acknowledged every record without send errors. Every case recorded successful transactions and random aborts. The Java copier used the expected transaction protocol in all 128 executions (64 v1 and 64 v2), and the 32 aiokafka copier executions satisfied the per-partition progress, restart and final broker-offset checks.

One ordered hard copier-bounce case, with aiokafka as seed producer and copier and Java as consumer, exercised recovery from an interrupted commit. The copier logged `transaction_commit_started` at offset 15,750, was killed before recording the successful commit event, and resumed at the broker-committed offset 15,750. Its subsequent transactions reached 33,333, and both verifying consumers received all records without duplicates. The local successful-commit events accounted for 32,583 records, with the remaining 750 reconciled from the committed broker offset on restart.

All 80 broker-bounce cases restarted each of the three brokers, including the sole controller co-located with a broker. All copiers were active when that controller was shut down or killed. Copying remained active at controller restart in 79 cases and finished before that start in one ordered case. In the 40 ordered cases, copying remained active at the second broker shutdown in 21 cases. Of the 40 multi-partition cases, both copiers were active at the second shutdown in 21 cases, one was active in 16, and both had finished in three. Copying had finished before the third broker shutdown in every case. The upstream assertions validated delivery after the broker restart sequence.

All 40 ordered copier-bounce cases restarted the copier three times. Among the 40 multi-partition copier-bounce cases, 31 restarted both copiers three times and nine restarted one copier twice and the other three times. This follows the upstream rule to skip completed copiers. None of the 80 copier-bounce cases restarted Kafka processes.

| Workload | Target | Failure mode | Cases passed | Observed successful commits per case | Observed random aborts per case |
| --- | --- | --- | ---: | ---: | ---: |
| Ordered | Brokers | Clean | 20 | 45 | 12–40 |
| Ordered | Brokers | Hard | 20 | 45 | 9–36 |
| Ordered | Copiers | Clean | 20 | 45 | 13–37 |
| Ordered | Copiers | Hard | 20 | 44–45 | 15–32 |
| Multi-partition | Brokers | Clean | 20 | 134–135 | 43–86 |
| Multi-partition | Brokers | Hard | 20 | 134–135 | 46–89 |
| Multi-partition | Copiers | Clean | 20 | 132–135 | 48–76 |
| Multi-partition | Copiers | Hard | 20 | 134–135 | 51–75 |

The final audit matched all 160 combinations to the configured catalog, checked the saved upstream statuses, re-evaluated fault, delivery and copier evidence, matched the per-case result files to their batch summaries, and confirmed the presence and recorded sizes of the 160 passing archives. Peak sampled container memory was 2,515.3 MiB and the longest sampling gap was 5.91 seconds. No cleanup errors were reported. Successful case durations ranged from 227.73 to 355.79 seconds, totaling approximately 12 hours and 35 minutes of sequential case execution, excluding the interrupted attempt and batch setup.

Results are retained in `results/20261231T060116Z-759da2/`, `results/20261231T083336Z-4b4441/`, `results/20261231T110615Z-023339/`, `results/20261231T144840Z-fe7311/`, `results/20261231T145246Z-16f055/`, `results/20261231T155033Z-e6aac3/` and `results/20261231T182341Z-3170b7/`. The third directory also retains the superseded infrastructure failure.

All 320 configured classic-group `TransactionsTest.test_transactions` combinations across isolated and combined KRaft have passed. At the end of this step, all 434 configured combinations across the suite had executed, with 430 passing at least once under normal settings and four unresolved milestone 4 reliability combinations.

### KIP-848 verifying consumers

The seventh transaction step configures the 64 remaining `TransactionsTest.test_transactions` parameterizations. The upstream `group_protocol=consumer` parameter reaches only the concurrent and final `ConsoleConsumer` services through `consumer_group.maybe_set_group_protocol`. Both explicitly request `group.protocol=consumer` and `read_committed`. The upstream `create_and_start_copiers` call does not receive the group protocol parameter. `TransactionalMessageCopier` uses manual partition assignment in this method, with separate transactional IDs, a shared group ID and the existing group-metadata and transaction-v2 options. The seed producer contract is unchanged.

The pinned aiokafka revision `b307235066732c28d3a0a09e4c710837575832fc` uses `JoinGroup`, `SyncGroup` and classic `Heartbeat` requests in its consumer group coordinator. It has no KIP-848 consumer group membership implementation. The console consumer adapter explicitly requires classic groups. Therefore both verifying consumers remain Java in every new executable combination. The assigned-partition aiokafka copier remains applicable when both `use_group_metadata` and `use_transactions_v2` are false, independently of the verifying consumers' group protocol. Group-metadata copier substitutions remain unsupported and the compatibility of the legacy copier with a transaction-v2 broker remains under review.

| Group-metadata API | Transaction protocol | Cases | Configured | Unsupported | Needs review |
| --- | --- | ---: | ---: | ---: | ---: |
| Disabled | v1 | 16 | 64 | 64 | 0 |
| Enabled | v1 | 16 | 32 | 96 | 0 |
| Disabled | v2 | 16 | 32 | 64 | 32 |
| Enabled | v2 | 16 | 32 | 96 | 0 |
| Total | | 64 | 160 | 320 | 32 |

The configured matrix comprises 32 isolated-KRaft and 32 combined-KRaft profiles. Each retains the original nine-worker allocation, 33,333 or 100,000 record workload, upstream clean or hard broker/copier bounces, and delivery assertions. Each supported implementation of the transactional copier can be paired with either seed producer. Every Java-only case is a reference. Seed-producer-only substitutions are supporting coverage, since they supply the workload and the Java copier and consumers perform the transaction and membership operations. The 32 aiokafka-copier combinations exercise transactional behavior as a target role, with the outputs independently observed by Java KIP-848 consumers. The 352 blocked combinations remain in the inventory, including all 256 combinations that select aiokafka as the verifying consumer. This step provides interoperability evidence with KIP-848 consumers and leaves direct aiokafka KIP-848 membership coverage unsupported.

The runner reads the actual `console_consumer.log` of each verifying consumer and records its effective `group.id`, `group.protocol` and `isolation.level`, together with positive member epochs from `ConsumerMembershipManager` transitions to `STABLE`. Reports must identify the concurrent and final consumer workers separately, match the workers that delivered records, and show both configured in the expected read-committed consumer protocol with stable membership. The copier command must continue to use assigned partitions. These checks complement the existing upstream delivery, per-copier transaction, protocol and fault evidence. Missing or contradictory group protocol evidence makes an upstream PASS inconclusive. The readers support both live and archived logs, and the previous classic-group acceptance checks and saved results are preserved.

The retained CLI-verified Kafka 4.1.1 collection was reclassified offline in `results/20270101T050705Z-inventory-5b400f/`. It contains all 64 new cases and 160 configured entries, bringing the totals to 157 profiles and 594 configured combinations across the unchanged 1,028 upstream cases and 3,564 matrix entries. All 128 parameterizations of this upstream method now have configured runner paths.

#### Planned execution

| Seed producer | Verifying consumers | Copier | Cases | Coverage |
| --- | --- | --- | ---: | --- |
| Java | Java | Java | 64 | Reference |
| aiokafka | Java | Java | 64 | Supporting producer |
| Java | Java | aiokafka | 16 | Target copier |
| aiokafka | Java | aiokafka | 16 | Target copier and supporting producer |
| Total | | | 160 | |

Run the local checks first, then the Java reference batch, then the remaining two batches with the pinned client and existing Kafka defaults. The script below derives the exact profile selections from the runner catalog. `check=True` stops before the next batch if the current one returns a failure, allowing the saved evidence to be assessed before continuing. On macOS `caffeinate -i` can be placed before `python3` for the system-test run.

```bash
python3 -m unittest discover -s tests

python3 - ../aiokafka <<'PY'
import subprocess
import sys
from run_suite import TESTS, supports_aiokafka_copier

profiles = [name for name in TESTS if name.endswith('-consumer-protocol')]
copier_profiles = [name for name in profiles if supports_aiokafka_copier(name)]
base = [sys.executable, 'run_suite.py', '--aiokafka-source', sys.argv[1],
        '--aiokafka-ref', 'b307235066732c28d3a0a09e4c710837575832fc',
        '--consumer', 'java']

for selected, producer, copier in ((profiles, 'java', 'java'),
                                   (profiles, 'aiokafka', 'java'),
                                   (copier_profiles, 'both', 'aiokafka')):
    args = [arg for name in selected for arg in ('--test', name)]
    subprocess.run(base + args + ['--producer', producer, '--transactional-copier', copier], check=True)
PY
```

After execution, report the three coverage categories separately and preserve any failed or inconclusive results. Group-mode transactional copying, mixed broker versions, broker upgrades and transactional producer benchmarks remain to be configured.

#### Results

All 160 combinations passed against Kafka 4.1.1 and the pinned aiokafka revision, including 64 Java references, 64 supporting aiokafka seed-producer substitutions and 32 target aiokafka copier substitutions. The 64 Java references ran before the aiokafka combinations. All 26 local unit tests passed.

Six initial attempts were inconclusive despite passing the unchanged upstream assertions. Copying had finished before the first broker shutdown in three, and before any copier restart in two. In the remaining multi-partition case, the log recorded a copier completion between its kill signal and its subsequent restart, followed by another completion, which did not satisfy the runner's required event sequence. The Java reference was retried before the aiokafka batches. The other five were retried after the full batch. All six retries passed the original assertions and the runner's fault-overlap checks. Both the original attempts and retries remain in the results directories.

The final audit matched each supported matrix entry to its saved result, re-evaluated fault, participation, delivery, transaction and Java consumer-group evidence, and checked that every passing case has an archive and manifest with matching archive size. Both Java consumers in each case had the expected group IDs, `consumer` group protocol, `read_committed` isolation and a positive stable member epoch. The upstream assertions verified the output sets and absence of duplicates, plus ordering in ordered cases. Each consumer received 33,333 records in ordered cases or 100,000 in multi-partition cases. Every aiokafka seed producer acknowledged its workload without send errors. Each passing case recorded successful transactions and 12–92 random aborts.

In all 80 broker-bounce cases, copying was active at the first broker shutdown. In the 40 ordered cases, copying remained active at the second shutdown in 11 cases. In the 40 multi-partition cases, both copiers were active at the second shutdown in nine cases, one was active in four, and neither was active in 27. Copying had finished before the third shutdown in every broker-bounce case. In the 40 ordered copier-bounce cases, the copier restarted three times in 39 cases and twice in one. In the 40 multi-partition copier-bounce cases, the per-copier restart counts were three and three in 27 cases, two and three in eight, one and three in four, and zero and three in one. The upstream test skips restarts of completed copiers.

Peak sampled container memory was 2,728.8 MiB, the longest resource-sampling gap was 4.85 seconds, and no cleanup errors were reported for the passing cases. Passing case durations ranged from 218.97 to 353.18 seconds, totaling approximately 12 hours and 26 minutes of sequential case execution. The 160 passing archives compressed 226.8 GB of Ducktape artifacts to 920.1 MB. The audit checked archive presence and recorded sizes; the runner verified file hashes when creating each archive.

Results are retained in `results/20270101T051415Z-b73fe9/`, `results/20270101T051850Z-e12491/`, `results/20270101T102139Z-e94493/`, `results/20270101T102611Z-7247b8/`, `results/20270101T153135Z-9cd289/`, `results/20270101T182818Z-2193a0/`, `results/20270101T183203Z-fceada/`, `results/20270101T183635Z-98807e/`, `results/20270101T184200Z-79d468/` and `results/20270101T184600Z-58878e/`. All 594 configured suite combinations have now been executed. Of these, 590 passed at least once under normal settings and four milestone 4 reliability combinations remain unresolved.

### Transaction step 8 – group-mode copying

**All 16 configured combinations passed against real brokers, including one successful retry.**

The next four upstream cases are `core/group_mode_transactions_test.py::GroupModeTransactionsTest.test_transactions`. The retained Ducktape collection confirms the exact combinations of `failure_mode=clean_bounce|hard_bounce` and `bounce_target=brokers|clients` with `metadata_quorum=ISOLATED_KRAFT`. Each requests ten workers. The workload uses three replicated brokers and one isolated controller, 100,000 seed records with nine repeating keys, nine input and output partitions and three Java transactional copiers. The copiers subscribe to the input topic in a shared classic consumer group, copy records to their original partition in transactions of up to 750 records, randomly abort transactions and include group member metadata in their offset commits. Both read-committed verifying consumers read the output, one during copying and the other afterward.

#### Upstream assertion input correction

The pinned test file has two defects that must be resolved to obtain independent per-partition correctness evidence:

- `VerifiableProducer.acked_by_partition` is keyed by `TopicPartition(topic, partition)`, while the test's final loop checks membership using integer partition IDs. All partitions would be skipped. Convert the map keys to `tp.partition` as the original test returns the seeded values.
- The duplicate and order assertions reference `input_messages`, `output_messages` and `concurrently_consumed_messages` without defining them. Bind these names to the existing lists for the current partition immediately before the original assertions.

The runner checks the exact original file SHA-256 (`3e92e442b24b5fac1e3d4112a5c4510d55f619740994c7ddf45ce152e35107b1`) before preparing this correction. The corrected SHA-256 is `7cd7a1a42a5e10bf3f69460e39d945fbe59a89099b302d353de66de88d47f419`. Static comparison of the parsed Python source verified that all 11 upstream `assert` statements have identical ASTs before and after the correction. The workload, fault logic, parameters, assertion expressions and error messages are preserved. The runner mounts only the corrected test file over the original driver path, read-only, and retains `group_mode_transactions_test.py`, `upstream-test.patch` and both source hashes in the case result. The host checkout is unchanged. Any different source hash requires review before execution. The Java references use the exact same correction as the aiokafka combinations.

#### Applicability and evidence

The existing aiokafka seed producer supports the upstream idempotent and repeating-key options. The console consumer adapter now accepts the upstream `--property print.partition=true` option and emits `Partition:<id>\t<value>` using the partition of each actual consumed record. The original validator and partition assertions evaluate those records. The group-mode copier requires `sendOffsetsToTransaction` with the current group member ID and generation. The pinned aiokafka API accepts only a group ID. Substituting it for the group-mode copier would lose the upstream membership-fencing contract and is unsupported in all 16 such matrix entries.

In addition to the upstream assertions, the runner requires both verifying streams to deliver exactly 100,000 partition-tagged records with matching per-partition counts. When using the aiokafka seed producer, its real per-partition acknowledgements must match those counts and there must be no send errors. The three distinct copier workers must start with `--input-partition -1`, `--use-group-metadata` and `--group-mode`, complete the copy, and show actual v1 transactional offset staging with positive group generations and nonempty member IDs from the expected group. Staged membership must match successful group synchronization in each Java copier log. Each worker must provide its own membership evidence and stage offsets. In copier-bounce cases at least one signalled and restarted worker must demonstrate a new member ID. Existing successful commit and abort, real signal, broker restart, fault overlap, topology, adapter participation and archive verification requirements continue to apply. Missing or contradictory evidence makes an upstream PASS inconclusive.

Offline reclassification of the retained CLI-verified collection in `results/20270101T191547Z-inventory-960e2f/` matched all four profiles, including the original source hash for every case. The full inventory remains 1,028 upstream cases and 3,564 matrix combinations, now with 610 configured combinations across 161 profiles. All 29 local unit tests passed at implementation, including the group-mode applicability, fault and membership, and partition delivery checks.

#### Planned execution

| Seed producer | Verifying consumers | Copier | Cases | Coverage |
| --- | --- | --- | ---: | --- |
| Java | Java | Java | 4 | Reference |
| Java | aiokafka | Java | 4 | Target consumer |
| aiokafka | Java | Java | 4 | Supporting producer |
| aiokafka | aiokafka | Java | 4 | Target consumer and supporting producer |
| Total | | | 16 | |

Run the four Java references first and inspect the assertion correction, actual group assignment and offset staging evidence and fault overlap before proceeding. Keep the existing worker memory limits (1,200 MiB per worker, 800 MiB driver) and serial execution. The larger group-mode workload and three JVM copiers need resource measurement in the reference batch. The previous transaction runs used up to nine workers and provide a starting point for the ten-worker case; the new peak and timing are pending. The exact commands can be derived from the runner catalog as follows. On macOS, prefix the Python invocation with `caffeinate -i` to keep the machine awake.

```bash
python3 - ../aiokafka <<'PY'
import subprocess
import sys
from run_suite import TESTS

profiles = [name for name in TESTS if name.startswith('group-mode-transactions-')]
base = [sys.executable, 'run_suite.py', '--aiokafka-source', sys.argv[1],
        '--aiokafka-ref', 'b307235066732c28d3a0a09e4c710837575832fc',
        '--transactional-copier', 'java']
args = [arg for name in profiles for arg in ('--test', name)]
for producer, consumer in (('java', 'java'), ('java', 'aiokafka'),
                           ('aiokafka', 'java'), ('aiokafka', 'aiokafka')):
    subprocess.run(base + args + ['--producer', producer, '--consumer', consumer], check=True)
PY
```

The first batch is the Java baseline and `check=True` stops the sequence on a failure or inconclusive result, allowing investigation before proceeding. Preserve each attempt and review the new scenario's resource usage before broadening coverage. The remaining transaction methods concern mixed broker versions, broker upgrades and transactional producer benchmarks.

#### Results

All 16 combinations passed against Kafka 4.1.1 and the pinned aiokafka revision, including all four Java references and all 12 combinations involving aiokafka. The Java references ran first. All 29 local unit tests passed before the system runs.

One initial attempt, the clean copier bounce with aiokafka producer and consumers, passed the corrected upstream assertions but was inconclusive under the runner's fault check. A copier logged completion between its stop signal and restart, followed by another completion after restart. Its participation, delivery, transaction and group-membership evidence passed. A separate retry passed all checks. Both attempts remain available.

The audit matched each supported combination to a passing result and rechecked the saved fault, participation, delivery, transaction protocol and membership evidence. Both consumers received 100,000 records in each passing case, with matching partition counts. Every aiokafka producer acknowledged all 100,000 records without send errors. Each passing case recorded successful commits and 52–86 aborts. Three Java copiers staged offsets using observed group membership, and copier-bounce cases showed a restarted member rejoining. Archive and manifest files are retained for all passing cases; individual archive files were hash-verified by the runner when created.

The upstream workload creates nine input and output partitions, but its nine repeating keys map to seven populated partitions for these client versions. The partition-specific output assertions therefore cover the seven partitions that received records; they do not establish transactional record delivery on the two empty partitions. The group-mode copier remains Java because aiokafka's transactional offset API lacks the required member metadata. The correction to the pinned upstream assertion inputs is documented above and was applied equally to reference and aiokafka runs.

The largest sampled aggregate container memory was 3,269.4 MiB. The longest sample interval was 4.18 seconds. Passing attempts took 308.52–373.47 seconds each. All 17 attempts, including the inconclusive attempt and retry, took approximately 92.5 minutes of sequential case time. The 17 compressed archives occupy 162.4 MB. No cleanup errors were reported.

Results are retained in `results/20270101T191848Z-1543d0/`, `results/20270101T194100Z-ada212/`, `results/20270101T200248Z-6d532f/` and `results/20270101T204650Z-d22c15/`. All 610 configured combinations have executed, and 606 have passed at least once under normal settings. Four milestone 4 reliability combinations remain unresolved.

### Transaction step 9 – mixed broker versions

**All 32 supported combinations passed against real brokers.**

The upstream `core/transactions_mixed_versions_test.py::TransactionsMixedVersionsTest.test_transactions_mixed_versions` has eight collected, non-ignored parameterizations. Each requests eight workers, `metadata_quorum=ISOLATED_KRAFT` and `group_protocol=None`, which leaves the console consumer's group protocol at its classic default. The older releases are 4.0.0, 3.9.1, 3.8.1, 3.7.2, 3.6.2, 3.5.2, 3.4.1 and 3.3.2. The test creates three brokers and one isolated controller at the old version, then selects the current Kafka version for the first broker. The exact upstream test source is mounted read-only and its assertions are unchanged.

The test seeds 1,000 records in one input partition, uses one assigned-partition Java copier with transaction size five and random aborts, and validates equality and lack of duplicates in both read-committed output streams. Input and output have replica assignment `1:2:3`, and each of the 50 transaction-state partitions has assignment `3:2:1`. This deliberately places input and output leadership on the current broker and transaction coordination on an older broker. The upstream test runs a static mixed-version cluster and schedules no broker or client faults. Rolling upgrades are a separate upstream test.

The pinned aiokafka producer supports the idempotent seed workload, and aiokafka consumers can read the committed transactional output using classic groups. The copier uses `--use-group-metadata`, which the pinned aiokafka offset API cannot provide. Keep the Java copier in every supported combination.

#### Historical distribution provisioning and evidence

The provisioning code uses the same Scala artifacts as the pinned upstream `tests/docker/Dockerfile` (Scala 2.12 for the 3.x releases and 2.13 for 4.0.0). `historical_kafka.py` downloads the release and its published SHA-512 checksum from `https://archive.apache.org/dist/kafka/` using `curl`. It verifies the archive before caching it and rechecks the digest on reuse. A checksum mismatch stops preparation. Downloads, checksums and derived Docker images are cached per historical version, so only the selected historical release is added to the existing current worker image for each case. The derived image places the old binaries at `/opt/kafka-<version>`, the location expected by the unmodified upstream path resolver. Historical broker processes have their own container filesystem, as in the existing runner.

The run inputs record the distribution URL, SHA-512 digest, version, Scala artifact name, source hashes and derived image ID. Historical image build logs are retained separately. The Java references must establish actual interoperability and successful provisioning of each selected release. All eight historical downloads and image builds completed during validation.

The scenario-specific driver observes the actual topic descriptions immediately after the upstream service creates them, before seeding, and saves the raw responses in `mixed-version-topics.json`. The runner checks each process's role, node ID and installation path from the startup trace against the real `Kafka version` lines in server stdout. Kafka 4.1.1 must run on broker 1 and the selected older release on brokers 2 and 3 and the isolated controller. Both input and output must have broker 1 as leader and replicas 1, 2 and 3 in sync, and all 50 transaction-state partitions must have broker 3 as leader with reversed replica order and all three replicas in sync. The copier's transaction coordinator log must identify that same older broker. These checks complement the upstream delivery assertions and existing adapter participation, transaction-v1 protocol, successful commit and abort, copier completion and topology evidence. The runner requires the single expected lifetime for each Kafka process and copier, with both verifying consumer workers and the seed producer present. Missing or contradictory evidence makes an upstream PASS inconclusive. The short workload can complete before the concurrent consumer joins, so the recorded process order identifies overlap where present.

Offline reclassification of the existing CLI-verified collection in `results/20270101T212100Z-inventory-c16331/` matched all eight cases. The full inventory remains 1,028 upstream cases and 3,564 matrix combinations, now with 642 configured combinations across 169 profiles. The mixed-version block has 32 configured combinations and 32 unsupported aiokafka copier substitutions. Local regression checks have been added for the matrix, historical checksum/cache behavior and version, leader, coordinator and lifecycle evidence. All 32 local unit checks passed before the Java references and aiokafka batches.

#### Planned execution

| Seed producer | Verifying consumers | Copier | Cases | Coverage |
| --- | --- | --- | ---: | --- |
| Java | Java | Java | 8 | Reference |
| Java | aiokafka | Java | 8 | Target consumer |
| aiokafka | Java | Java | 8 | Supporting producer |
| aiokafka | aiokafka | Java | 8 | Target consumer and supporting producer |
| Total | | | 32 | |

Run the unit checks first, then all eight Java references before the three aiokafka batches. Preserve the existing serial execution, 1,200 MiB worker and 800 MiB driver memory limits. Each per-version cache is prepared on demand. The first run may take longer due to downloads and image building. On macOS, prefix the integration command with `caffeinate -i` to keep the machine awake.

```bash
python3 -m unittest discover -s tests

python3 - ../aiokafka <<'PY'
import subprocess
import sys
from run_suite import TESTS

profiles = [name for name in TESTS if name.startswith('mixed-version-transactions-')]
base = [sys.executable, 'run_suite.py', '--aiokafka-source', sys.argv[1],
        '--aiokafka-ref', 'b307235066732c28d3a0a09e4c710837575832fc',
        '--transactional-copier', 'java']
args = [arg for name in profiles for arg in ('--test', name)]
for producer, consumer in (('java', 'java'), ('java', 'aiokafka'),
                           ('aiokafka', 'java'), ('aiokafka', 'aiokafka')):
    subprocess.run(base + args + ['--producer', producer, '--consumer', consumer], check=True)
PY
```

Inspect the Java results and actual historical topology evidence before the substitutions. Keep failures and inconclusive attempts with their diagnostics and resolve provisioning or adapter issues independently. The next transaction steps cover rolling broker upgrades and transactional producer benchmarks.

#### Results

All 32 combinations passed against the pinned aiokafka revision and Kafka 4.1.1, including eight Java references and 24 combinations involving aiokafka. All eight Java references ran and passed before the aiokafka batches. All 32 local unit checks passed before the system run. No integration attempts failed or required a retry.

The final audit matched each producer, consumer and historical broker version to exactly one passing result. It rechecked the recorded process lifetimes, actual broker versions, topic placement, transaction coordinator, transactional protocol, participation and delivery evidence. Both consumers received 1,000 records in every case. Each of the 16 aiokafka producers acknowledged all 1,000 records without send errors. Each case recorded successful commits and 74–116 aborts. The upstream assertions verified equality and absence of duplicate output records. The transaction copier remained Java in all cases because the pinned aiokafka client lacks group-metadata-based transactional offset commits.

The largest sampled aggregate container memory was 2,116.2 MiB and the longest sample interval was 4.19 seconds. Cases took 267.65–288.33 seconds each, totaling about 146.3 minutes of sequential case execution. The 32 archives occupy 103.0 MB, down from 3.45 GB of source artifacts. The audit checked archive and manifest presence and matching recorded archive sizes. The runner verified individual archived file hashes when creating each archive. No cleanup errors were reported.

This test exercises a static mixed-version cluster, with input and output leaders on the current broker and the transaction coordinator on an older broker. It does not inject a broker failure or perform a rolling upgrade. Those behaviors require separate scenarios. The snapshot verifies the topic leadership before the copy, and the copier log verifies the transaction coordinator it actually discovered.

Results are retained in `results/20270101T214417Z-62e82d/`, `results/20270101T222304Z-83c255/`, `results/20270101T230005Z-1607f3/` and `results/20270101T233713Z-7ef63c/`. All 642 configured combinations have executed, and 638 have passed at least once under normal settings. Four milestone 4 reliability combinations remain unresolved.

### Transaction step 10 – rolling broker upgrades

**Implementation complete. Real-broker validation pending.**

The upstream `core/transactions_upgrade_test.py::TransactionsUpgradeTest.test_transactions_upgrade` has eight collected, non-ignored parameterizations for Kafka 4.0.0, 3.9.1, 3.8.1, 3.7.2, 3.6.2, 3.5.2, 3.4.1 and 3.3.2. Each requests eight workers, `metadata_quorum=ISOLATED_KRAFT` and `group_protocol=None`, using classic groups. The same SHA-512-verified distributions and derived worker images from step 9 are reused. The upstream test runs from the read-only checkout with its original assertions.

All three brokers and the isolated controller initially run the selected older release. An idempotent producer seeds 4,500 records in one input partition. A current Java assigned-partition copier uses transactions of five records, group-metadata-based transactional offset commits and random aborts. The concurrent read-committed consumer first receives data, then the upstream test upgrades the controller and each broker in sequence to the current Kafka version, waiting for all three replicas of both input and output topics to rejoin the ISR after each restart. After the binary roll, it upgrades `metadata.version` to `4.1-IV1` and `transaction.version` to 2, then restarts the three brokers again to ensure they advertise the new API versions. The upstream test waits for copying to finish, drains the concurrent consumer and starts a second verifying consumer. Both consumer streams must contain the same set of records as the acknowledged input with zero duplicates.

The seed producer and both verifying consumers can be substituted independently. The seed producer finishes its workload before the binary upgrade begins, so its substitution provides supporting evidence for the historical broker rather than producer recovery during the upgrade. The concurrent consumer remains running through both restart rounds. The pinned aiokafka copier lacks the group-metadata offset commit API, leaving all 32 aiokafka copier substitutions unsupported even though aiokafka can consume the read-committed output.

#### Upgrade evidence

The runner checks that the controller and brokers initially start using the historical installation and that the actual node IDs, process roles and successful startup messages agree with the command trace. Every broker has three lifetimes (historical, current, current) and the isolated controller has two (historical, current). The first round must stop and restart the controller and then brokers 1, 2 and 3 with SIGTERM. The metadata and transaction feature upgrade commands must follow in that order, then the same three brokers must restart again. In the appended server stdout logs, each completed startup is associated with its actual `Kafka version` and `Kafka Server started` node ID. The runner requires the first controller stop to occur between copier start and completion, after the concurrent consumer starts. It also checks that the concurrent consumer stops only after the second restart round and copy completion, followed by the independent verifying consumer.

When the verifying consumer is about to start, the driver observes the actual finalized features using the current Kafka `kafka-features.sh describe` command on its worker. The raw output and command are retained in `upgrade-features.json`. An observation error, missing process evidence or unexpected level makes an upstream PASS inconclusive. The runner retains the normal participation, delivery, successful commits and aborts and copier protocol checks. The protocol check requires actual v1 offset staging and permits observed v2 staging if copying remains active when the transaction feature is upgraded. The original workload may finish before that event. A passing result then establishes delivery across the rolling upgrade and final feature activation, with transaction protocol v2 copying still unexercised. The retained chronology and protocol counts distinguish these outcomes.

Offline reclassification of the existing CLI-verified collection in `results/20270101T212100Z-inventory-c16331/` matched all eight exact cases. The full inventory remains 1,028 upstream cases and 3,564 matrix combinations, now with 674 configured combinations across 177 profiles. All 34 local regression checks passed, including the new matrix, real-version and restart trace requirements, finalized features and protocol evidence. The startup parser also identified all actual historical and current server versions in the eight retained mixed-version Java runs. The 642 previously executed combinations and their results are unchanged.

#### Planned execution

| Seed producer | Verifying consumers | Copier | Cases | Coverage |
| --- | --- | --- | ---: | --- |
| Java | Java | Java | 8 | Reference |
| Java | aiokafka | Java | 8 | Target consumer |
| aiokafka | Java | Java | 8 | Supporting producer |
| aiokafka | aiokafka | Java | 8 | Target consumer and supporting producer |
| Total | | | 32 | |

Run the local checks and the eight Java references before the three aiokafka batches. The runner retains serial execution, 1,200 MiB worker and 800 MiB driver memory limits and archive verification. The upgrade profiles have a 1,200-second default per-case timeout to accommodate seven sequential Kafka restarts and the original ISR waits. On macOS, prefix the integration command with `caffeinate -i`.

```bash
python3 -m unittest discover -s tests

python3 - ../aiokafka <<'PY'
import subprocess
import sys
from run_suite import TESTS

profiles = [name for name in TESTS if name.startswith('upgrade-transactions-')]
base = [sys.executable, 'run_suite.py', '--aiokafka-source', sys.argv[1],
        '--aiokafka-ref', 'b307235066732c28d3a0a09e4c710837575832fc',
        '--transactional-copier', 'java']
args = [arg for name in profiles for arg in ('--test', name)]
for producer, consumer in (('java', 'java'), ('java', 'aiokafka'),
                           ('aiokafka', 'java'), ('aiokafka', 'aiokafka')):
    subprocess.run(base + args + ['--producer', producer, '--consumer', consumer], check=True)
PY
```

Review the reference outcomes, actual startup and feature evidence, copy overlap, resource usage and elapsed times before running the substitutions. Keep individual failures and inconclusive results. Transactional producer benchmarks remain the next transaction-related scenario block.

#### Reference batch in progress

The first eight Java reference attempts produced seven passes and one failure. The Kafka 3.4.1 attempt timed out waiting for the copier after it had copied 4,085 of 4,500 records. The copier logged `UNKNOWN_SERVER_ERROR` on a transactional offset commit and entered a fatal error state. The broker group-coordinator log recorded `ArrayIndexOutOfBoundsException: Histogram recorded value cannot be negative` while handling that commit. The attempt recorded 817 committed and 409 aborted transactions, with offset staging under both protocol v1 and v2. Its result and compressed logs are retained in `results/20270102T045339Z-5949cd/upgrade-transactions-3.4.1-java-java/`. A separate Java reference retry passed and is retained in `results/20270102T055235Z-5b6f3b/`. This failure occurred without aiokafka participating. All eight Java references have a passing attempt. The 24 aiokafka combinations are running.
