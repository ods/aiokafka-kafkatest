# Goal and implementation plan

## Goal

Integrate the full Apache Kafka system test suite with aiokafka. Discover and account for every upstream scenario and parameter combination under the default `tests/kafkatest/` entry point, including benchmarks and service sanity checks. Execute all applicable scenarios with aiokafka participating in the operation being validated. Preserve the independent upstream assertions and use real brokers, client processes and real faults. The most valuable evidence concerns distributed behavior that the existing aiokafka suite cannot fully exercise with mocks or a single broker.

The three input revisions are independent:

- Apache Kafka system test suite revision (scenarios and assertions).
- Kafka broker release(s), including mixed-version clusters for upgrade scenarios.
- aiokafka source revision or release under test.

Use Java clients as the reference. Eventually support Java/Java, Java/aiokafka, aiokafka/Java and aiokafka/aiokafka producer/consumer combinations. Record the exact inputs, configuration, client participation, results and diagnostics for every run. Compare results across client releases without changing scenario assertions.

## Milestones

1. **Consumer proof of concept.** Execute two unmodified upstream tests through Ducktape with a real Kafka cluster. Implement the minimal VerifiableConsumer CLI and event contract. Run each with the original Java client and with aiokafka; retain logs and measure local resource usage.
2. **Producer adapter.** Implement VerifiableProducer and exercise all four client combinations with upstream end-to-end record validation.
3. **Suite inventory.** Discover the entire suite and its parameterizations, record required client capabilities, broker features, topology and client participation, and make the execution matrix selectable. Preserve results across upstream revisions.
4. **Reliability scenarios.** Extend supported consumer/producer options and run upstream group, coordinator, leader-election, replication, restart and failover cases. Use real fault triggers and preserve evidence of observed faults and recovery.
5. **Specialized coverage.** Add adapters wherever applicable for transactions, compression, authentication, authorization, upgrades and other features. Identify scenarios that only exercise server/Java-specific features or require unsupported protocols. Add separately labelled aiokafka-specific regression scenarios when the upstream suite leaves gaps.
6. **Full-suite operation.** Run the complete applicable matrix periodically and for release candidates, with unattended setup, bounded execution, cleanup, evidence capture and comparison. Use larger hosts for scenarios that exceed local capacity.

## Milestone 1 – scope

**Status: completed.** See [VALIDATION.md](VALIDATION.md) for the successful four-case run and measured resource usage.

Pin Apache Kafka [4.1.1](https://github.com/apache/kafka/tree/4.1.1/tests) at `be816b82d25370ceac697ccf7c88cea873e9b4e3`. Default to its matching broker release and a clean, explicitly selected revision of the local aiokafka checkout. These inputs remain configurable. The first run uses Kafka's isolated KRaft mode and the classic consumer group protocol.

| Upstream test | Purpose | Allocated workers |
| --- | --- | ---: |
| `client/pluggable_test.py::PluggableConsumerTest.test_start_stop` | Consumer lifecycle and adapter loading | 4 |
| `client/consumer_test.py::OffsetValidationTest.test_group_consumption` | Consumption after membership changes, matching consumed counts, positions and committed offsets | 7 |

Use Ducktape and the upstream `VerifiableClientApp` mechanism. A small disposable container environment provides SSH-accessible workers and Kafka binaries without building all of Kafka's historical distributions. Keep the upstream test source unmodified. Pass the original CLI options to the adapter; preserve its native consumer behavior, report actual outcomes and fail explicitly on unsupported options. The first adapter supports classic range assignment and synchronous explicit commits as used by these scenarios.

### Acceptance criteria

- Both named upstream tests execute using the original scenarios and assertions against real brokers in independent processes.
- The Java reference runs and the aiokafka runs have separate, retained results. aiokafka runs provide evidence of actual adapter participation.
- A single command prepares the environment and executes a selectable test/client combination; workers and networks are cleaned up afterward.
- Preserve the exact suite and client revisions, broker image/version, test logs, exit status, duration and resource samples.
- A reproducible upstream assertion failure with valid execution is a valuable result. Infrastructure and adapter failures must remain distinguishable from client behavior.
- Measure the memory footprint on the M1 host before claiming its capacity for larger scenarios.

The first milestone covers one Kafka suite/broker combination. More broker versions and cross-version runs follow once the foundation is verified.

## Milestone 2 – producer adapter and end-to-end validation

**Status: completed.** All four replication configurations passed. See [VALIDATION.md](VALIDATION.md) for the observed broker shutdowns, record counts and resource measurements.

Implement the `VerifiableProducer` CLI with real aiokafka delivery outcomes and extend the consumer adapter to emit each record when the upstream scenario requests verbose output. Preserve the upstream record format, producer acknowledgements and graceful stop/flush behavior.

Run the original `core/replication_test.py::ReplicationTest.test_replication_with_broker_failure` with isolated KRaft, plaintext, idempotence enabled and a clean shutdown of the partition leader. Its three-broker cluster has three replicated partitions and requires two in-sync replicas. The upstream test verifies that every acknowledged record was consumed and rejects duplicates with idempotence enabled.

| Producer | Consumer |
| --- | --- |
| Java | Java |
| Java | aiokafka |
| aiokafka | Java |
| aiokafka | aiokafka |

Record participation, acknowledgements, send errors, consumed records, commits and results for each combination. The Java-only case is the reference. The mixed cases isolate the client roles, and the all-aiokafka case exercises their interoperability. Keep Kafka's original assertions and the real leader shutdown. The default profile tests the native idempotent producer, whose retry and request ordering controls differ from the Java producer.

## Milestone 3 – suite inventory and applicability

**Status: completed.** The default upstream Ducktape scope contains 1,028 cases across 145 methods in Kafka 4.1.1. The inventory includes 897 main system cases, 74 benchmark cases and 57 sanity checks. Kafka 4.1.0 was also collected and its classification reviewed (1,030 cases, including two upstream-ignored cases).

Acceptance criteria:

- Collect every case through Ducktape's structured loader and independently match every collected context against `ducktape --collect-only --collect-num-nodes`.
- Preserve the exact case identifier, injected and default parameters, cluster allocation, ignore marker, source location and source hashes.
- Classify each participating service role and its required capabilities. Distinguish the role whose behavior is tested from supporting or diagnostic clients. Record required broker versions, quorum, feature parameters and identified environmental prerequisites.
- Generate selectable Java-reference and aiokafka-substitution combinations, with a separate readiness status. Include unsupported scenarios and upstream-ignored cases in the inventory.
- Retain inventories by revision and compare case additions, removals, source changes and applicability or matrix changes. Use reviewed role mappings for covered revisions and flag other revisions for review.
- Verify the handoff from a selected configured matrix entry to the existing runner against real brokers.

The initial classification uses reviewed scenario/service mappings and automated parameter-level rules. For Kafka 4.1.1, 353 cases have at least one applicable target role (108 have another target role that cannot yet be covered), 290 have unsupported target capabilities, 320 exercise an operation unaffected by aiokafka, and 65 require review. The inventory enumerates 3,564 matrix entries, including the 1,028 Java references. Ten entries covering three upstream cases have configured runner paths. See [VALIDATION.md](VALIDATION.md) for the actual collection and selection evidence.

## Milestone 4 – reliability scenarios

**Status: both planned reliability slices implemented and validated, including isolated failure reproduction.** The first slice configures the upstream classic-group explicit-commit consumer failure, all-member and rolling consumer bounces, clean and hard broker failures, and the remaining plaintext idempotent leader-failure and bounce cases. All eight additions match exact collected cases in Kafka 4.1.1 and each requests seven workers. Together with the original profiles this gives 42 configured matrix entries across 11 upstream cases.

All 22 executed configurations passed the unchanged upstream assertions with verified fault and participation evidence. The first slice exercised five group recovery cases with Java and aiokafka consumers and three replication cases with all four client combinations. Peak sampled per-case memory was about 2.18 GiB. See [VALIDATION.md](VALIDATION.md) for execution evidence and the remaining unexecuted combinations.

The remaining slice adds 14 classic-group scenarios covering static membership, native auto-commit, rolling broker restarts and coordinator migration, and four partition reassignment profiles covering live and bouncing brokers with zero and retained starting offsets. The runner now configures 114 matrix entries across 29 upstream cases.

At the pause point 42 additional executions completed (39 passed, three upstream failures), and one reassignment execution was interrupted. Both outstanding aiokafka producer/Java consumer reassignment bounce profiles subsequently passed, completing the four-client-combination matrix for all four reassignment profiles. Isolated reruns confirmed the rolling broker and two-conflict stable fencing failures. The one-conflict stable fencing case passed on rerun after failing initially. Broker coordinator logs show real unexpected group rebalances and repeated replacement of static members. The observed outcomes are retained as independent upstream test results. A separate rolling-broker diagnostic passed with Java's 45-second session timeout, indicating that the group is sensitive to recovery delays under aiokafka's native 10-second default. Broader reliability parameterizations, unsupported protocol variants and supporting-producer combinations remain in the full-suite inventory. See [VALIDATION.md](VALIDATION.md) for precise outcomes and evidence.

All 114 configured matrix entries have now executed against Kafka 4.1.1 and the pinned aiokafka revision. Of these, 110 have at least one passing result under their normal settings. The four combinations without a pass pair either workload producer with an aiokafka consumer in the rolling-broker or two-conflict stable-fencing scenario. The one-conflict stable-fencing scenario passed on reruns after an initial failure. Further reliability coverage can extend other applicable cases from the full-suite inventory.

## Milestone 5 – specialized coverage

**Transaction step 1 – read-committed consumption.** Configure one ordered `TransactionsTest.test_transactions` case with isolated KRaft, classic consumer groups, transaction protocol v1, clean broker bounces and group-ID-based transactional offset commits. The upstream workload seeds 33,333 messages in a single input partition. Its Java transactional copier uses random aborts while copying to a single output partition. Two independent consumers read the output with `read_committed`, one during the copy and one after completion. The original assertions check equality, order and absence of duplicate messages in both streams.

The runner supports the existing two producer implementations for seeding and the two console consumer implementations, with Java as the transactional copier. The inventory accounts for the copier as a distinct role. The runner captures both console streams, confirms their record counts and verifies three actual broker restarts, copier completion and successful commit and abort responses.

**Status:** step 1 implemented. All four seed-producer and verifying-consumer combinations passed with the Java copier. See [VALIDATION.md](VALIDATION.md) for the results and their coverage limits.

**Transaction step 2 – transactional copier.** Implement the `TransactionalMessageCopier` contract for assigned-partition copying with native aiokafka transactions, random aborts, and transactional offset commits using a group ID. Validate the original ordered case and extend it to copier crashes, hard broker bounces and multiple partitions. Group-metadata-based transactional offset commits and newer transaction protocol variants require separate capability assessment.

**Status:** the aiokafka copier adapter and runner integration for the original ordered case are implemented. All four aiokafka-copier combinations passed against real brokers.

**Transaction step 3 – process and broker failures.** Add the other three ordered parameterizations of the same upstream test: clean copier bounces, hard copier bounces and hard broker bounces. Use the same transactional ID and assigned partition on each copier restart, resolve the input position from the broker after initializing the producer, and reconcile transaction evidence across process lifetimes. Confirm the original Java reference for each profile before validating aiokafka substitutions.

**Status:** the three profiles and restart evidence checks are implemented, with 146 configured combinations across 33 profiles. All 24 combinations passed, including the 21 involving aiokafka. See [VALIDATION.md](VALIDATION.md) for the results and timing limits.

**Transaction step 4 – multi-partition copying.** Configure the four remaining `check_order=False` parameterizations with isolated KRaft, classic consumer groups, transaction protocol v1 and group-ID-based transactional offset commits. Retain the original 100,000-message seed, two input partitions, three output partitions, and two independent assigned-partition copiers. Reconcile per-partition progress, process lifetimes, commits and final offsets independently, and check total delivery to both verifying consumers with the original equality and duplicate assertions. Validate each Java reference before the seven aiokafka substitutions for each case.

**Status:** all 32 combinations passed against real brokers, including the four Java references and 28 involving aiokafka. Both copiers were active during the first broker shutdown but finished before the second. Each copier restarted two or three times in the copier-bounce runs. The full inventory has 178 configured combinations across 37 profiles. See [VALIDATION.md](VALIDATION.md) for the results and timing limits.

**Transaction step 5 – group-metadata API and transaction protocol v2.** Configure the 24 remaining isolated-KRaft, classic-group cases of `TransactionsTest.test_transactions` with `use_group_metadata=True`, `use_transactions_v2=True`, or both. Preserve Java as the copier for these cases, while substituting the aiokafka seed producer and read-committed consumers independently. Require evidence of the original group-metadata CLI option and actual transaction protocol used by each Java copier. Validate the 24 Java references before the 72 combinations involving aiokafka.

**Status:** all 96 combinations passed, including 24 Java references and 72 combinations involving aiokafka. The configured inventory has 274 combinations across 61 profiles. aiokafka group-metadata copier substitutions remain unsupported, and legacy aiokafka copier compatibility with a v2-enabled broker requires separate assessment. The remaining `TransactionsTest` parameterizations use combined KRaft or the newer consumer group protocol. Group-mode copying, mixed broker versions, broker upgrades and transactional producer benchmarks also remain in the inventory.

**Transaction step 6 – combined KRaft.** Configure all 32 classic-group `TransactionsTest.test_transactions` cases with `metadata_quorum=COMBINED_KRAFT`. The upstream test runs three brokers with one combined broker/controller. It requests nine workers, as in isolated KRaft. The broker-bounce cases restart the sole controller as part of the ordinary broker restart sequence. Preserve the existing workloads, fault injection, client capability restrictions and delivery assertions. Verify the actual process roles for every Kafka start and the fault sequence for each worker.

**Status:** all 160 combinations passed (32 Java references and 128 involving aiokafka). All 320 configured classic-group combinations of this upstream method across both KRaft topologies have passed. In each combined-KRaft broker-bounce case, the sole controller shut down or was killed while copying was active and then restarted. At the end of step 6, all 434 configured combinations had executed, with 430 passing at least once under normal settings and four unresolved milestone 4 reliability combinations. See [VALIDATION.md](VALIDATION.md) for the results, recovery evidence and fault timing.

**Transaction step 7 – KIP-848 verifying consumers.** Configure all 64 remaining `TransactionsTest.test_transactions` cases with `group_protocol=consumer` across both KRaft topologies. The pinned aiokafka client lacks KIP-848 consumer group membership, so retain Java for both read-committed verifying consumers. The group protocol parameter is passed only to those two consumers. The transactional copier uses assigned partitions as in the classic-group cases, so the existing aiokafka copier remains applicable in the 16 group-ID transaction-v1 cases. The seed producer is independently replaceable in all 64 cases. Verify actual Java consumer group configuration and positive member epochs with stable assignments in both console logs, along with the existing fault, transaction and delivery evidence. Preserve the Java copier for group-metadata and v2 cases.

**Status:** all 160 supported combinations passed against real brokers (64 Java references, 64 aiokafka supporting-producer-only combinations and 32 aiokafka transactional-copier target combinations). The other 352 matrix entries are classified as unsupported or requiring capability review. The inventory contains 594 configured combinations across 157 profiles, including 480 combinations across all 128 parameterizations of this upstream method. Of all 594 configured combinations, 590 have passed at least once under normal settings and four milestone 4 reliability combinations remain unresolved. The remaining transaction scenarios concern group-mode copying, mixed broker versions, broker upgrades and transactional producer benchmarks. See [VALIDATION.md](VALIDATION.md) for the capability assessment and results.

**Transaction step 8 – group-mode transactional copying.** Configure all four `GroupModeTransactionsTest.test_transactions` cases. They use isolated KRaft, 100,000 seed records with nine repeating keys, nine input and output partitions and three subscribed copiers sharing a classic consumer group. Run clean and hard broker and copier bounces while two independent read-committed consumers verify the partition-specific output. Preserve Java copiers because the pinned aiokafka client lacks group-metadata-based transactional offset commits. Extend the console adapter to print actual partition IDs in the upstream format and verify real group membership, transactional offset staging, copy completion, faults, rejoins after client bounces and partition delivery.

Kafka 4.1.1 contains two defects in this scenario's assertion inputs. The producer's acknowledged-record map uses `TopicPartition` keys while the assertion loop expects integer partition IDs, and three lists used by the assertions are unbound. Apply an exact-source-hash-checked correction to those inputs in a read-only driver overlay, retaining the original checkout and every assertion. Save the corrected source, diff and hashes with each result, and validate the four Java references using the same correction before the aiokafka combinations.

**Status:** all 16 configured combinations passed against real brokers, including four Java references and 12 involving aiokafka. One initial attempt was inconclusive and passed on retry. The 16 combinations substituting aiokafka for the group-mode copier remain unsupported. The inventory has 610 configured combinations across 161 profiles, all executed, with 606 passing at least once under normal settings and four unresolved milestone 4 combinations. Mixed broker versions, broker upgrades and transactional producer benchmarks remain future transaction steps. See [VALIDATION.md](VALIDATION.md) for the correction and execution plan.

**Transaction step 9 – mixed broker versions.** Configure all eight `TransactionsMixedVersionsTest.test_transactions_mixed_versions` parameterizations using one Kafka 4.1.1 broker, two brokers and an isolated controller from the specified older release, and the original 1,000-record transactional workload. Use the same historical Scala binary distributions as the upstream system-test Dockerfile, verified against Apache's published SHA-512 checksums and cached independently. Keep the latest Java copier because the test requests group-metadata-based transactional offset commits. Substitute the seed producer and both classic read-committed verifying consumers independently. Require evidence of the actual broker and controller versions, the input and output partitions led by the current broker, the transaction-state partitions led by an older broker, the actual transaction coordinator and transaction outcomes. This scenario uses a static mixed-version cluster and has no induced restarts.

**Status:** all 32 configured combinations passed against real brokers, including eight Java references and 24 combinations involving aiokafka. The 32 aiokafka copier substitutions remain unsupported. At the end of step 9, all 642 configured combinations across 169 profiles had executed, with 638 passing at least once and four unresolved milestone 4 reliability combinations. See [VALIDATION.md](VALIDATION.md) for the matrix and results.

**Transaction step 10 – rolling broker upgrades.** Configure all eight `TransactionsUpgradeTest.test_transactions_upgrade` parameterizations. Each starts three brokers and an isolated controller on the selected historical release, seeds 4,500 records, then runs the upstream Java group-metadata copier and concurrent read-committed consumer. Upgrade the controller and each broker individually to Kafka 4.1.1, raise `metadata.version` to `4.1-IV1` and `transaction.version` to 2, and restart all three brokers again as prescribed upstream. Retain the original ISR waits and record-set equality and duplicate assertions. Verify the actual old and new process versions, both restart rounds, feature commands and finalized levels, copier and concurrent consumer activity during the first outage, both consumer streams, and transaction outcomes. Keep the Java copier and substitute the seed producer and both verifying consumers independently. Report the observed copier protocol and completion relative to the feature upgrade, since copying can finish during the binary roll.

**Status:** implemented, awaiting real-broker validation. All eight exact upstream cases match the existing CLI-verified inventory. There are 32 additional configured combinations, comprising eight Java references and 24 involving aiokafka, and 32 unsupported aiokafka copier substitutions. The full inventory has 674 configured combinations across 177 profiles, with the previous 642 combinations already executed. See [VALIDATION.md](VALIDATION.md) for the execution plan. Transactional producer benchmarks remain a future step.

## Coverage accounting

The inventory records applicability and execution readiness separately from the outcomes of real test runs. The eventual execution accounting uses explicit outcomes: pass (aiokafka exercised and assertions satisfied), failure, unsupported capability, unaffected by aiokafka, infrastructure failure, and inconclusive. Record the reason and the client roles for any test that cannot provide independent evidence about aiokafka. Track upstream changes and report additions and changes to applicability. A mock-based diagnostic may help isolate a defect, but real-broker execution is the acceptance evidence for the system-test lab.
