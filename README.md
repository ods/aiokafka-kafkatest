# aiokafka integration testing

The goal is to integrate the complete Apache Kafka system test suite (`apache/kafka/tests`) with aiokafka, using Kafka's own scenarios and assertions as independent evidence of client correctness against real brokers.

## Project roadmap

See [PLAN.md](PLAN.md) for milestones, the version matrix and acceptance criteria. [EVALUATION.md](EVALUATION.md) records the original assessment of aiokafka's coverage gaps and production failure scenarios.

## Proof of concept

The first milestone targets Kafka's pluggable consumer interface and two upstream tests with the classic group protocol. It runs Java clients as a reference and substitutes aiokafka for the consumer in a separate run. All scenarios use real Kafka brokers and separate client processes.
