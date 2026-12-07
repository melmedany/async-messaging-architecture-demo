# Worklog

## Shared baseline (main)

- Maven 3.9.11 is installed under `~/.local/apache-maven-3.9.11` (not on the PATH).
- Boot 4.0.10, Java 25, `spring-boot-starter-webmvc`, `-amqp`, `-kafka`, Chart.js WebJar 4.5.1, Jackson 3 (`tools.jackson`).
- Compose: `rabbitmq:4.1.8-management` and `apache/kafka:4.1.2` (KRaft); both healthy with `docker compose up -d --wait`.
- Shared code: envelope, workloads, `RunCollector` (exact p95, duplicate and replay accounting, fixed metric keys), narrator,
  JSONL store, runner (`--scenario`, `--broker`, `--messages`, 60 s timeout), `/api/results`, static dashboard.
- Unit tests cover these without brokers.

## Decisions

- The v2 tree (broker interfaces, scaling, recorded results, Micrometer, Kafka UI) was removed in favour of the minimal v3 demo.
- Git strategy is one branch per use case; both brokers run in the one Compose file and `--broker` selects the broker.
