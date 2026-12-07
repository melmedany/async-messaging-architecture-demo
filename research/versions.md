# Verified versions and APIs

Checked against Maven Central metadata and resolved artifacts (the Spring documentation site was not reachable).

| Item | Value |
|------|-------|
| Spring Boot | 4.0.10 (latest 4.0.x; 4.1 and 4.2 exist but the spec asks for 4.0.x) |
| Spring Kafka / Spring AMQP | 4.0.9 / 4.0.7 (managed by the Boot BOM) |
| Kafka client / broker image | 4.1.2 / `apache/kafka:4.1.2` |
| RabbitMQ image | `rabbitmq:4.1.8-management` |
| Jackson | 3.1.8, package `tools.jackson.databind` |
| JUnit | 6.0.3 |
| Chart.js WebJar | `org.webjars.npm:chart.js:4.5.1` |

Boot 4 starter names: `spring-boot-starter-webmvc`, `-amqp`, `-kafka`.

Boot 4 auto-configuration packages: `org.springframework.boot.kafka.autoconfigure.KafkaProperties` and
`org.springframework.boot.amqp.autoconfigure.RabbitProperties`.
