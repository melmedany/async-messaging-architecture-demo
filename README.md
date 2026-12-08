# Async Messaging Architecture Comparison

Two use cases, each run on both brokers with the same sizes, delays and failure rules:

- **Hotel booking** (tasks): three tasks per booking, several competing workers. RabbitMQ is the natural fit.
- **Ride sharing** (events): five event types, three independent services that must each see every event. Kafka is the
  natural fit.

Each scenario finishes in about 15 seconds, prints a few narrated lines and appends one JSON line to
`results/results.jsonl`.
A dashboard shows both use cases with RabbitMQ and Kafka side by side.

## Branches

| Branch          | Adds                                                                                                                |
|-----------------|---------------------------------------------------------------------------------------------------------------------|
| `main`          | Shared baseline: models, workloads, metrics, results store, runner, dashboard, Compose. Runs, but has no scenarios. |
| `hotel-booking` | `RabbitHotelScenario` and `KafkaHotelScenario`, only new files.                                                     |
| `ride-sharing`  | `RabbitRideScenario` and `KafkaRideScenario`, only new files.                                                       |

The two feature branches start from the same `main` commit and are never merged into each other.
`results/results.jsonl` is Git-ignored, so runs from every branch and broker stay side by side when you switch branches.

## Pre-requisites

Needs Java 25, Maven 3.9+ (no wrapper) and Docker with Compose.

```
docker compose up -d
mvn -q test
```

Then run each branch once so the dashboard is already filled (see the commands below).
Dashboard: http://localhost:8080. RabbitMQ Management UI: http://localhost:15672 (guest / guest).

## Run

```
mvn spring-boot:run -Dspring-boot.run.arguments="--scenario=hotel --broker=rabbitmq"
```

| Option       | Values                       | Default             |
|--------------|------------------------------|---------------------|
| `--scenario` | `hotel`, `ride`, `all`       | none (nothing runs) |
| `--broker`   | `rabbitmq`, `kafka`, `both`  | `both`              |
| `--messages` | number of bookings or events | from the workload   |

The app keeps serving the dashboard after the run; stop it with Ctrl-C before switching branches.
A scenario that is not on the current branch gives a clear "not present on this branch" message.
Each scenario times out after 60 seconds.

## Run of show

| Minutes | Slot          | Branch          | What you do                                                                                                                                                                  |
|---------|---------------|-----------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| 0-2     | Intro         | `main`          | Two use cases, two brokers, same workload. Open the dashboard.                                                                                                               |
| 2-6     | Hotel booking | `hotel-booking` | `git switch hotel-booking`, then `mvn spring-boot:run -Dspring-boot.run.arguments="--scenario=hotel"`. Show the unacked message in the RabbitMQ UI while the worker is held. |
| 6-10    | Ride sharing  | `ride-sharing`  | Ctrl-C, `git switch ride-sharing`, then `mvn spring-boot:run -Dspring-boot.run.arguments="--scenario=ride"`. Watch Analytics stop at 30% and catch up.                       |
| 10-13   | Compare       | any             | Open http://localhost:8080 and walk through both sections.                                                                                                                   |
| 13-15   | Wrap-up       | any             | Pick the broker by the shape of the problem; Questions.                                                                                                                      |

Branch switch order: `main` -> `hotel-booking` -> `ride-sharing`.

## What each scenario shows

- **Hotel, RabbitMQ:** competing workers on three queues with manual ack. The payment of every 10th booking is requeued
  once.
  One worker holds a message unacked and is stopped; the broker redelivers it to another worker.
- **Hotel, Kafka:** one consumer group on a keyed topic with manual commit. The same failures are retried by the error
  handler,
  which blocks that partition meanwhile. The interrupted worker never commits; a rebalance redelivers its records.
- **Ride, Kafka:** three consumer groups. Analytics is stopped at 30%, restarted, resumes from its committed offset and
  then
  replays the last events by resetting its offsets. The replay is counted separately from duplicates.
- **Ride, RabbitMQ:** fan-out exchange with one queue per service. Analytics is stopped at 30%, restarted and drains its
  queue.
  There is no replay step.

## Limitations

- Interrupting a worker stops its listener container while it holds a message. This is a consumer interruption, not a
  JVM crash.
- Replay is not native in RabbitMQ classic queues, so the ride scenario on RabbitMQ has no replay and nothing is
  emulated.
- Delivery is at least once on both brokers. Duplicates are reported, never hidden, and checks assert unique business
  outcomes.
- This is a small, single-machine demo, not a throughput benchmark: one run per scenario, no warmup, no repetitions.
