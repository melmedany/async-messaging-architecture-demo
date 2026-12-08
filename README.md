# RabbitMQ vs Kafka: a 15-minute demo

The same two use cases run on RabbitMQ and on Kafka and are compared on five criteria. Every criterion runs the same test
with the same workload on both brokers, and the dashboard shows the results side by side.

- **Hotel Booking** (tasks): three competing workers; each task must be done once. RabbitMQ is the natural fit.
- **Ride Sharing** (events): three independent services (Ride Matching, Analytics, Monitoring) that each read the event
  stream. Kafka is the natural fit.

## Comparison criteria

| Criterion           | Hotel Booking test                                          | Ride Sharing test                                            | Chart measures                                          |
|---------------------|-------------------------------------------------------------|--------------------------------------------------------------|---------------------------------------------------------|
| Routing flexibility | 90 tasks of 3 types; each handler needs only its own type   | 90 events of 3 types; services need different subsets        | messages: needed, received, discarded                   |
| Message retention   | A late consumer joins after all tasks are acknowledged      | A late service joins after all events are handled            | messages: processed, readable by late joiner            |
| Consumption model   | A worker is stopped holding an unacknowledged task          | Analytics is stopped at 30% and catches up                   | ms: recovery or catch-up, total duration                |
| Throughput behavior | Burst of 600 tasks, 10 ms work each, 3 workers              | Burst of 1000 events, no work delay, 3 services              | ms: duration, average latency, p95 latency              |
| Scaling             | The same 600 tasks with 1 worker, then 3 workers            | 600 events to Analytics with 1 instance, then 3 instances    | ms: 1 worker or instance, 3 workers or instances        |

Functional outcomes (counts, checks) are the same on every run. Timings vary slightly from run to run.

## Branches

| Branch          | Adds                                                                                              |
|-----------------|---------------------------------------------------------------------------------------------------|
| `main`          | Shared baseline: criteria, models, workloads, metrics, results store, runner, dashboard, Compose. |
| `hotel-booking` | The five hotel criteria on RabbitMQ and Kafka (10 scenario classes), only new files.              |
| `ride-sharing`  | The five ride criteria on RabbitMQ and Kafka (10 scenario classes), only new files.               |

Rules:

- The feature branches only add files and never edit files from `main`. They are never merged into each other or into
  `main`.
- Each scenario calls raw Spring AMQP or Spring Kafka directly. There is no broker interface.
- Results go to the Git-ignored `results/results.jsonl`, one line per run, so runs from both branches stay side by side.
- Commits are one short imperative line.

## Prerequisites

Java 25 and Docker with Compose. Maven is provided by the wrapper (`./mvnw`).

```
docker compose up -d --wait
./mvnw test
```

Dashboard: http://localhost:8080. RabbitMQ Management UI: http://localhost:15672 (guest / guest).

## Run

On a feature branch:

```
./mvnw spring-boot:run -Dspring-boot.run.arguments="--scenario=hotel"
```

| Option        | Values                                                            | Default             |
|---------------|-------------------------------------------------------------------|---------------------|
| `--scenario`  | `hotel`, `ride`, `all`                                            | none (nothing runs) |
| `--broker`    | `rabbitmq`, `kafka`, `both`                                       | `both`              |
| `--criterion` | `routing`, `retention`, `consumption`, `throughput`, `scaling`, `all` | `all`           |
| `--messages`  | number of tasks or events, overrides the workload size            | from the workload   |

The app keeps serving the dashboard after the run; stop it with Ctrl-C before switching branches. A scenario that is not
on the current branch gives a clear "not present on this branch" message. Each scenario times out after 60 seconds.

Integration tests need the Compose brokers and run on the feature branches only:

```
./mvnw test -Pintegration
```

Do not run two runs at the same time; the scenarios use their own named queues and topics.

## Reading the dashboard

The page has two sections, Hotel Booking and Ride Sharing. Each has five collapsible criteria. Open one to see:

- **Criterion:** what is compared.
- **Test scenario:** what was tested, identically on both brokers.
- **Results:** a status line per broker (`passed`, `failed: <check name>` or `not run yet`) and two bar charts, RabbitMQ and
  Kafka, with the same measures and the same scale. The measured values are printed under each chart.
- **Conclusion:** which broker is the better fit and why.
- **Alternative:** what the other broker needs to match it, and what that costs.

The conclusion and alternative text is fixed. Only the bars and the status lines come from the run data. A criterion shows
`not run yet` until that branch has been run on this machine.

## 15-minute run order

| Minutes | Slot          | Branch          | What you do                                                                                          |
|---------|---------------|-----------------|------------------------------------------------------------------------------------------------------|
| 0-2     | Intro, setup  | `main`          | State the question, start Compose and the app, open the dashboard.                                   |
| 2-7     | Hotel Booking | `hotel-booking` | `git switch hotel-booking`, run `--scenario=hotel`, open each of the five criteria and read it.      |
| 7-8     | Switch        | `ride-sharing`  | Ctrl-C, `git switch ride-sharing`; the branches are isolated, so each one only adds its own files.   |
| 8-13    | Ride Sharing  | `ride-sharing`  | Run `--scenario=ride`, open each of the five criteria and read it.                                   |
| 13-15   | Wrap-up       | any             | RabbitMQ for tasks and routing, Kafka for retained event streams and replay; name what each needs.   |

Each criterion runs in roughly 20 seconds or less on both brokers, so a whole use case fits in about five minutes.

## Limitations

- Stopping a worker or a service stops its listener container while it holds a message. This is a consumer interruption,
  not a JVM crash.
- Delivery is at least once on both brokers. Duplicates are reported, never hidden, and the checks assert unique business
  outcomes.
- This is a small single-machine demo, not a benchmark: one run per criterion, no repetitions or sweeps.
