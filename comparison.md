# How to read the dashboard

You have the dashboard ("RabbitMQ vs Kafka") open and know nothing about this project. This page explains what you see.

## What you are looking at

Two small jobs are run on two message brokers. A broker is a middleman that holds messages until a program is ready to handle them. The jobs are the same on both, with the same sizes, delays and failure rules. So the page compares the brokers, not the code. **RabbitMQ is orange. Kafka is blue.**

## Page layout

- **Header:** an `updated` time shows the page is polling. `waiting for results…` means no data yet. `no connection` means the app is not running.
- **Two sections:** "Hotel booking: tasks" and "Ride sharing: events". Each has a one-line message, a `What to notice` line, two cards (RabbitMQ, Kafka) and four charts.

## Reading a card

The badge says how the run went:

- `PASSED`: every check held (nothing lost, failures followed the rule).
- `FAILED`: a check did not hold. It is listed under the values.
- `not run yet`: that broker was not run on this machine. Cards stay like this on a fresh checkout until both branches have been run.

| Value | Meaning | Better |
|---|---|---|
| published | Messages sent in. | info |
| processed | Messages handled. Ride counts each of the 3 services, so 300 events show 900. | info |
| failed attempts | Handling attempts that failed on purpose and were retried. | info |
| duplicates | Messages handled twice. | lower |
| replayed | Old events deliberately read again. | info |
| duration ms | Time until the last message was handled. | lower |
| avg latency ms | Average wait from sending to handling. | lower |
| p95 latency ms | 95 of 100 messages were faster than this. | lower |
| max latency ms | The slowest message. | lower |
| recovery ms | Time to get back to normal after an interruption. | lower |
| max depth | The longest backlog seen (messages waiting). | lower |

## Reading the charts

Each section has the same four charts, orange and blue as above.

- **Duration and processed (ms):** a shorter bar means that broker finished sooner.
- **Latency: average, p95, max (ms):** shorter bars mean messages waited less. Max is the worst case.
- **Recovery after worker interruption (ms)** (hotel) or **Analytics catch-up time (ms)** (ride): shorter means back to normal sooner.
- **Queue depth / consumer lag:** a line of the backlog over time. A hump that falls back to zero means the backlog was worked off.

## Reading each use case

**Hotel booking** (tasks, several competing workers; each task must be done once):
- A worker is stopped while holding a task, and the task is handed to another worker.
- Expect `failed attempts` above 0 and `duplicates` of about 1: that is the price of "at least once", not a bug.
- Compare `duration ms` and `recovery ms`.

**Ride sharing** (events; three services each need every event):
- Analytics is paused and catches up later while the others carry on. Look for its hump in the depth chart.
- `replayed` is 20 on Kafka and 0 on RabbitMQ. Kafka keeps history, so it can replay. RabbitMQ does not do that natively.

## Example: one run, not a result to quote

Hotel booking, one local run:

| Broker | published | processed | failed attempts | duplicates | duration ms | recovery ms |
|---|---|---|---|---|---|---|
| RabbitMQ | 90 | 90 | 3 | 1 | 5644 | 1210 |
| Kafka | 90 | 90 | 3 | 1 | 11206 | 2440 |

Your numbers will differ. Treat this only as a way to practise reading a card.

## Read it fairly

- This is a small demo, one run per card. It is not a benchmark.
- Stopping a consumer simulates an interruption, not a crash.
- Kafka is slower in the hotel run because tasks with the same key land on one partition, which skews the work, and a retry blocks its partition.
- Each card shows the latest run for that broker, so cards from different runs can sit side by side.

## Takeaway

- RabbitMQ fits tasks that must be done once by any free worker.
- Kafka fits events that many services read independently and may need to replay.
- Both can do the other job, with more work.
