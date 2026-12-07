# Agent notes

Authoritative spec: `build-v3.md`, with the Git strategy changed to one branch per use case (`build-v2.md` and `build.md` are older versions).

## Build and run

- Java 25 and Maven 3.9+ (no wrapper). Docker with Compose for the brokers.
- Infrastructure: `docker compose up -d --wait`.
- Unit tests (no brokers): `mvn test`. Integration tests are tagged `integration` and run with `mvn test -Pintegration`.
- Scenario: `mvn spring-boot:run -Dspring-boot.run.arguments="--scenario=hotel --broker=both"`.

## Rules

- Branches: `main`, `hotel-booking`, `ride-sharing`. `main` holds everything shared. The feature branches only add files
  (their `hotelbooking` or `ridesharing` package, one integration test, one branch-local notes file) and never edit `main` files.
  Never merge the feature branches into each other or into `main`.
- Branch-specific notes go into new branch-local files (for example `docs/worklog-hotel.md`), not into `WORKLOG.md`.
- No broker abstraction or interface; each scenario calls raw Spring AMQP or Spring Kafka. Envelope travels as a JSON string.
- Keep it minimal: no scaling runs, repetitions, Micrometer, actuator, recorded fallback or Kafka UI.
- Results go to the Git-ignored `results/results.jsonl`; never fabricate numbers.
- Commit after each verified plan step. Commit messages: one short imperative line, no body, no explanations, no tool or agent names.
