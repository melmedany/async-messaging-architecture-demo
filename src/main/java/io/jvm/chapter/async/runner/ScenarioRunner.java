package io.jvm.chapter.async.runner;

import io.jvm.chapter.async.common.metrics.RunCollector;
import io.jvm.chapter.async.common.model.Broker;
import io.jvm.chapter.async.common.model.Check;
import io.jvm.chapter.async.common.model.Criteria;
import io.jvm.chapter.async.common.model.RunContext;
import io.jvm.chapter.async.common.model.Scenario;
import io.jvm.chapter.async.common.narration.Narrator;
import io.jvm.chapter.async.common.reporting.ResultRecord;
import io.jvm.chapter.async.common.reporting.ResultStore;
import org.jspecify.annotations.NonNull;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Runs the scenarios selected with {@code --scenario=hotel|ride|all}, {@code --broker=rabbitmq|kafka|both},
 * {@code --criterion=routing|retention|consumption|throughput|scaling|all} and {@code --messages=N}, one after another,
 * each with a hard timeout. Every run is appended to the results file.
 * The web server keeps running afterwards so the dashboard stays available.
 */
@Component
public class ScenarioRunner implements ApplicationRunner {

    private final List<Scenario> scenarios;
    private final ResultStore store;
    private final Duration timeout;

    public ScenarioRunner(ObjectProvider<Scenario> scenarios, ResultStore store,
                          @Value("${demo.timeout:60s}") Duration timeout) {
        this.scenarios = scenarios.orderedStream().toList();
        this.store = store;
        this.timeout = timeout;
    }

    @Override
    public void run(@NonNull ApplicationArguments args) {
        if (scenarios.isEmpty()) {
            System.out.println("No scenarios on this branch. Switch to hotel-booking or ride-sharing.");
            return;
        }
        if (!args.containsOption("scenario")) {
            System.out.println("Nothing to run. Use --scenario=hotel|ride|all and optionally --broker=rabbitmq|kafka|both "
                    + "and --criterion=" + String.join("|", Criteria.ids()) + "|all.");
            return;
        }
        try {
            Integer messages = args.containsOption("messages")
                    ? Integer.valueOf(args.getOptionValues("messages").get(0)) : null;
            List<ResultRecord> records = run(first(args, "scenario", "all"), first(args, "broker", Broker.BOTH),
                    first(args, "criterion", "all"), messages);
            records.forEach(r -> System.out.println(r.status() + "  " + r.useCase() + " on " + r.broker()));
        } catch (NumberFormatException e) {
            System.out.println("Error: --messages must be a number");
        } catch (RunnerException e) {
            System.out.println("Error: " + e.getMessage());
        }
    }

    private static String first(ApplicationArguments args, String name, String fallback) {
        List<String> values = args.getOptionValues(name);
        return values == null || values.isEmpty() ? fallback : values.get(0).toLowerCase(Locale.ROOT);
    }

    /** Runs the matching scenarios and returns their stored results. */
    public List<ResultRecord> run(String useCase, String broker, String criterion, Integer messages) {
        if (!List.of("hotel", "ride", "all").contains(useCase)) {
            throw new RunnerException("unknown scenario '" + useCase + "', use hotel, ride or all");
        }
        if (!List.of(Broker.RABBITMQ, Broker.KAFKA, Broker.BOTH).contains(broker)) {
            throw new RunnerException("unknown broker '" + broker + "', use rabbitmq, kafka or both");
        }
        if (!criterion.equals("all") && Criteria.find(criterion).isEmpty()) {
            throw new RunnerException("unknown criterion '" + criterion + "', use "
                    + String.join(", ", Criteria.ids()) + " or all");
        }
        List<Scenario> selected = scenarios.stream()
                .filter(s -> useCase.equals("all") || s.useCase().equals(useCase))
                .filter(s -> broker.equals(Broker.BOTH) || s.broker().equals(broker))
                .filter(s -> criterion.equals("all") || s.id().equals(criterion))
                .sorted(Comparator.comparing(Scenario::useCase)
                        .thenComparingInt(ScenarioRunner::criterionOrder)
                        .thenComparingInt(ScenarioRunner::brokerOrder))
                .toList();
        if (selected.isEmpty()) {
            throw new RunnerException(useCase + "/" + criterion + " on " + broker
                    + " is not present on this branch (available: "
                    + scenarios.stream().map(s -> s.useCase() + "/" + s.id() + "/" + s.broker()).sorted().toList() + ")");
        }
        List<ResultRecord> records = new ArrayList<>();
        for (Scenario scenario : selected) {
            records.add(execute(scenario, messages));
        }
        return records;
    }

    private static int criterionOrder(Scenario s) {
        return Criteria.ids().indexOf(s.id());
    }

    private static int brokerOrder(Scenario s) {
        return s.broker().equals(Broker.RABBITMQ) ? 0 : 1;
    }

    private ResultRecord execute(Scenario scenario, Integer messages) {
        RunCollector collector = new RunCollector();
        Narrator narrator = new Narrator();
        RunContext ctx = new RunContext(messages, collector, narrator);
        narrator.say("=== " + scenario.useCase() + " / " + scenario.id() + " on " + scenario.broker() + " ===");
        List<Check> checks = new ArrayList<>();
        ExecutorService executor = Executors.newSingleThreadExecutor(r -> new Thread(r, "scenario"));
        Future<List<Check>> future = executor.submit(() -> scenario.run(ctx));
        try {
            checks.addAll(future.get(timeout.toMillis(), TimeUnit.MILLISECONDS));
            checks.add(measuresCheck(scenario, collector));
        } catch (TimeoutException e) {
            future.cancel(true);
            checks.add(Check.of("finished in time", false, "no result after " + timeout.toSeconds() + " s"));
        } catch (ExecutionException e) {
            checks.add(Check.of("run completed", false, rootMessage(e.getCause())));
        } catch (InterruptedException e) {
            future.cancel(true);
            Thread.currentThread().interrupt();
            checks.add(Check.of("run completed", false, "interrupted"));
        } finally {
            executor.shutdownNow();
        }
        boolean passed = checks.stream().allMatch(Check::passed);
        checks.stream().filter(c -> !c.passed()).forEach(c -> narrator.say("FAILED check: " + c.name() + " (" + c.detail() + ")"));
        ResultRecord record = new ResultRecord(UUID.randomUUID().toString(), Instant.now().toString(),
                scenario.broker(), scenario.useCase(), scenario.id(), passed ? ResultRecord.PASSED : ResultRecord.FAILED,
                checks, ctx.config(), collector.snapshot());
        store.append(record);
        narrator.say(record.status());
        return record;
    }

    /** Both brokers must report exactly the measures of the criterion, so the dashboard can compare them. */
    private static Check measuresCheck(Scenario scenario, RunCollector collector) {
        List<String> expected = Criteria.find(scenario.id()).map(Criteria.Criterion::measures).orElse(null);
        if (expected == null) {
            return Check.of("known criterion", false, "'" + scenario.id() + "' is not one of " + Criteria.ids());
        }
        List<String> actual = new ArrayList<>(collector.measures().keySet());
        boolean same = actual.size() == expected.size() && new HashSet<>(actual).containsAll(expected);
        return Check.of("reports the criterion measures", same, "expected " + expected + ", actual " + actual);
    }

    private static String rootMessage(Throwable t) {
        Throwable root = t;
        while (root.getCause() != null && root.getCause() != root) {
            root = root.getCause();
        }
        String message = root.getMessage() == null ? root.getClass().getSimpleName() : root.getMessage();
        return root instanceof java.net.ConnectException || message.contains("Connection refused")
                ? "broker not reachable (is docker compose up?): " + message : message;
    }
}
