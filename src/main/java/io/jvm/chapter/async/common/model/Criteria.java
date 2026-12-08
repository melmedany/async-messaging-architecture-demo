package io.jvm.chapter.async.common.model;

import java.util.List;
import java.util.Optional;

/**
 * The five comparison criteria. A scenario's {@code id()} is the criterion id, and the scenario must report exactly the
 * measures listed here, so RabbitMQ and Kafka runs always carry the same keys and the dashboard can draw them side by side.
 * Every criterion has one unit ({@code messages} or {@code ms}), so both charts share one scale.
 */
public final class Criteria {

    public static final String ROUTING = "routing";
    public static final String RETENTION = "retention";
    public static final String CONSUMPTION = "consumption";
    public static final String THROUGHPUT = "throughput";
    public static final String SCALING = "scaling";

    public static final String NEEDED = "needed";
    public static final String RECEIVED = "received";
    public static final String DISCARDED = "discarded";
    public static final String PROCESSED = "processed";
    public static final String READABLE_BY_LATE_JOINER = "readableByLateJoiner";
    public static final String RECOVERY_MS = "recoveryMs";
    public static final String TOTAL_MS = "totalMs";
    public static final String DURATION_MS = "durationMs";
    public static final String AVG_LATENCY_MS = "avgLatencyMs";
    public static final String P95_LATENCY_MS = "p95LatencyMs";
    public static final String ONE_MS = "oneMs";
    public static final String THREE_MS = "threeMs";

    public record Criterion(String id, String title, String unit, List<String> measures) {
    }

    private static final List<Criterion> ALL = List.of(
            new Criterion(ROUTING, "Routing flexibility", "messages", List.of(NEEDED, RECEIVED, DISCARDED)),
            new Criterion(RETENTION, "Message retention", "messages", List.of(PROCESSED, READABLE_BY_LATE_JOINER)),
            new Criterion(CONSUMPTION, "Consumption model", "ms", List.of(RECOVERY_MS, TOTAL_MS)),
            new Criterion(THROUGHPUT, "Throughput behavior", "ms", List.of(DURATION_MS, AVG_LATENCY_MS, P95_LATENCY_MS)),
            new Criterion(SCALING, "Scaling", "ms", List.of(ONE_MS, THREE_MS)));

    private Criteria() {
    }

    /** The criteria in dashboard order. */
    public static List<Criterion> all() {
        return ALL;
    }

    public static Optional<Criterion> find(String id) {
        return ALL.stream().filter(c -> c.id().equals(id)).findFirst();
    }

    public static List<String> ids() {
        return ALL.stream().map(Criterion::id).toList();
    }
}
