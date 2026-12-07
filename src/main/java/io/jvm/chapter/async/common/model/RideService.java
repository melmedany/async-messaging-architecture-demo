package io.jvm.chapter.async.common.model;

/** The three independent consumers of the event stream. */
public enum RideService {
    MATCHING("matching", "Ride Matching"),
    ANALYTICS("analytics", "Analytics"),
    MONITORING("monitoring", "Monitoring");

    private final String id;
    private final String label;

    RideService(String id, String label) {
        this.id = id;
        this.label = label;
    }

    /** Collector service key, RabbitMQ queue suffix and Kafka consumer group suffix. */
    public String id() {
        return id;
    }

    public String label() {
        return label;
    }
}
