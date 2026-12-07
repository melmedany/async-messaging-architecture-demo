package io.jvm.chapter.async.common.workload;

/**
 * Ride sharing workload shared by both brokers.
 *
 * @param events            number of events published
 * @param publishIntervalMs pause between two published events
 * @param delayMs           simulated work per event in each service
 * @param payloadBytes      payload size of each message
 * @param stopAtPercent     Analytics is stopped once this share of the events has been published
 * @param replayCount       number of historical events replayed where the broker supports it (Kafka)
 */
public record RideWorkload(int events, int publishIntervalMs, int delayMs, int payloadBytes, int stopAtPercent,
                           int replayCount) {

    public static RideWorkload defaults() {
        return new RideWorkload(300, 10, 5, 256, 30, 20);
    }

    public RideWorkload withEvents(int newEvents) {
        return new RideWorkload(newEvents, publishIntervalMs, delayMs, payloadBytes, stopAtPercent,
                Math.min(replayCount, newEvents));
    }

    /** Number of events published before Analytics is stopped. */
    public int stopAfterEvents() {
        return Math.max(1, events * stopAtPercent / 100);
    }
}
