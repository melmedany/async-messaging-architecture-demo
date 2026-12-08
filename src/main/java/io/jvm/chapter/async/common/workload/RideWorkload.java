package io.jvm.chapter.async.common.workload;

/**
 * Ride sharing sizes shared by both brokers, one count per criterion.
 *
 * @param routingEvents     events of three types; services subscribe to different subsets
 * @param retentionEvents   events handled before a late-joining service joins
 * @param consumptionEvents events of the run in which Analytics is stopped part-way
 * @param stopAtPercent     Analytics is stopped once this share of the consumption events has been published
 * @param publishIntervalMs pause between two published events in the consumption criterion
 * @param throughputEvents  burst size of the throughput criterion (no work delay)
 * @param scalingEvents     events Analytics handles with 1 and with {@code services} instances
 * @param scalingDelayMs    simulated work per event in the scaling criterion
 * @param services          independent services, and Analytics instances in the scaling criterion
 * @param payloadBytes      payload size of each message
 */
public record RideWorkload(int routingEvents, int retentionEvents, int consumptionEvents, int stopAtPercent,
                           int publishIntervalMs, int throughputEvents, int scalingEvents, int scalingDelayMs,
                           int services, int payloadBytes) {

    public static RideWorkload defaults() {
        return new RideWorkload(90, 90, 150, 30, 10, 1000, 600, 5, 3, 256);
    }

    /** Number of events published before Analytics is stopped. */
    public int stopAfterEvents(int events) {
        return Math.max(1, events * stopAtPercent / 100);
    }
}
