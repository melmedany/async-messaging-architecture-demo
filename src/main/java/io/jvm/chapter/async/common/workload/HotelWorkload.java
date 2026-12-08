package io.jvm.chapter.async.common.workload;

/**
 * Hotel booking sizes shared by both brokers, one count per criterion. Task counts are multiples of three
 * (one task of each type per booking).
 *
 * @param routingTasks     tasks of three types; each handler needs only its own type
 * @param retentionTasks   tasks processed before a late consumer joins
 * @param consumptionTasks tasks of the run in which one worker is stopped while holding a task
 * @param throughputTasks  burst size for the throughput and scaling criteria
 * @param workers          competing workers (the scaling criterion compares 1 with this number)
 * @param delayMs          simulated business work per task in the throughput and scaling criteria
 * @param payloadBytes     payload size of each message
 */
public record HotelWorkload(int routingTasks, int retentionTasks, int consumptionTasks, int throughputTasks,
                            int workers, int delayMs, int payloadBytes) {

    public static HotelWorkload defaults() {
        return new HotelWorkload(90, 90, 30, 600, 3, 10, 256);
    }
}
