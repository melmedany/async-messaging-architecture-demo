package io.jvm.chapter.async.hotelbooking;

import io.jvm.chapter.async.common.metrics.RunCollector;
import io.jvm.chapter.async.common.model.BookingTask;
import io.jvm.chapter.async.common.model.Check;
import io.jvm.chapter.async.common.model.Criteria;
import io.jvm.chapter.async.common.model.Envelope;
import io.jvm.chapter.async.common.model.TaskType;

import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * The shared script of the consumption criterion, identical for both brokers: one worker does the business work of the
 * payment task of one booking but never acknowledges it and then acknowledges nothing more. After a hold time it is
 * stopped, and another worker must handle the task again.
 */
final class ConsumptionState {

    private final int victimBooking;
    private final RunCollector collector;
    private final Set<String> fencedWorkers = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean claimed = new AtomicBoolean();
    private final AtomicBoolean stopped = new AtomicBoolean();
    private volatile String victim;
    private volatile String victimEventId;
    private volatile long fencedAtNanos;
    private volatile long stoppedAtNanos;
    private volatile long redoneAtNanos;

    ConsumptionState(int victimBooking, RunCollector collector) {
        this.victimBooking = victimBooking;
        this.collector = collector;
    }

    /** True while the worker has been fenced and must neither work nor acknowledge. */
    boolean isFenced(String worker) {
        return fencedWorkers.contains(worker);
    }

    /**
     * Handles one delivered task after its business work. Returns true if the worker may acknowledge it, false if it
     * is the held task of the worker that is about to be stopped.
     */
    boolean handled(String worker, Envelope envelope) {
        RunCollector.Outcome outcome = collector.processed(HotelRun.SERVICE, envelope.eventId(), envelope.createdNanos());
        if (outcome == RunCollector.Outcome.DUPLICATE && envelope.eventId().equals(victimEventId)
                && redoneAtNanos == 0) {
            redoneAtNanos = System.nanoTime();
        }
        BookingTask task = BookingTask.from(envelope);
        if (task.type() == TaskType.PROCESS_PAYMENT && task.bookingId() == victimBooking
                && claimed.compareAndSet(false, true)) {
            victim = worker;
            victimEventId = envelope.eventId();
            fencedWorkers.add(worker);
            fencedAtNanos = System.nanoTime();
            return false;
        }
        return true;
    }

    String victim() {
        return victim;
    }

    boolean holdElapsed() {
        return fencedAtNanos > 0 && System.nanoTime() - fencedAtNanos >= HotelRun.HOLD_MS * 1_000_000;
    }

    /** Claims the right to stop the victim; true exactly once. */
    boolean claimStop() {
        return stopped.compareAndSet(false, true);
    }

    /** Call right after the victim's stop returned; recovery is counted from here, not from the stop request. */
    void markStopped() {
        stoppedAtNanos = System.nanoTime();
    }

    boolean recovered() {
        return stoppedAtNanos > 0 && redoneAtNanos > 0;
    }

    /** Time from the finished stop until another worker handled the held task again. */
    double recoveryMs() {
        return recovered() ? Math.max(0, (redoneAtNanos - stoppedAtNanos) / 1_000_000.0) : -1;
    }

    /** Stores the measures and returns the checks, the same for both brokers. */
    List<Check> finish(int tasks, int bookings) {
        collector.measure(Criteria.RECOVERY_MS, Math.max(0, recoveryMs()));
        collector.measure(Criteria.TOTAL_MS, collector.durationMs());
        return List.of(
                Check.of("no task lost", collector.uniqueIds(HotelRun.SERVICE).equals(HotelRun.expectedIds(bookings)),
                        collector.totalUnique() + " of " + tasks + " tasks"),
                Check.equal("held task handled twice", 1L, collector.totalDuplicates()),
                Check.of("held task recovered by another worker", recovered(),
                        "recovery " + Math.round(Math.max(0, recoveryMs())) + " ms"));
    }
}
