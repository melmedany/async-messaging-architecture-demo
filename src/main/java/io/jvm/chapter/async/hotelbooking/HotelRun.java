package io.jvm.chapter.async.hotelbooking;

import io.jvm.chapter.async.common.model.BookingTask;
import io.jvm.chapter.async.common.model.TaskType;

import java.util.HashSet;
import java.util.Set;

/** Broker-independent helpers of the hotel criteria: sizes, expected ids and a sleep that keeps interruption. */
final class HotelRun {

    static final String SERVICE = "hotel";
    static final String USE_CASE = "hotel";
    /** How long the stopped worker holds its unacknowledged task before it is stopped. */
    static final long HOLD_MS = 2_000;
    /** How long a late joiner gets to read after it is ready. */
    static final long LATE_WINDOW_MS = 2_000;

    private HotelRun() {
    }

    /** Number of bookings for a task count; every booking has one task of each type. */
    static int bookings(int tasks) {
        return Math.max(1, tasks / TaskType.values().length);
    }

    static Set<String> expectedIds(int bookings, TaskType type) {
        Set<String> ids = new HashSet<>();
        for (int id = 1; id <= bookings; id++) {
            ids.add(new BookingTask(id, type).eventId());
        }
        return ids;
    }

    static Set<String> expectedIds(int bookings) {
        Set<String> ids = new HashSet<>();
        BookingTask.allFor(bookings).forEach(t -> ids.add(t.eventId()));
        return ids;
    }

    /** The booking whose payment task the stopped worker holds. */
    static int victimBooking(int bookings) {
        return Math.min(4, bookings);
    }

    static void pause(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted", e);
        }
    }
}
