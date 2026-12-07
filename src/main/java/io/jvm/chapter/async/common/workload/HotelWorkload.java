package io.jvm.chapter.async.common.workload;

import io.jvm.chapter.async.common.model.BookingTask;
import io.jvm.chapter.async.common.model.TaskType;

/**
 * Hotel booking workload shared by both brokers: identical sizes, delays and failure rule.
 *
 * @param bookings         number of bookings; each has three tasks
 * @param workers          competing workers
 * @param delayMs          simulated business work per task
 * @param payloadBytes     payload size of each message
 * @param failEvery        the payment of every n-th booking fails once
 * @param interruptBooking the worker that first receives this booking's payment task is interrupted while holding it
 */
public record HotelWorkload(int bookings, int workers, int delayMs, int payloadBytes, int failEvery,
                            int interruptBooking) {

    public static HotelWorkload defaults() {
        return new HotelWorkload(30, 3, 120, 256, 10, 7);
    }

    public HotelWorkload withBookings(int newBookings) {
        return new HotelWorkload(newBookings, workers, delayMs, payloadBytes, failEvery, interruptBooking);
    }

    public int tasks() {
        return bookings * TaskType.values().length;
    }

    /** True for the first attempt of every {@code failEvery}-th booking's payment. */
    public boolean failsOnFirstAttempt(BookingTask task) {
        return task.type() == TaskType.PROCESS_PAYMENT && task.bookingId() % failEvery == 0;
    }

    /** Number of failed attempts the failure rule produces, one per failing booking. */
    public int expectedFailures() {
        return bookings / failEvery;
    }

    public boolean isInterruptionTask(BookingTask task) {
        return task.type() == TaskType.PROCESS_PAYMENT && task.bookingId() == interruptBooking;
    }
}
