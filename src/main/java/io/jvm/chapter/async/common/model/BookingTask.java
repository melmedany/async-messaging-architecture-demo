package io.jvm.chapter.async.common.model;

import java.util.ArrayList;
import java.util.List;

/** One task of a booking. Its event id is unique per booking and task type. */
public record BookingTask(int bookingId, TaskType type) {

    public String eventId() {
        return "booking-" + bookingId + "-" + type;
    }

    public Envelope toEnvelope(String scenarioId, int payloadBytes) {
        return Envelope.create(scenarioId, eventId(), type.name(), payloadBytes);
    }

    /** All tasks of bookings 1..bookings, in booking order. */
    public static List<BookingTask> allFor(int bookings) {
        List<BookingTask> tasks = new ArrayList<>();
        for (int id = 1; id <= bookings; id++) {
            for (TaskType type : TaskType.values()) {
                tasks.add(new BookingTask(id, type));
            }
        }
        return tasks;
    }

    /** Parses the task back from its envelope (event id {@code booking-<id>-<TYPE>}). */
    public static BookingTask from(Envelope envelope) {
        int bookingId = Integer.parseInt(envelope.eventId().split("-")[1]);
        return new BookingTask(bookingId, TaskType.valueOf(envelope.eventType()));
    }
}
