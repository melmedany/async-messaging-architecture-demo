package io.jvm.chapter.async.ridesharing;

import io.jvm.chapter.async.common.model.EventType;
import io.jvm.chapter.async.common.model.RideEvent;
import io.jvm.chapter.async.common.model.RideService;

import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/** Broker-independent helpers of the ride criteria: which service needs which events, expected ids, small waits. */
final class RideRun {

    static final String USE_CASE = "ride";
    /** How long a late joiner gets to read after it is ready. */
    static final long LATE_WINDOW_MS = 2_000;

    private RideRun() {
    }

    /** Ride Matching needs requested events, Analytics all of them, Monitoring started and completed events. */
    static Set<EventType> needs(RideService service) {
        return switch (service) {
            case MATCHING -> EnumSet.of(EventType.RIDE_REQUESTED);
            case ANALYTICS -> EnumSet.allOf(EventType.class);
            case MONITORING -> EnumSet.of(EventType.RIDE_STARTED, EventType.RIDE_COMPLETED);
        };
    }

    static List<RideEvent> events(int count) {
        return IntStream.range(0, count).mapToObj(RideEvent::of).toList();
    }

    static Set<String> expectedIds(int count, RideService service) {
        Set<EventType> needed = needs(service);
        return events(count).stream().filter(e -> needed.contains(e.type())).map(RideEvent::eventId)
                .collect(Collectors.toSet());
    }

    static Set<String> allIds(int count) {
        return events(count).stream().map(RideEvent::eventId).collect(Collectors.toSet());
    }

    /** RabbitMQ routing key of an event type, for example {@code ride.requested}. */
    static String routingKey(EventType type) {
        return type.name().toLowerCase().replace('_', '.');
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
