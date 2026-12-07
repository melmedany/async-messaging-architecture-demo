package io.jvm.chapter.async.common.model;

/** One ride event; event types cycle through the five types by sequence number. */
public record RideEvent(int sequence, EventType type) {

    public static RideEvent of(int sequence) {
        EventType[] types = EventType.values();
        return new RideEvent(sequence, types[sequence % types.length]);
    }

    public String eventId() {
        return "ride-" + sequence;
    }

    public Envelope toEnvelope(String scenarioId, int payloadBytes) {
        return Envelope.create(scenarioId, eventId(), type.name(), payloadBytes);
    }
}
