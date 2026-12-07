package io.jvm.chapter.async.common.model;

import tools.jackson.databind.json.JsonMapper;

/**
 * The single message format used on both brokers. It travels as a JSON string.
 * {@code createdNanos} is a {@link System#nanoTime()} value; latency is measured inside one JVM, so there is no clock skew.
 */
public record Envelope(String eventId, String scenarioId, String eventType, long createdNanos, String payload) {

    private static final JsonMapper MAPPER = JsonMapper.builder().build();

    public static Envelope create(String scenarioId, String eventId, String eventType, int payloadBytes) {
        return new Envelope(eventId, scenarioId, eventType, System.nanoTime(), "x".repeat(Math.max(0, payloadBytes)));
    }

    public String toJson() {
        return MAPPER.writeValueAsString(this);
    }

    public static Envelope fromJson(String json) {
        return MAPPER.readValue(json, Envelope.class);
    }
}
