package io.jvm.chapter.async.common.model;

/** Broker names as plain strings; they are the values of {@code --broker} and of the {@code broker} result field. */
public final class Broker {

    public static final String RABBITMQ = "rabbitmq";
    public static final String KAFKA = "kafka";
    public static final String BOTH = "both";

    private Broker() {
    }
}
