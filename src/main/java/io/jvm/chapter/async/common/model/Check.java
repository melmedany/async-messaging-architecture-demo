package io.jvm.chapter.async.common.model;

/** One named assertion of a scenario, stored in the result record. */
public record Check(String name, boolean passed, String detail) {

    public static Check of(String name, boolean passed, String detail) {
        return new Check(name, passed, detail);
    }

    public static Check equal(String name, Object expected, Object actual) {
        return new Check(name, expected.equals(actual), "expected " + expected + ", actual " + actual);
    }
}
