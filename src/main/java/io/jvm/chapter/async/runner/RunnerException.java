package io.jvm.chapter.async.runner;

/** A usage problem such as an unknown scenario or a scenario that is not on this branch. */
public class RunnerException extends RuntimeException {

    public RunnerException(String message) {
        super(message);
    }
}
