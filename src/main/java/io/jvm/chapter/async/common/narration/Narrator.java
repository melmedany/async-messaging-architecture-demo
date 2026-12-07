package io.jvm.chapter.async.common.narration;

import java.io.PrintStream;
import java.util.Locale;

/** Prints the short demo lines with the time since the scenario started, for example {@code [ 3.2s] worker-2 stopped}. */
public final class Narrator {

    private final PrintStream out;
    private final long startNanos = System.nanoTime();

    public Narrator() {
        this(System.out);
    }

    public Narrator(PrintStream out) {
        this.out = out;
    }

    public void say(String message) {
        double seconds = (System.nanoTime() - startNanos) / 1_000_000_000.0;
        out.println(String.format(Locale.ROOT, "[%5.1fs] %s", seconds, message));
    }
}
