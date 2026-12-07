package io.jvm.chapter.async.common.reporting;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;

/**
 * Appends one JSON line per run to the shared results file and reads all lines back.
 * Every append is a single write, so runs started from different branches never interleave.
 */
@Component
public class ResultStore {

    private static final JsonMapper MAPPER = JsonMapper.builder().build();

    private final Path file;

    public ResultStore(@Value("${demo.results-file:results/results.jsonl}") Path file) {
        this.file = file;
    }

    public void append(ResultRecord record) {
        try {
            Path parent = file.toAbsolutePath().getParent();
            if (parent != null) {
                Files.createDirectories(parent);
            }
            byte[] line = (MAPPER.writeValueAsString(record) + "\n").getBytes(StandardCharsets.UTF_8);
            Files.write(file, line, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException e) {
            throw new UncheckedIOException("cannot write " + file, e);
        }
    }

    /** All stored runs in file order; unreadable lines are skipped. */
    public List<ResultRecord> readAll() {
        if (!Files.exists(file)) {
            return List.of();
        }
        List<ResultRecord> records = new ArrayList<>();
        try {
            for (String line : Files.readAllLines(file, StandardCharsets.UTF_8)) {
                if (line.isBlank()) {
                    continue;
                }
                try {
                    records.add(MAPPER.readValue(line, ResultRecord.class));
                } catch (RuntimeException e) {
                    // a line that cannot be parsed is ignored
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException("cannot read " + file, e);
        }
        return records;
    }
}
