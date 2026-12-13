package com.eventstore.experiment;

import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;

final class ExperimentResults implements AutoCloseable {
    private static final int BOOTSTRAP_SAMPLES = 2_000;
    private final ObjectMapper json = new ObjectMapper();
    private final BufferedWriter raw;
    private final BufferedWriter summary;

    ExperimentResults(Path output) throws IOException {
        raw = Files.newBufferedWriter(output.resolve("trials.jsonl"));
        try {
            summary = Files.newBufferedWriter(output.resolve("summary.csv"));
            summary.write("case,metric,valid_trials,median,ci95_low,ci95_high\n");
        } catch (IOException failure) {
            raw.close();
            throw failure;
        }
    }

    void trial(Map<String, Object> metadata, Map<String, Long> metrics, Exception failure) throws IOException {
        var row = new LinkedHashMap<>(metadata);
        row.put("valid", failure == null);
        row.put("metrics", metrics);
        if (failure != null) {
            row.put("error", failure.toString());
        }
        raw.write(json.writeValueAsString(row));
        raw.newLine();
        raw.flush();
    }

    void summarize(String caseId, List<Map<String, Long>> trials) throws IOException {
        var columns = new LinkedHashMap<String, List<Long>>();
        for (Map<String, Long> trial : trials) {
            trial.forEach((metric, value) -> columns.computeIfAbsent(metric, ignored -> new ArrayList<>()).add(value));
        }
        for (var entry : columns.entrySet()) {
            List<Long> values = entry.getValue();
            long[] sorted = values.stream().mapToLong(Long::longValue).sorted().toArray();
            String prefix = caseId + "," + entry.getKey() + "," + sorted.length + "," + median(sorted);
            if (sorted.length < 2) {
                summary.write(prefix + ",,\n");
            } else {
                double[] interval = bootstrapMedian(sorted);
                summary.write(prefix + "," + interval[0] + "," + interval[1] + "\n");
            }
        }
        summary.flush();
    }

    static long percentile95(long[] samples, int length) {
        if (length == 0) {
            return 0;
        }
        Arrays.sort(samples, 0, length);
        return samples[(int) Math.ceil(length * 0.95) - 1];
    }

    private static double[] bootstrapMedian(long[] values) {
        var random = new SplittableRandom(12345);
        long[] draw = new long[values.length];
        double[] medians = new double[BOOTSTRAP_SAMPLES];
        for (int i = 0; i < medians.length; i++) {
            for (int j = 0; j < draw.length; j++) {
                draw[j] = values[random.nextInt(values.length)];
            }
            Arrays.sort(draw);
            medians[i] = median(draw);
        }
        Arrays.sort(medians);
        return new double[]{medians[49], medians[1949]};
    }

    private static double median(long[] sorted) {
        int middle = sorted.length / 2;
        return sorted.length % 2 == 0 ? sorted[middle - 1] / 2.0 + sorted[middle] / 2.0 : sorted[middle];
    }

    @Override
    public void close() throws IOException {
        try (raw; summary) {
            // Both streams are closed even if one close fails.
        }
    }
}
