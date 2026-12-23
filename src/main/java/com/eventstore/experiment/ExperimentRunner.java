package com.eventstore.experiment;

import com.eventstore.config.DatabaseConfig;
import com.eventstore.generator.EventGenerator;
import com.eventstore.store.IsolatedEventStore;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.management.HotSpotDiagnosticMXBean;
import jdk.jfr.Configuration;
import jdk.jfr.Recording;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;

/** Runs the PostgreSQL end-to-end experiments in eksperimenti.md. */
public final class ExperimentRunner {
    private static final long REQUIRED_HEAP_BYTES = 4L * 1024 * 1024 * 1024;

    private ExperimentRunner() {}

    public static void main(String[] args) throws Exception {
        String selection = args.length == 0 ? "all" : args[0].toLowerCase(Locale.ROOT);
        boolean smoke = false;
        boolean list = false;
        boolean profile = false;
        boolean posthoc = false;
        int cycles = 10;
        Path output = Path.of("results", "experiments",
                Instant.now().toString().replace(":", "") + "-" + UUID.randomUUID().toString().substring(0, 8));
        for (int i = 1; i < args.length; i++) {
            switch (args[i]) {
                case "--smoke" -> smoke = true;
                case "--list" -> list = true;
                case "--jfr" -> profile = true;
                case "--posthoc" -> posthoc = true;
                case "--cycles" -> {
                    if (++i == args.length) {
                        throw usage();
                    }
                    cycles = Integer.parseInt(args[i]);
                }
                case "--output" -> {
                    if (++i == args.length) {
                        throw usage();
                    }
                    output = Path.of(args[i]);
                }
                default -> throw usage();
            }
        }
        List<ExperimentCase> cases = posthoc ? ExperimentCase.posthocMatrix(selection) : ExperimentCase.matrix().stream()
                .filter(test -> "all".equals(selection) || test.suite().equals(selection) || test.id().equals(selection))
                .toList();
        if (cases.isEmpty() || cycles < 1) {
            throw usage();
        }
        if (list) {
            cases.forEach(test -> System.out.println(test.id()));
            return;
        }

        requireFixedHeap();
        var settings = new Settings(smoke, smoke ? 0 : 3, smoke ? 1 : 10,
                smoke ? Math.min(cycles, 2) : cycles, posthoc);
        DatabaseConfig config = DatabaseConfig.load();
        Path absoluteOutput = output.toAbsolutePath().normalize();
        Files.createDirectories(absoluteOutput.getParent());
        Files.createDirectory(absoluteOutput);
        ObjectMapper json = new ObjectMapper();
        var environment = new LinkedHashMap<String, Object>();
        environment.put("mode", smoke ? "smoke" : "experiment");
        environment.put("analysisPhase", posthoc ? "posthoc" : "primary");
        environment.put("migrationIdType", posthoc && (selection.equals("h3") || selection.equals("rq1"))
                ? "integer" : "text");
        environment.put("seed", EventGenerator.DEFAULT_SEED);
        environment.put("startedUtc", Instant.now().toString());
        environment.put("os", System.getProperty("os.name") + " " + System.getProperty("os.version"));
        environment.put("architecture", System.getProperty("os.arch"));
        environment.put("availableProcessors", Runtime.getRuntime().availableProcessors());
        environment.put("maxJavaHeapBytes", Runtime.getRuntime().maxMemory());
        environment.put("java", System.getProperty("java.runtime.version"));
        environment.put("jvm", System.getProperty("java.vm.name"));
        environment.put("jvmArguments", ManagementFactory.getRuntimeMXBean().getInputArguments().stream()
                .filter(argument -> argument.startsWith("-Xms") || argument.startsWith("-Xmx")
                        || argument.startsWith("-XX:+Use"))
                .toList());
        environment.put("gitCommit", gitValue("rev-parse", "HEAD"));
        String gitStatus = gitValue("status", "--porcelain", "--untracked-files=normal",
                "--", ":/", ":(top,exclude)results");
        environment.put("gitDirty", gitStatus == null ? null : !gitStatus.isBlank());
        environment.put("jfr", profile);
        environment.put("warmups", settings.warmups());
        environment.put("repetitions", settings.repetitions());
        environment.put("cycles", settings.cycles());
        environment.put("cases", cases.stream().map(ExperimentCase::id).toList());
        environment.put("postgresql", postgresEnvironment(config));
        json.writerWithDefaultPrettyPrinter().writeValue(absoluteOutput.resolve("environment.json").toFile(), environment);
        System.out.println("Experiment results: " + absoluteOutput);

        int invalid = 0;
        try (var results = new ExperimentResults(absoluteOutput);
             var recording = profile ? new Recording(Configuration.getConfiguration("profile")) : null) {
            if (recording != null) {
                recording.setDestination(absoluteOutput.resolve("profile.jfr"));
                recording.setDumpOnExit(true);
                recording.start();
            }
            for (ExperimentCase test : cases) {
                var accepted = new ArrayList<Map<String, Long>>();
                System.out.println("Running " + test.id());
                IsolatedEventStore.run(config, (store, sql) -> {
                    var trial = new ExperimentTrial(test, settings, store, sql);
                    for (int slot = 0; slot < settings.warmups() + settings.repetitions(); slot++) {
                        boolean warmup = slot < settings.warmups();
                        var metadata = trial.metadata(warmup, warmup ? slot + 1 : slot - settings.warmups() + 1);
                        var metrics = new LinkedHashMap<String, Long>();
                        try {
                            trial.run(metrics);
                        } catch (java.sql.SQLException | IOException | RuntimeException failure) {
                            results.trial(metadata, metrics, failure);
                            System.err.println(test.id() + " invalid: " + failure);
                            continue;
                        }
                        results.trial(metadata, metrics, null);
                        if (!warmup) {
                            accepted.add(metrics);
                        }
                    }
                });
                results.summarize(test.id(), accepted);
                invalid += settings.repetitions() - accepted.size();
            }
            if (recording != null) {
                recording.stop();
            }
        }
        if (invalid > 0) {
            throw new IllegalStateException(invalid + " measured repetitions failed; see trials.jsonl");
        }
    }

    private static void requireFixedHeap() {
        var vm = ManagementFactory.getPlatformMXBean(HotSpotDiagnosticMXBean.class);
        if (vm == null
                || Long.parseLong(vm.getVMOption("InitialHeapSize").getValue()) != REQUIRED_HEAP_BYTES
                || Long.parseLong(vm.getVMOption("MaxHeapSize").getValue()) != REQUIRED_HEAP_BYTES) {
            throw new IllegalStateException("Start ExperimentRunner with -Xms4g -Xmx4g.");
        }
    }

    private static String gitValue(String... args) throws InterruptedException {
        var command = new ArrayList<>(List.of("git"));
        command.addAll(List.of(args));
        try {
            var process = new ProcessBuilder(command).redirectError(ProcessBuilder.Redirect.DISCARD).start();
            try (var reader = process.inputReader()) {
                String result = reader.lines().collect(java.util.stream.Collectors.joining("\n"));
                return process.waitFor() == 0 ? result : null;
            }
        } catch (IOException unavailable) {
            return null;
        }
    }

    private static Map<String, String> postgresEnvironment(DatabaseConfig config) throws java.sql.SQLException {
        var settings = new LinkedHashMap<String, String>();
        try (var connection = java.sql.DriverManager.getConnection(config.jdbcUrl(), config.username(), config.password());
             var statement = connection.createStatement();
             var rows = statement.executeQuery("""
                     SELECT name, setting, unit FROM pg_settings WHERE name IN
                     ('server_version', 'shared_buffers', 'work_mem', 'effective_cache_size', 'synchronous_commit')
                     ORDER BY name
                     """)) {
            while (rows.next()) {
                String unit = rows.getString(3);
                settings.put(rows.getString(1), unit == null ? rows.getString(2) : rows.getString(2) + " " + unit);
            }
        }
        return settings;
    }

    private static IllegalArgumentException usage() {
        return new IllegalArgumentException(
                "Usage: ExperimentRunner [all|rq1|h1|h2|h3|h4|h5|h6|h7|case-id] "
                        + "[--list] [--smoke] [--cycles N] [--jfr] [--posthoc] [--output path]");
    }

    record Settings(boolean smoke, int warmups, int repetitions, int cycles, boolean posthoc) {
        Settings(boolean smoke, int warmups, int repetitions, int cycles) {
            this(smoke, warmups, repetitions, cycles, false);
        }
    }
}
