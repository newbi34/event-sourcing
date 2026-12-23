package com.eventstore.experiment;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

record ExperimentCase(
        String suite, Strategy strategy, int events, int versions, Change change,
        int snapshotInterval, int window, Distribution distribution, double accessesPerAccount) {
    enum Strategy { WEAK_SCHEMA, VERSIONED_EVENTS, UPCASTING, LAZY_TRANSFORMATION, COPY_AND_TRANSFORM }
    enum Change { ATTRIBUTES, T1, T3, T4, RENAME }
    enum Distribution { FULL, UNIFORM, ZIPF }

    String id() {
        return String.format(Locale.ROOT, "%s-%s-e%d-v%d-%s-s%d-w%d-%s-r%s", suite,
                strategy.name().toLowerCase(Locale.ROOT), events, versions,
                change.name().toLowerCase(Locale.ROOT), snapshotInterval, window,
                distribution.name().toLowerCase(Locale.ROOT), Double.toString(accessesPerAccount));
    }

    int population() {
        return Math.min(10_000, 10_000_000 / events);
    }

    int aggregates() {
        return switch (suite) {
            case "h1", "h7" -> 1_000;
            case "h4" -> Math.min(1_000, 20_000_000 / (3 * events));
            default -> population();
        };
    }

    boolean writesNativeVersions() {
        return suite.equals("rq1") || suite.equals("h6") || suite.equals("h7");
    }

    boolean timesProjections() {
        return suite.equals("rq1") || suite.equals("h4") || suite.equals("h7");
    }

    static List<ExperimentCase> matrix() {
        var cases = new ArrayList<ExperimentCase>();
        var copyOrUpcast = List.of(Strategy.UPCASTING, Strategy.COPY_AND_TRANSFORM);
        for (Strategy strategy : Strategy.values()) {
            cases.add(full("rq1", strategy, 100, 4, Change.ATTRIBUTES, 0, 0));
        }
        for (int events : List.of(100, 500, 1_000, 5_000, 10_000)) {
            for (int versions : List.of(1, 4, 10)) {
                cases.add(full("h1", Strategy.UPCASTING, events, versions, Change.ATTRIBUTES, 0, 0));
            }
        }
        for (Strategy strategy : copyOrUpcast) {
            for (int versions : List.of(4, 10)) {
                cases.add(full("h2", strategy, 100, versions, Change.ATTRIBUTES, 0, 0));
            }
        }
        for (Strategy strategy : List.of(Strategy.UPCASTING, Strategy.COPY_AND_TRANSFORM, Strategy.LAZY_TRANSFORMATION)) {
            addAccessCases(cases, strategy, Distribution.UNIFORM, 0.1, 0.25, 0.5, 1, 2, 5, 10);
            addAccessCases(cases, strategy, Distribution.ZIPF, 0.1, 1, 10, 100);
        }
        for (Strategy strategy : copyOrUpcast) {
            for (int events : List.of(100, 1_000, 10_000)) {
                for (int interval : List.of(0, 100, 500, 1_000)) {
                    if (interval < events) {
                        cases.add(full("h4", strategy, events, 10, Change.ATTRIBUTES, interval, 0));
                    }
                }
            }
            cases.add(full("h5", strategy, 100, 2, Change.T3, 0, 0));
            for (int window : List.of(2, 4, 8, 16)) {
                cases.add(full("h5", strategy, 100, 2, Change.T4, 0, window));
            }
        }
        for (Strategy strategy : List.of(Strategy.WEAK_SCHEMA, Strategy.VERSIONED_EVENTS)) {
            for (int versions : List.of(1, 3, 10)) {
                cases.add(full("h6", strategy, 100, versions, Change.T1, 0, 0));
            }
        }
        for (Strategy strategy : List.of(Strategy.WEAK_SCHEMA, Strategy.VERSIONED_EVENTS,
                Strategy.UPCASTING, Strategy.COPY_AND_TRANSFORM)) {
            for (int events : List.of(500, 5_000)) {
                for (int versions : List.of(3, 10)) {
                    cases.add(full("h7", strategy, events, versions, Change.ATTRIBUTES, 0, 0));
                }
            }
        }
        return List.copyOf(cases);
    }

    static List<ExperimentCase> posthocMatrix(String suite) {
        return switch (suite) {
            case "h2" -> List.of(
                    full("h2", Strategy.UPCASTING, 100, 10, Change.RENAME, 0, 0),
                    full("h2", Strategy.COPY_AND_TRANSFORM, 100, 10, Change.RENAME, 0, 0));
            case "rq1", "h3" -> matrix().stream().filter(test -> test.suite().equals(suite)).toList();
            case "h4" -> matrix().stream().filter(test -> test.suite().equals(suite))
                    .sorted(java.util.Comparator.comparing(test -> test.strategy() == Strategy.COPY_AND_TRANSFORM ? 0 : 1))
                    .toList();
            default -> throw new IllegalArgumentException("Post-hoc experiments are available for h2, h3, h4 and rq1");
        };
    }

    private static ExperimentCase full(String suite, Strategy strategy, int events, int versions,
            Change change, int snapshot, int window) {
        return new ExperimentCase(suite, strategy, events, versions, change, snapshot, window, Distribution.FULL, 1);
    }

    private static void addAccessCases(
            List<ExperimentCase> cases, Strategy strategy, Distribution distribution, double... ratios) {
        for (double ratio : ratios) {
            cases.add(new ExperimentCase("h3", strategy, 100, 4, Change.ATTRIBUTES, 0, 0, distribution, ratio));
        }
    }
}
