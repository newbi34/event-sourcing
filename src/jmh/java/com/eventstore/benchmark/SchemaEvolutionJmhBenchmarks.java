package com.eventstore.benchmark;

import com.eventstore.event.StoredEvent;
import com.eventstore.projection.AccountStateProjection;
import com.eventstore.projection.CustomerAccountsProjection;
import com.eventstore.upcasting.OptionalAttributeUpcasting;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.TimeUnit;

@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 10, time = 1)
@Fork(3)
public class SchemaEvolutionJmhBenchmarks {
    @Benchmark
    @OperationsPerInvocation(1_000)
    public void h6ReconstructWithUpcasting(H6State state, Blackhole blackhole)
            throws IOException {
        state.sample.reconstruct(blackhole);
    }

    @Benchmark
    @OperationsPerInvocation(1_000)
    public void h7ReconstructWithUpcasting(H7State state, Blackhole blackhole)
            throws IOException {
        state.sample.reconstruct(blackhole);
    }

    @Benchmark
    public void h7RebuildProjections(H7ProjectionState state, Blackhole blackhole) {
        blackhole.consume(state.accountProjection.rebuild(state.events));
        blackhole.consume(state.customerProjection.rebuild(state.events));
    }

    @State(Scope.Thread)
    public static class H7ProjectionState {
        @Param({"1", "3", "10"})
        public int versions;

        @Param({"500", "5000"})
        public int eventsPerStream;

        private final AccountStateProjection accountProjection = new AccountStateProjection();
        private final CustomerAccountsProjection customerProjection = new CustomerAccountsProjection();
        private List<StoredEvent> events;

        @Setup
        public void setUp() {
            events = OptionalAttributeUpcasting.toVersion(versions).upcast(
                    H1JmhBenchmarks.toStoredEvents(H1JmhBenchmarks.generateAggregate(eventsPerStream)));
        }
    }

    @State(Scope.Thread)
    public static class H6State {
        @Param({"1", "3", "10"})
        public int versions;

        private H1JmhBenchmarks.ReconstructionSample sample;

        @Setup
        public void setUp() throws IOException {
            sample = new H1JmhBenchmarks.ReconstructionSample(100, versions);
        }
    }

    @State(Scope.Thread)
    public static class H7State {
        @Param({"3", "10"})
        public int versions;

        @Param({"500", "5000"})
        public int eventsPerStream;

        private H1JmhBenchmarks.ReconstructionSample sample;

        @Setup
        public void setUp() throws IOException {
            sample = new H1JmhBenchmarks.ReconstructionSample(eventsPerStream, versions);
        }
    }
}
