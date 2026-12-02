package com.eventstore.upcasting;

import com.eventstore.event.StoredEvent;
import java.util.List;
import java.util.Objects;

public final class UpcastingChain implements EventStreamUpcaster {
    private final List<EventStreamUpcaster> steps;

    public UpcastingChain(List<EventStreamUpcaster> steps) {
        this.steps = List.copyOf(steps);
    }

    public static UpcastingChain forDepth(
            UpcastingDepth depth, List<EventStreamUpcaster> steps) {
        Objects.requireNonNull(depth, "depth");
        if (steps.size() != depth.transformationCount()) {
            throw new IllegalArgumentException(
                    depth + " requires " + depth.transformationCount()
                            + " upcasters, received " + steps.size());
        }
        return new UpcastingChain(steps);
    }

    public int depth() {
        return steps.size();
    }

    @Override
    public List<StoredEvent> upcast(List<StoredEvent> events) {
        List<StoredEvent> current = List.copyOf(events);
        for (EventStreamUpcaster step : steps) {
            current = List.copyOf(Objects.requireNonNull(step.upcast(current), "upcast result"));
        }
        return current;
    }
}
