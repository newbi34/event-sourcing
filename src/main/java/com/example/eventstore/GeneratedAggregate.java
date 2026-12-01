package com.example.eventstore;

import java.util.List;
import java.util.Objects;
import java.util.UUID;

public record GeneratedAggregate(UUID aggregateId, List<NewEvent> events) {
    public GeneratedAggregate {
        Objects.requireNonNull(aggregateId, "aggregateId");
        events = List.copyOf(events);
        if (events.isEmpty()) {
            throw new IllegalArgumentException("An aggregate must contain its opening event");
        }
    }
}
