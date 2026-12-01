package com.eventstore;

import java.util.List;

@FunctionalInterface
public interface EventStreamUpcaster {
    List<StoredEvent> upcast(List<StoredEvent> events);
}
