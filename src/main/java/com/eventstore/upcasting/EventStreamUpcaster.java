package com.eventstore.upcasting;

import com.eventstore.event.StoredEvent;
import java.util.List;

@FunctionalInterface
public interface EventStreamUpcaster {
    List<StoredEvent> upcast(List<StoredEvent> events);
}
