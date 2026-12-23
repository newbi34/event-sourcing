package com.eventstore.experiment;

import com.eventstore.event.StoredEvent;
import com.eventstore.upcasting.EventStreamUpcaster;
import com.eventstore.upcasting.UpcastingChain;
import com.eventstore.upcasting.UpcastingException;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.util.ArrayList;
import java.util.List;

/** Experimental control: rename an optional field at every step without growing the payload. */
final class EqualLengthRenaming {
    private EqualLengthRenaming() {}

    static String field(int version) {
        return "rename" + (version - 1);
    }

    static UpcastingChain toVersion(int targetVersion) {
        if (targetVersion < 1 || targetVersion > 10) {
            throw new IllegalArgumentException("Unsupported rename version: " + targetVersion);
        }
        List<EventStreamUpcaster> steps = new ArrayList<>();
        for (int version = 1; version < targetVersion; version++) {
            int sourceVersion = version;
            steps.add(events -> rename(events, sourceVersion));
        }
        return new UpcastingChain(steps);
    }

    private static List<StoredEvent> rename(List<StoredEvent> events, int sourceVersion) {
        List<StoredEvent> transformed = new ArrayList<>(events.size());
        for (StoredEvent event : events) {
            if (event.version() != sourceVersion) {
                transformed.add(event);
                continue;
            }
            if (!(event.data() instanceof ObjectNode payload)
                    || !payload.has(field(sourceVersion)) || payload.has(field(sourceVersion + 1))) {
                throw new UpcastingException("Invalid rename-control payload at version " + sourceVersion);
            }
            ObjectNode data = payload.deepCopy();
            data.set(field(sourceVersion + 1), data.remove(field(sourceVersion)));
            transformed.add(new StoredEvent(event.eventId(), event.aggregateId(), event.sequenceNumber(),
                    event.eventType(), sourceVersion + 1, event.timestamp(), data));
        }
        return transformed;
    }
}
