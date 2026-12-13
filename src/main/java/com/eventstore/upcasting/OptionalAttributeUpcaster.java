package com.eventstore.upcasting;

import com.eventstore.event.StoredEvent;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.util.ArrayList;
import java.util.List;

/** Adds one optional attribute to each event at the source schema version. */
public abstract sealed class OptionalAttributeUpcaster implements EventStreamUpcaster
        permits OptionalAttributeUpcaster.AddSourceSystem, OptionalAttributeUpcaster.AddChannel,
                OptionalAttributeUpcaster.AddCorrelationId, OptionalAttributeUpcaster.AddCausationId,
                OptionalAttributeUpcaster.AddActorId, OptionalAttributeUpcaster.AddRequestId,
                OptionalAttributeUpcaster.AddTenantId, OptionalAttributeUpcaster.AddTraceId,
                OptionalAttributeUpcaster.AddExternalReference {
    private final int sourceVersion;
    private final String attribute;

    private OptionalAttributeUpcaster(int sourceVersion, String attribute) {
        this.sourceVersion = sourceVersion;
        this.attribute = attribute;
    }

    String attribute() {
        return attribute;
    }

    @Override
    public final List<StoredEvent> upcast(List<StoredEvent> events) {
        List<StoredEvent> transformed = new ArrayList<>(events.size());
        for (StoredEvent event : events) {
            if (event.version() != sourceVersion) {
                transformed.add(event);
                continue;
            }
            if (!(event.data() instanceof ObjectNode payload)) {
                throw new UpcastingException("Event data must be a JSON object");
            }
            ObjectNode data = payload.deepCopy();
            if (!data.has(attribute)) {
                data.putNull(attribute);
            }
            transformed.add(new StoredEvent(event.eventId(), event.aggregateId(),
                    event.sequenceNumber(), event.eventType(), sourceVersion + 1,
                    event.timestamp(), data));
        }
        return transformed;
    }

    public static final class AddSourceSystem extends OptionalAttributeUpcaster {
        public AddSourceSystem() {
            super(1, "sourceSystem");
        }
    }

    public static final class AddChannel extends OptionalAttributeUpcaster {
        public AddChannel() {
            super(2, "channel");
        }
    }

    public static final class AddCorrelationId extends OptionalAttributeUpcaster {
        public AddCorrelationId() {
            super(3, "correlationId");
        }
    }

    public static final class AddCausationId extends OptionalAttributeUpcaster {
        public AddCausationId() {
            super(4, "causationId");
        }
    }

    public static final class AddActorId extends OptionalAttributeUpcaster {
        public AddActorId() {
            super(5, "actorId");
        }
    }

    public static final class AddRequestId extends OptionalAttributeUpcaster {
        public AddRequestId() {
            super(6, "requestId");
        }
    }

    public static final class AddTenantId extends OptionalAttributeUpcaster {
        public AddTenantId() {
            super(7, "tenantId");
        }
    }

    public static final class AddTraceId extends OptionalAttributeUpcaster {
        public AddTraceId() {
            super(8, "traceId");
        }
    }

    public static final class AddExternalReference extends OptionalAttributeUpcaster {
        public AddExternalReference() {
            super(9, "externalReference");
        }
    }
}
