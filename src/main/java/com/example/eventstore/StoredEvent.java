package com.example.eventstore;

import com.fasterxml.jackson.databind.JsonNode;

import java.time.Instant;
import java.util.UUID;

public record StoredEvent(
        UUID eventId,
        UUID aggregateId,
        long sequenceNumber,
        String eventType,
        int version,
        Instant timestamp,
        JsonNode data) {
}
