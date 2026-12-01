package com.example.eventstore;

import com.fasterxml.jackson.databind.JsonNode;

import java.util.Objects;

public record NewEvent(String eventType, int version, JsonNode data) {
    public NewEvent {
        Objects.requireNonNull(eventType, "eventType");
        if (eventType.isBlank() || eventType.length() > 100) {
            throw new IllegalArgumentException("eventType must contain 1 to 100 characters");
        }
        data = Objects.requireNonNull(data, "data").deepCopy();
    }
}
