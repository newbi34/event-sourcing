package com.eventstore.upcasting;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.eventstore.event.StoredEvent;
import com.eventstore.generator.EventGenerator;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

public final class AccountEventUpcaster implements EventStreamUpcaster {
    public enum Transformation {
        T1_ADD_OWNER_EMAIL,
        T2_RENAME_OWNER_ID,
        T3_SPLIT_CONTACT_DETAILS,
        T4_MERGE_HOLDER_NAME
    }

    private final Transformation transformation;
    private final int window;

    public AccountEventUpcaster(Transformation transformation) {
        this(transformation, EventGenerator.DEFAULT_T4_WINDOW);
    }

    public AccountEventUpcaster(Transformation transformation, int window) {
        this.transformation = Objects.requireNonNull(transformation, "transformation");
        if (transformation == Transformation.T4_MERGE_HOLDER_NAME
                && !List.of(2, 4, 8, 16).contains(window)) {
            throw new IllegalArgumentException("T4 window must be one of 2, 4, 8, 16");
        }
        this.window = window;
    }

    @Override
    public List<StoredEvent> upcast(List<StoredEvent> source) {
        List<StoredEvent> events = validateAndCopy(source);
        return switch (transformation) {
            case T1_ADD_OWNER_EMAIL -> addOwnerEmail(events);
            case T2_RENAME_OWNER_ID -> renameOwnerId(events);
            case T3_SPLIT_CONTACT_DETAILS -> splitContactDetails(events);
            case T4_MERGE_HOLDER_NAME -> mergeHolderName(events, window);
        };
    }

    private static List<StoredEvent> addOwnerEmail(List<StoredEvent> events) {
        List<StoredEvent> result = new ArrayList<>(events.size());
        for (StoredEvent event : events) {
            ObjectNode data = objectData(event);
            boolean changed = false;
            if (event.eventType().equals("AccountOpened") && !data.has("ownerEmail")) {
                data.putNull("ownerEmail");
                changed = true;
            } else if (event.eventType().equals("AccountContactDetailsChanged")) {
                String email = requiredText(data, "email");
                if (!data.has("ownerEmail")) {
                    data.put("ownerEmail", email);
                    changed = true;
                } else if (!data.get("ownerEmail").isNull()
                        && !email.equals(requiredText(data, "ownerEmail"))) {
                    throw new UpcastingException("email and ownerEmail values conflict");
                }
            }
            result.add(changed ? withData(event, data) : event);
        }
        return List.copyOf(result);
    }

    private static List<StoredEvent> renameOwnerId(List<StoredEvent> events) {
        List<StoredEvent> result = new ArrayList<>(events.size());
        for (StoredEvent event : events) {
            ObjectNode data = objectData(event);
            if (!event.eventType().equals("AccountOpened") || !data.has("ownerId")) {
                result.add(event);
                continue;
            }
            JsonNode ownerId = data.get("ownerId");
            if (data.has("customerId") && !data.get("customerId").equals(ownerId)) {
                throw new UpcastingException("ownerId and customerId values conflict");
            }
            data.remove("ownerId");
            data.set("customerId", ownerId);
            result.add(withData(event, data));
        }
        return List.copyOf(result);
    }

    private static List<StoredEvent> splitContactDetails(List<StoredEvent> events) {
        List<StoredEvent> result = new ArrayList<>(events.size());
        for (StoredEvent event : events) {
            if (!event.eventType().equals("AccountContactDetailsChanged")) {
                result.add(event);
                continue;
            }

            ObjectNode data = objectData(event);
            String email = requiredText(data, "email");
            String phone = requiredText(data, "phone");
            String changeId = data.hasNonNull("changeId")
                    ? requiredText(data, "changeId")
                    : derivedId("T3-change", event.eventId().toString());
            String sourceEventId = event.eventId().toString();

            ObjectNode emailData = JsonNodeFactory.instance.objectNode()
                    .put("email", email)
                    .put("changeId", changeId)
                    .put("sourceEventId", sourceEventId);
            ObjectNode phoneData = JsonNodeFactory.instance.objectNode()
                    .put("phone", phone)
                    .put("changeId", changeId)
                    .put("sourceEventId", sourceEventId);
            result.add(new StoredEvent(
                    derivedUuid("T3-email", sourceEventId),
                    event.aggregateId(),
                    0,
                    "AccountEmailChanged",
                    nextVersion(event.version()),
                    event.timestamp(),
                    emailData));
            result.add(new StoredEvent(
                    derivedUuid("T3-phone", sourceEventId),
                    event.aggregateId(),
                    0,
                    "AccountPhoneChanged",
                    nextVersion(event.version()),
                    event.timestamp(),
                    phoneData));
        }
        return resequence(result);
    }

    private static List<StoredEvent> mergeHolderName(List<StoredEvent> events, int window) {
        Map<String, Integer> firstNamePositions = new HashMap<>();
        Map<String, Integer> lastNamePositions = new HashMap<>();
        for (int i = 0; i < events.size(); i++) {
            StoredEvent event = events.get(i);
            if (event.eventType().equals("AccountHolderFirstNameChanged")) {
                putUnique(firstNamePositions, requiredChangeId(event), i, "first-name");
            } else if (event.eventType().equals("AccountHolderLastNameChanged")) {
                putUnique(lastNamePositions, requiredChangeId(event), i, "last-name");
            }
        }

        Map<Integer, Integer> pairs = new HashMap<>();
        for (Map.Entry<String, Integer> firstName : firstNamePositions.entrySet()) {
            Integer lastNamePosition = lastNamePositions.get(firstName.getKey());
            int firstNamePosition = firstName.getValue();
            if (lastNamePosition == null
                    || lastNamePosition <= firstNamePosition
                    || lastNamePosition - firstNamePosition > window) {
                throw new UpcastingException(
                        "No matching last-name event for changeId " + firstName.getKey()
                                + " within window " + window);
            }
            pairs.put(firstNamePosition, lastNamePosition);
        }
        for (String changeId : lastNamePositions.keySet()) {
            if (!firstNamePositions.containsKey(changeId)) {
                throw new UpcastingException(
                        "No matching first-name event for changeId " + changeId);
            }
        }

        boolean[] consumedLastName = new boolean[events.size()];
        for (int lastNamePosition : pairs.values()) {
            consumedLastName[lastNamePosition] = true;
        }

        List<StoredEvent> result = new ArrayList<>(events.size() - pairs.size());
        for (int i = 0; i < events.size(); i++) {
            StoredEvent firstNameEvent = events.get(i);
            if (consumedLastName[i]) {
                continue;
            }
            Integer lastNamePosition = pairs.get(i);
            if (lastNamePosition == null) {
                result.add(firstNameEvent);
                continue;
            }

            StoredEvent lastNameEvent = events.get(lastNamePosition);
            ObjectNode firstData = objectData(firstNameEvent);
            ObjectNode lastData = objectData(lastNameEvent);
            String changeId = requiredChangeId(firstNameEvent);
            ObjectNode mergedData = JsonNodeFactory.instance.objectNode()
                    .put("changeId", changeId)
                    .put("givenName", requiredText(firstData, "firstName"))
                    .put("familyName", requiredText(lastData, "lastName"));
            ArrayNode sourceEventIds = mergedData.putArray("sourceEventIds");
            sourceEventIds.add(firstNameEvent.eventId().toString());
            sourceEventIds.add(lastNameEvent.eventId().toString());

            result.add(new StoredEvent(
                    derivedUuid("T4-name", firstNameEvent.eventId() + ":" + lastNameEvent.eventId()),
                    firstNameEvent.aggregateId(),
                    0,
                    "AccountHolderNameChanged",
                    nextVersion(Math.max(firstNameEvent.version(), lastNameEvent.version())),
                    firstNameEvent.timestamp(),
                    mergedData));
        }
        return resequence(result);
    }

    private static List<StoredEvent> validateAndCopy(List<StoredEvent> source) {
        List<StoredEvent> events = List.copyOf(source);
        if (events.isEmpty()) {
            return events;
        }
        UUID aggregateId = events.get(0).aggregateId();
        for (int i = 0; i < events.size(); i++) {
            StoredEvent event = Objects.requireNonNull(events.get(i), "event");
            if (!aggregateId.equals(event.aggregateId())) {
                throw new UpcastingException("Cannot upcast events from multiple aggregates");
            }
            if (event.sequenceNumber() != i + 1L) {
                throw new UpcastingException("Input stream must start at sequence 1 and be contiguous");
            }
            if (event.version() < 1) {
                throw new UpcastingException("Event versions must be positive");
            }
        }
        return events;
    }

    private static ObjectNode objectData(StoredEvent event) {
        if (event.data() == null || !event.data().isObject()) {
            throw new UpcastingException("Event data must be a JSON object");
        }
        return (ObjectNode) event.data().deepCopy();
    }

    private static StoredEvent withData(StoredEvent event, ObjectNode data) {
        return new StoredEvent(
                event.eventId(),
                event.aggregateId(),
                event.sequenceNumber(),
                event.eventType(),
                nextVersion(event.version()),
                event.timestamp(),
                data);
    }

    private static List<StoredEvent> resequence(List<StoredEvent> events) {
        List<StoredEvent> result = new ArrayList<>(events.size());
        for (int i = 0; i < events.size(); i++) {
            StoredEvent event = events.get(i);
            result.add(new StoredEvent(
                    event.eventId(),
                    event.aggregateId(),
                    i + 1L,
                    event.eventType(),
                    event.version(),
                    event.timestamp(),
                    event.data()));
        }
        return List.copyOf(result);
    }

    private static void putUnique(
            Map<String, Integer> positions, String changeId, int position, String eventName) {
        if (positions.putIfAbsent(changeId, position) != null) {
            throw new UpcastingException(
                    "Multiple " + eventName + " events found for changeId " + changeId);
        }
    }

    private static String requiredChangeId(StoredEvent event) {
        if (event.data() == null || !event.data().isObject()) {
            throw new UpcastingException("Name-change event data must be a JSON object");
        }
        return requiredText(event.data(), "changeId");
    }

    private static String requiredText(JsonNode data, String field) {
        JsonNode value = data.get(field);
        if (value == null || !value.isTextual() || value.textValue().isBlank()) {
            throw new UpcastingException("Event data must contain non-empty " + field);
        }
        return value.textValue();
    }

    private static int nextVersion(int version) {
        try {
            return Math.addExact(version, 1);
        } catch (ArithmeticException exception) {
            throw new UpcastingException("Event version is out of range");
        }
    }

    private static UUID derivedUuid(String purpose, String sourceEventIds) {
        return UUID.nameUUIDFromBytes(
                (purpose + ":" + sourceEventIds).getBytes(StandardCharsets.UTF_8));
    }

    private static String derivedId(String purpose, String sourceEventId) {
        return derivedUuid(purpose, sourceEventId).toString();
    }
}
