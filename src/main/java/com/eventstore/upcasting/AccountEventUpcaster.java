package com.eventstore.upcasting;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.eventstore.event.StoredEvent;
import com.eventstore.generator.EventGenerator;

import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.function.IntConsumer;

public final class AccountEventUpcaster implements EventStreamUpcaster {
    public enum Transformation {
        T1_ADD_OWNER_EMAIL,
        T2_RENAME_OWNER_ID,
        T3_SPLIT_CONTACT_DETAILS,
        T4_MERGE_HOLDER_NAME
    }

    private final Transformation transformation;
    private final int window;
    private final IntConsumer bufferPeak;

    public AccountEventUpcaster(Transformation transformation) {
        this(transformation, EventGenerator.DEFAULT_T4_WINDOW);
    }

    public AccountEventUpcaster(Transformation transformation, int window) {
        this(transformation, window, ignored -> {});
    }

    public AccountEventUpcaster(Transformation transformation, int window, IntConsumer bufferPeak) {
        this.transformation = Objects.requireNonNull(transformation, "transformation");
        if (transformation == Transformation.T4_MERGE_HOLDER_NAME
                && !List.of(2, 4, 8, 16).contains(window)) {
            throw new IllegalArgumentException("T4 window must be one of 2, 4, 8, 16");
        }
        this.window = window;
        this.bufferPeak = Objects.requireNonNull(bufferPeak, "bufferPeak");
    }

    @Override
    public List<StoredEvent> upcast(List<StoredEvent> source) {
        List<StoredEvent> events = validateAndCopy(source);
        return switch (transformation) {
            case T1_ADD_OWNER_EMAIL -> addOwnerEmail(events);
            case T2_RENAME_OWNER_ID -> renameOwnerId(events);
            case T3_SPLIT_CONTACT_DETAILS -> splitContactDetails(events);
            case T4_MERGE_HOLDER_NAME -> mergeHolderName(events);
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

    private List<StoredEvent> mergeHolderName(List<StoredEvent> events) {
        ArrayDeque<BufferedEvent> buffer = new ArrayDeque<>(window);
        Map<String, BufferedEvent> pending = new HashMap<>();
        Set<String> seenFirstNames = new HashSet<>();
        List<StoredEvent> result = new ArrayList<>(events.size());
        int peak = 0;
        for (int position = 0; position < events.size(); position++) {
            StoredEvent event = events.get(position);
            switch (event.eventType()) {
                case "AccountHolderFirstNameChanged" -> {
                    String changeId = requiredChangeId(event);
                    if (!seenFirstNames.add(changeId)) {
                        throw new UpcastingException("Multiple first-name events found for changeId " + changeId);
                    }
                    BufferedEvent first = new BufferedEvent(position, event, true);
                    pending.put(changeId, first);
                    buffer.addLast(first);
                }
                case "AccountHolderLastNameChanged" -> {
                    String changeId = requiredChangeId(event);
                    BufferedEvent first = pending.remove(changeId);
                    if (first == null) {
                        throw new UpcastingException("No matching first-name event for changeId " + changeId);
                    }
                    first.event = mergeNamePair(changeId, first.event, event);
                    first.waiting = false;
                    while (!buffer.isEmpty() && !buffer.getFirst().waiting) {
                        result.add(buffer.removeFirst().event);
                    }
                }
                default -> {
                    if (buffer.isEmpty()) {
                        result.add(event);
                    } else {
                        buffer.addLast(new BufferedEvent(position, event, false));
                    }
                }
            }

            if (!buffer.isEmpty() && position - buffer.getFirst().position >= window) {
                throw missingLastName(buffer.getFirst());
            }
            peak = Math.max(peak, buffer.size());
        }
        if (!buffer.isEmpty()) {
            throw missingLastName(buffer.getFirst());
        }
        bufferPeak.accept(peak);
        return resequence(result);
    }

    private UpcastingException missingLastName(BufferedEvent first) {
        return new UpcastingException("No matching last-name event for changeId "
                + requiredChangeId(first.event) + " within window " + window);
    }

    private static StoredEvent mergeNamePair(String changeId, StoredEvent first, StoredEvent last) {
        ObjectNode data = JsonNodeFactory.instance.objectNode()
                .put("changeId", changeId)
                .put("givenName", requiredText(objectData(first), "firstName"))
                .put("familyName", requiredText(objectData(last), "lastName"));
        ArrayNode sourceIds = data.putArray("sourceEventIds");
        sourceIds.add(first.eventId().toString());
        sourceIds.add(last.eventId().toString());
        return new StoredEvent(
                derivedUuid("T4-name", first.eventId() + ":" + last.eventId()),
                first.aggregateId(), 0, "AccountHolderNameChanged",
                nextVersion(Math.max(first.version(), last.version())), first.timestamp(), data);
    }

    private static final class BufferedEvent {
        private final int position;
        private StoredEvent event;
        private boolean waiting;

        private BufferedEvent(int position, StoredEvent event, boolean waiting) {
            this.position = position;
            this.event = event;
            this.waiting = waiting;
        }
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
