package com.eventstore.account;

import com.eventstore.event.StoredEvent;
import com.fasterxml.jackson.databind.JsonNode;

/** Selects how account readers interpret event payloads. */
public enum AccountEventSchema {
    /** Accepts the existing baseline and upcast payloads. */
    COMPATIBLE,
    /** Reads additive changes using the original event types and required fields. */
    WEAK_SCHEMA,
    /** Reads each event using the schema signaled by its type and version. */
    VERSIONED_EVENTS,
    /** Versioned readers for the experiment's additive-only schema history. */
    ADDITIVE_VERSIONED_EVENTS;

    void validate(StoredEvent event) {
        if (event.version() < 1) {
            throw new IllegalArgumentException("Event version must be positive");
        }
        if (this == COMPATIBLE) {
            return;
        }
        if (this == ADDITIVE_VERSIONED_EVENTS && event.version() > 10) {
            throw unsupported(event);
        }
        switch (event.eventType()) {
            case "AccountEmailChanged", "AccountPhoneChanged", "AccountHolderNameChanged" -> {
                if (this != VERSIONED_EVENTS || event.version() != 2) {
                    throw unsupported(event);
                }
            }
            case "AccountOpened", "AccountContactDetailsChanged" -> {
                // Their readers dispatch on version when interpreting the payload.
            }
            default -> {
                if (this == VERSIONED_EVENTS && event.version() != 1) {
                    throw unsupported(event);
                }
            }
        }
    }

    public String customerId(StoredEvent opened) {
        return openingHandler(opened).customerId(opened.data());
    }

    OpeningHandler openingHandler(StoredEvent opened) {
        return switch (this) {
            case COMPATIBLE -> opened.data().hasNonNull("customerId")
                    ? OpeningHandler.OPENED_V3
                    : OpeningHandler.OPENED_V2;
            case WEAK_SCHEMA -> OpeningHandler.OPENED_V2;
            case ADDITIVE_VERSIONED_EVENTS -> additiveRevision(opened) == 1
                    ? OpeningHandler.OPENED_V1 : OpeningHandler.OPENED_V2;
            case VERSIONED_EVENTS -> switch (opened.version()) {
                case 1 -> OpeningHandler.OPENED_V1;
                case 2 -> OpeningHandler.OPENED_V2;
                case 3 -> OpeningHandler.OPENED_V3;
                default -> throw unsupported(opened);
            };
        };
    }

    String contactEmail(StoredEvent contact) {
        JsonNode data = contact.data();
        return switch (this) {
            case COMPATIBLE -> data.hasNonNull("ownerEmail")
                    ? requiredText(data, "ownerEmail")
                    : requiredText(data, "email");
            case WEAK_SCHEMA -> contactEmailV2(data);
            case ADDITIVE_VERSIONED_EVENTS -> additiveRevision(contact) == 1
                    ? contactEmailV1(data) : contactEmailV2(data);
            case VERSIONED_EVENTS -> switch (contact.version()) {
                case 1 -> contactEmailV1(data);
                case 2 -> contactEmailV2(data);
                default -> throw unsupported(contact);
            };
        };
    }

    private int additiveRevision(StoredEvent event) {
        int revision = event.version();
        if (revision < 1 || revision > 10) {
            throw unsupported(event);
        }
        return revision;
    }

    private static String contactEmailV1(JsonNode data) {
        return requiredText(data, "email");
    }

    private static String contactEmailV2(JsonNode data) {
        String legacyEmail = contactEmailV1(data);
        String ownerEmail = optionalText(data, "ownerEmail");
        return ownerEmail == null ? legacyEmail : ownerEmail;
    }

    static String requiredText(JsonNode data, String field) {
        JsonNode value = data.get(field);
        if (value == null || !value.isTextual() || value.textValue().isBlank()) {
            throw new IllegalArgumentException("Event data must contain non-empty " + field);
        }
        return value.textValue();
    }

    private static String optionalText(JsonNode data, String field) {
        JsonNode value = data.get(field);
        if (value == null || value.isNull()) {
            return null;
        }
        if (!value.isTextual() || value.textValue().isBlank()) {
            throw new IllegalArgumentException("Event data field " + field + " must be text or null");
        }
        return value.textValue();
    }

    private IllegalArgumentException unsupported(StoredEvent event) {
        return new IllegalArgumentException(
                this + " does not support " + event.eventType() + " version " + event.version());
    }

    enum OpeningHandler {
        OPENED_V1("ownerId", false),
        OPENED_V2("ownerId", true),
        OPENED_V3("customerId", true);

        private final String customerIdField;
        private final boolean readsOwnerEmail;

        OpeningHandler(String customerIdField, boolean readsOwnerEmail) {
            this.customerIdField = customerIdField;
            this.readsOwnerEmail = readsOwnerEmail;
        }

        String customerId(JsonNode data) {
            return requiredText(data, customerIdField);
        }

        String openingEmail(JsonNode data) {
            return readsOwnerEmail ? optionalText(data, "ownerEmail") : null;
        }
    }
}
