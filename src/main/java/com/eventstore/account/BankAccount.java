package com.eventstore.account;

import com.fasterxml.jackson.databind.JsonNode;
import com.eventstore.event.StoredEvent;

import java.math.BigDecimal;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

public final class BankAccount {
    private final UUID accountId;
    private BigDecimal balance;
    private String currency;
    private BankAccountState.Status status;
    private String customerId;
    private String email;
    private String phone;
    private String firstName;
    private String lastName;
    private long sequenceNumber;

    private BankAccount(UUID accountId) {
        this.accountId = accountId;
    }

    public static BankAccount replay(UUID accountId, List<StoredEvent> events) {
        Objects.requireNonNull(accountId, "accountId");
        List<StoredEvent> stream = List.copyOf(events);
        if (stream.isEmpty()) {
            throw new IllegalArgumentException("Cannot replay an empty account stream");
        }

        BankAccount account = new BankAccount(accountId);
        for (StoredEvent event : stream) {
            account.apply(event);
        }
        return account;
    }

    public BankAccountState state() {
        ensureOpened();
        return new BankAccountState(
                accountId,
                balance,
                currency,
                status,
                customerId,
                email,
                phone,
                firstName,
                lastName,
                sequenceNumber);
    }

    private void apply(StoredEvent event) {
        Objects.requireNonNull(event, "event");
        if (!accountId.equals(event.aggregateId())) {
            throw new IllegalArgumentException("Event belongs to a different aggregate");
        }
        if (event.sequenceNumber() != sequenceNumber + 1) {
            throw new IllegalArgumentException(
                    "Expected event sequence " + (sequenceNumber + 1)
                            + " but received " + event.sequenceNumber());
        }
        if (event.version() < 1) {
            throw new IllegalArgumentException("Event version must be positive");
        }
        if (sequenceNumber == 0 && !"AccountOpened".equals(event.eventType())) {
            throw new IllegalArgumentException("The first event must be AccountOpened");
        }

        JsonNode data = Objects.requireNonNull(event.data(), "event data");
        switch (event.eventType()) {
            case "AccountOpened" -> open(data);
            case "MoneyDeposited" -> changeBalance(data, true);
            case "MoneyWithdrawn" -> changeBalance(data, false);
            case "AccountBlocked" -> status = BankAccountState.Status.BLOCKED;
            case "AccountUnblocked" -> status = BankAccountState.Status.ACTIVE;
            case "AccountContactDetailsChanged" -> {
                email = data.hasNonNull("ownerEmail")
                        ? requiredText(data, "ownerEmail")
                        : requiredText(data, "email");
                phone = requiredText(data, "phone");
            }
            case "AccountEmailChanged" -> email = requiredText(data, "email");
            case "AccountPhoneChanged" -> phone = requiredText(data, "phone");
            case "AccountHolderFirstNameChanged" ->
                    firstName = requiredText(data, "firstName");
            case "AccountHolderLastNameChanged" ->
                    lastName = requiredText(data, "lastName");
            case "AccountHolderNameChanged" -> {
                firstName = requiredText(data, "givenName");
                lastName = requiredText(data, "familyName");
            }
            default -> throw new IllegalArgumentException(
                    "Unsupported account event type: " + event.eventType());
        }
        sequenceNumber = event.sequenceNumber();
    }

    private void open(JsonNode data) {
        if (sequenceNumber != 0) {
            throw new IllegalArgumentException("AccountOpened can only be the first event");
        }
        customerId = data.hasNonNull("customerId")
                ? requiredText(data, "customerId")
                : requiredText(data, "ownerId");
        currency = requiredText(data, "currency");
        firstName = requiredText(data, "firstName");
        lastName = requiredText(data, "lastName");
        balance = requiredAmount(data, "initialBalance");
        email = optionalText(data, "ownerEmail");
        if (balance.signum() < 0) {
            throw new IllegalArgumentException("Initial balance cannot be negative");
        }
        status = BankAccountState.Status.ACTIVE;
    }

    private void changeBalance(JsonNode data, boolean deposit) {
        ensureOpened();
        String eventCurrency = requiredText(data, "currency");
        if (!currency.equals(eventCurrency)) {
            throw new IllegalArgumentException("Event currency does not match account currency");
        }
        BigDecimal amount = requiredAmount(data, "amount");
        if (amount.signum() <= 0) {
            throw new IllegalArgumentException("Transaction amount must be positive");
        }
        balance = deposit ? balance.add(amount) : balance.subtract(amount);
    }

    private void ensureOpened() {
        if (balance == null) {
            throw new IllegalStateException("Account has not been opened");
        }
    }

    private static BigDecimal requiredAmount(JsonNode data, String field) {
        JsonNode value = data.get(field);
        if (value == null || !value.isNumber()) {
            throw new IllegalArgumentException("Event data must contain numeric " + field);
        }
        return value.decimalValue();
    }

    private static String requiredText(JsonNode data, String field) {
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
}
