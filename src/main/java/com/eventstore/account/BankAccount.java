package com.eventstore.account;

import com.fasterxml.jackson.databind.JsonNode;
import com.eventstore.event.StoredEvent;

import java.math.BigDecimal;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

import static com.eventstore.account.AccountEventSchema.requiredText;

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
        return replay(accountId, events, AccountEventSchema.COMPATIBLE);
    }

    public static BankAccount replay(
            UUID accountId, List<StoredEvent> events, AccountEventSchema schema) {
        Objects.requireNonNull(accountId, "accountId");
        Objects.requireNonNull(schema, "schema");
        List<StoredEvent> stream = List.copyOf(events);
        if (stream.isEmpty()) {
            throw new IllegalArgumentException("Cannot replay an empty account stream");
        }

        BankAccount account = new BankAccount(accountId);
        for (StoredEvent event : stream) {
            account.apply(event, schema);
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

    public static BankAccount replayFrom(
            BankAccountState snapshot, List<StoredEvent> tail, AccountEventSchema schema) {
        Objects.requireNonNull(snapshot, "snapshot");
        Objects.requireNonNull(schema, "schema");
        if (snapshot.sequenceNumber() < 1) {
            throw new IllegalArgumentException("A snapshot must include the opening event");
        }
        BankAccount account = new BankAccount(snapshot.accountId());
        account.balance = snapshot.balance();
        account.currency = snapshot.currency();
        account.status = snapshot.status();
        account.customerId = snapshot.customerId();
        account.email = snapshot.email();
        account.phone = snapshot.phone();
        account.firstName = snapshot.firstName();
        account.lastName = snapshot.lastName();
        account.sequenceNumber = snapshot.sequenceNumber();
        for (StoredEvent event : tail) {
            account.apply(event, schema);
        }
        return account;
    }

    private void apply(StoredEvent event, AccountEventSchema schema) {
        Objects.requireNonNull(event, "event");
        if (!accountId.equals(event.aggregateId())) {
            throw new IllegalArgumentException("Event belongs to a different aggregate");
        }
        if (event.sequenceNumber() != sequenceNumber + 1) {
            throw new IllegalArgumentException(
                    "Expected event sequence " + (sequenceNumber + 1)
                            + " but received " + event.sequenceNumber());
        }
        schema.validate(event);
        if (sequenceNumber == 0 && !"AccountOpened".equals(event.eventType())) {
            throw new IllegalArgumentException("The first event must be AccountOpened");
        }

        JsonNode data = Objects.requireNonNull(event.data(), "event data");
        switch (event.eventType()) {
            case "AccountOpened" -> open(event, schema);
            case "MoneyDeposited" -> changeBalance(data, true);
            case "MoneyWithdrawn" -> changeBalance(data, false);
            case "AccountBlocked" -> status = BankAccountState.Status.BLOCKED;
            case "AccountUnblocked" -> status = BankAccountState.Status.ACTIVE;
            case "AccountContactDetailsChanged" -> {
                email = schema.contactEmail(event);
                phone = requiredText(data, "phone");
            }
            case "AccountEmailChanged" -> applyEmailChanged(data);
            case "AccountPhoneChanged" -> applyPhoneChanged(data);
            case "AccountHolderFirstNameChanged" ->
                    firstName = requiredText(data, "firstName");
            case "AccountHolderLastNameChanged" ->
                    lastName = requiredText(data, "lastName");
            case "AccountHolderNameChanged" -> applyHolderNameChanged(data);
            default -> throw new IllegalArgumentException(
                    "Unsupported account event type: " + event.eventType());
        }
        sequenceNumber = event.sequenceNumber();
    }

    private void open(StoredEvent event, AccountEventSchema schema) {
        if (sequenceNumber != 0) {
            throw new IllegalArgumentException("AccountOpened can only be the first event");
        }
        JsonNode data = event.data();
        AccountEventSchema.OpeningHandler handler = schema.openingHandler(event);
        customerId = handler.customerId(data);
        currency = requiredText(data, "currency");
        firstName = requiredText(data, "firstName");
        lastName = requiredText(data, "lastName");
        balance = requiredAmount(data, "initialBalance");
        email = handler.openingEmail(data);
        if (balance.signum() < 0) {
            throw new IllegalArgumentException("Initial balance cannot be negative");
        }
        status = BankAccountState.Status.ACTIVE;
    }

    private void applyEmailChanged(JsonNode data) {
        email = requiredText(data, "email");
    }

    private void applyPhoneChanged(JsonNode data) {
        phone = requiredText(data, "phone");
    }

    private void applyHolderNameChanged(JsonNode data) {
        firstName = requiredText(data, "givenName");
        lastName = requiredText(data, "familyName");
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
}
