package com.eventstore.account;

import java.math.BigDecimal;
import java.util.UUID;

public record BankAccountState(
        UUID accountId,
        BigDecimal balance,
        String currency,
        Status status,
        String customerId,
        String email,
        String phone,
        String firstName,
        String lastName,
        long sequenceNumber) {

    public enum Status {
        ACTIVE,
        BLOCKED
    }
}
