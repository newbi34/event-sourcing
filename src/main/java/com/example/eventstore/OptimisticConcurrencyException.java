package com.example.eventstore;

public final class OptimisticConcurrencyException extends RuntimeException {
    public OptimisticConcurrencyException(long expectedSequenceNumber, long actualSequenceNumber) {
        super("Expected aggregate sequence " + expectedSequenceNumber
                + " but found " + actualSequenceNumber);
    }
}
