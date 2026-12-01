package com.example.eventstore;

public final class UpcastingException extends RuntimeException {
    public UpcastingException(String message) {
        super(message);
    }
}
