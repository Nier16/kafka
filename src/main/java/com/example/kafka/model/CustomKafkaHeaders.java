package com.example.kafka.model;

import lombok.AllArgsConstructor;

@AllArgsConstructor
public enum CustomKafkaHeaders {
    X_RETRY_COUNT("x-retry-count"), X_ERROR_MESSAGE("x-error-message");

    private final String value;

    public String getValue() {
        return value;
    }
}
