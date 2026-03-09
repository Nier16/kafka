package com.example.kafka.kafka.producer;

import com.example.kafka.exception.ConfigurationException;
import com.example.kafka.model.CustomKafkaHeaders;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Service
@Slf4j
public class KafkaGenericProducer {
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final Integer maxRetryAttempt;
    private final ObjectMapper objectMapper = new ObjectMapper();

    public KafkaGenericProducer(KafkaTemplate<String, Object> kafkaTemplate, @Value("${kafka.retry.max.attempt}") Integer maxAttempt) {
        this.kafkaTemplate = kafkaTemplate;
        this.maxRetryAttempt = maxAttempt;
    }

    public <T> void sendToMain(String topic, T payload, String key) {
        Message<String> message = MessageBuilder
                .withPayload(writeAsString(payload))
                .setHeader(KafkaHeaders.KEY, key)
                .setHeader(KafkaHeaders.TOPIC, topic)
                .setHeader(CustomKafkaHeaders.X_RETRY_COUNT.getValue(), "0")
                .build();
        try {
            kafkaTemplate.send(message).get(5, TimeUnit.SECONDS);
        } catch (InterruptedException | ExecutionException | TimeoutException e) {
            throw new RuntimeException("Error While sending message to the main topic");
        }
    }

    public <T> void sendToRetry(String retryTopic, ConsumerRecord<String, T> record, Exception ex) {
        this.sendToRetry(retryTopic, getRetryCount(record) + 1, record, readHeader(record, KafkaHeaders.KEY).orElse(null), ex);
    }

    public <T> void sendToRetry(String retryTopic, ConsumerRecord<String, T> record, String key, Exception ex) {
        this.sendToRetry(retryTopic, getRetryCount(record) + 1, record, key, ex);
    }

    public <T> void sendToRetry(String retryTopic, String dlsTopic, ConsumerRecord<String, T> record, Exception ex) {
        int nextRetry = getRetryCount(record) + 1;
        if (nextRetry > this.maxRetryAttempt) {
            sendToDls(dlsTopic, record.value(), readHeader(record, KafkaHeaders.KEY).orElse(null), nextRetry - 1, ex.getMessage());
        } else {
            sendToRetry(retryTopic, nextRetry, record, readHeader(record, KafkaHeaders.KEY).orElse(null), ex);
        }
    }

    private <T> void sendToRetry(String retryTopic, int nextRetry, ConsumerRecord<String, T> record, String key, Exception ex) {
        Message<?> message = MessageBuilder
                .withPayload(writeAsString(record.value()))
                .setHeader(KafkaHeaders.TOPIC, retryTopic)
                .setHeader(KafkaHeaders.KEY, key)
                .setHeader(CustomKafkaHeaders.X_RETRY_COUNT.getValue(), String.valueOf(nextRetry))
                .setHeader(CustomKafkaHeaders.X_ERROR_MESSAGE.getValue(), ex.getMessage())
                .build();
        try {
            kafkaTemplate.send(message).get(5, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new RuntimeException("Failed to move message to retry topic", e);
        }
    }

    public <T> void sendToDls(String dlsTopic, ConsumerRecord<String, T> record, Exception ex) {
        this.sendToDls(dlsTopic, record.value(), readHeader(record, KafkaHeaders.KEY).orElse(null), getRetryCount(record), ex.getMessage());
    }

    public <T> void sendToDls(String dlsTopic, ConsumerRecord<String, T> record) {
        this.sendToDls(
                dlsTopic,
                record.value(),
                readHeader(record, KafkaHeaders.KEY).orElse(null),
                getRetryCount(record),
                readHeader(record, CustomKafkaHeaders.X_ERROR_MESSAGE.getValue()).orElse("")
        );
    }

    public <T> void sendToDls(String dlsTopic, T payload, String key, int retry, String errorMessage) {
        this.sendToDls(dlsTopic, writeAsString(payload), key, retry, errorMessage);
    }


    public <T> void sendToDls(String dlsTopic, String payload, String key, int retry, String errorMessage) {
        Message<String> message = MessageBuilder
                .withPayload(writeAsString(payload))
                .setHeader(KafkaHeaders.TOPIC, dlsTopic)
                .setHeader(KafkaHeaders.KEY, key)
                .setHeader(CustomKafkaHeaders.X_RETRY_COUNT.getValue(), String.valueOf(retry))
                .setHeader(CustomKafkaHeaders.X_ERROR_MESSAGE.getValue(), errorMessage)
                .build();
        try {
            kafkaTemplate.send(message).get(5, TimeUnit.SECONDS);
        } catch (InterruptedException | ExecutionException | TimeoutException e) {
            throw new RuntimeException("Error While sending message to the main topic");
        }
    }

    public Optional<String> readHeader(ConsumerRecord<?, ?> record, String header) {
        return Optional.ofNullable(record.headers().lastHeader(header))
                .map(Header::value)
                .map(h -> new String(h, StandardCharsets.UTF_8));
    }

    public int getRetryCount(ConsumerRecord<?, ?> record) {
        try {
            return readHeader(record, CustomKafkaHeaders.X_RETRY_COUNT.getValue()).map(Integer::valueOf).orElse(0);
        } catch (Exception e) {
            return 0;
        }
    }

    private <T> String writeAsString(T object) {
        try {
            return objectMapper.writeValueAsString(object);
        } catch (JsonProcessingException e) {
            throw new ConfigurationException("could not write %s as string".formatted(object.toString()), e);
        }
    }
}
