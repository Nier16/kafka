package com.example.kafka.kafka.consumer;

import com.example.kafka.exception.ConfigurationException;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.springframework.kafka.core.ConsumerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public class ManualKafkaConsumer<T> {

    protected final ConsumerFactory<String, String> consumerFactory;
    protected final String topic;
    protected final String groupId;
    protected final String clientIdSuffix;
    protected final ObjectMapper objectMapper = new ObjectMapper();
    protected final Class<T> tClass;

    public ManualKafkaConsumer(ConsumerFactory<String, String> consumerFactory, Class<T> tClass, String topic, String groupId, String clientIdSuffix) {
        this.consumerFactory = consumerFactory;
        this.topic = topic;
        this.groupId = groupId;
        this.clientIdSuffix = clientIdSuffix;
        this.tClass = tClass;
    }

    public List<T> pollMessagesAndCommit() {
        try (Consumer<String, String> consumer = consumerFactory.createConsumer(groupId, clientIdSuffix)) {
            consumer.subscribe(Collections.singletonList(this.topic));
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(5));

            List<T> messages = new ArrayList<>();
            for (ConsumerRecord<String, String> record : records) {
                messages.add(readValue(record.value()));
            }
            try {
                consumer.commitSync();
                return messages;
            } catch (Exception e) {
                throw new RuntimeException("Could not commit to Kafka", e);
            }
        }
    }

    private T readValue(String value) {
        try {
            return objectMapper.readValue(value, tClass);
        } catch (JsonProcessingException e) {
            throw new ConfigurationException("%s could not parse the value %s to the desired object".formatted(this.getClass().getSimpleName(), value), e);
        }
    }
}
