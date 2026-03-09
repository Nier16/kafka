package com.example.kafka.kafka.consumer;

import com.example.kafka.kafka.producer.KafkaGenericProducer;
import com.example.kafka.model.Reclamation;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestTemplate;

@Component
public class UpdatedReclamationConsumer {

    private final KafkaGenericProducer kafkaProducer;
    private final String retryTopic;
    private final String dlsTopic;
    private final Integer retryDelay;
    private final RestTemplate restTemplate = new RestTemplate();
    private final ObjectMapper objectMapper = new ObjectMapper();

    public UpdatedReclamationConsumer(KafkaGenericProducer kafkaProducer,
                                      @Value("${kafka.updated-reclamation.retry.topic}") String retryTopic,
                                      @Value("${kafka.updated-reclamation.dls.topic}") String dlsTopic,
                                      @Value("${kafka.retry.delay}") Integer retryDelay) {
        this.kafkaProducer = kafkaProducer;
        this.retryTopic = retryTopic;
        this.dlsTopic = dlsTopic;
        this.retryDelay = retryDelay;
    }

    @KafkaListener(
            topics = "${kafka.updated-reclamation.topic}",
            groupId = "${kafka.updated-reclamation.group.id}",
            containerFactory = "singleFactory"
    )
    public void onMessage(ConsumerRecord<String, Object> record, Acknowledgment ack) {
        try {
            mockCreate(readValue((String) record.value()));
            ack.acknowledge();
        } catch (Exception e) {
            kafkaProducer.sendToRetry(retryTopic, record, e);
            ack.acknowledge();
        }
    }

    @KafkaListener(
            topics = "${kafka.updated-reclamation.retry.topic}",
            groupId = "${kafka.updated-reclamation.retry.group.id}",
            containerFactory = "singleFactory"
    )
    public void onRetryMessage(ConsumerRecord<String, Object> record, Acknowledgment ack) {
        try {
            Thread.sleep(retryDelay);
            mockCreate(readValue((String) record.value()));
            ack.acknowledge();
        } catch (Exception e) {
            kafkaProducer.sendToRetry(retryTopic, dlsTopic, record, e);
            ack.acknowledge();
        }
    }


    private void mockCreate(Reclamation reclamation) {
        final var res = restTemplate.postForEntity("http://localhost:8080/reclamation/mock-create", reclamation, Void.class);
        if (!res.getStatusCode().is2xxSuccessful()) {
            throw new RuntimeException("there were an error calling the api");
        }
    }

    private Reclamation readValue(String value) {
        try {
            return objectMapper.readValue(value, new TypeReference<>() {
            });
        } catch (JsonProcessingException e) {
            throw new RuntimeException(e);
        }
    }
}
