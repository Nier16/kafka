package com.example.kafka.kafka.consumer;

import com.example.kafka.model.Reclamation;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.stereotype.Service;

@Service
public class NewReclamationConsumer extends ManualKafkaConsumer<Reclamation> {
    public NewReclamationConsumer(
            ConsumerFactory<String, String> defaultConsumerFactory,
            @Value("${kafka.new-reclamation.topic}") String topic,
            @Value("${kafka.new-reclamation.group.id}") String groupId
    ) {
        super(defaultConsumerFactory, Reclamation.class, topic, groupId, "client-id");
    }
}
