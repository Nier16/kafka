package com.example.kafka.service;

import com.example.kafka.kafka.consumer.NewReclamationConsumer;
import com.example.kafka.kafka.producer.KafkaGenericProducer;
import com.example.kafka.model.Reclamation;
import com.example.kafka.repository.ReclamationRepository;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.UUID;

@Service
public class ReclamationService {
    private final KafkaGenericProducer kafkaProducer;
    private final NewReclamationConsumer newReclamationConsumer;
    private final String newReclamationTopic;
    private final String updateReclamationTopic;
    private final ReclamationRepository repository;

    public ReclamationService(KafkaGenericProducer kafkaProducer,
                              NewReclamationConsumer newReclamationConsumer,
                              ReclamationRepository repository,
                              @Value("${kafka.new-reclamation.topic}") String newReclamationTopic,
                              @Value("${kafka.updated-reclamation.topic}") String updateReclamationTopic
    ) {
        this.kafkaProducer = kafkaProducer;
        this.newReclamationConsumer = newReclamationConsumer;
        this.repository = repository;
        this.newReclamationTopic = newReclamationTopic;
        this.updateReclamationTopic = updateReclamationTopic;
    }

    public Reclamation createReclamation(Reclamation reclamation) {
        reclamation.setUuid(UUID.randomUUID().toString());
        this.kafkaProducer.sendToMain(newReclamationTopic, reclamation, reclamation.getUuid());
        return reclamation;
    }

    public List<Reclamation> getNewReclamations() {
        return newReclamationConsumer.pollMessagesAndCommit();
    }

    public void rpaUpdateReclamation(List<Reclamation> reclamations) {
        for (var reclamation : reclamations) {
            kafkaProducer.sendToMain(updateReclamationTopic, reclamation, reclamation.getUuid());
        }
    }

    public void mockSave(Reclamation reclamation) {
        this.repository.save(reclamation);
    }
}
