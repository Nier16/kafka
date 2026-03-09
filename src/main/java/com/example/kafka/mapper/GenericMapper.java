package com.example.kafka.mapper;

import com.example.kafka.exception.ConfigurationException;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Component;

@Component
public class GenericMapper {
    private final ObjectMapper objectMapper = new ObjectMapper();

    public <T> T map(Object from, Class<T> to) {
        try {
            return objectMapper.readValue(objectMapper.writeValueAsString(from), to);
        } catch (JsonProcessingException e) {
            throw new ConfigurationException("Object with class %s can't be casted to class %s".formatted(from.getClass().getSimpleName(), to.getSimpleName()), e);
        }
    }
}
