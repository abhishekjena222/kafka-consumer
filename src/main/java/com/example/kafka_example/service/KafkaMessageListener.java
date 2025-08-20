package com.example.kafka_example.service;

import com.example.kafka_example.model.User;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.TopicPartition;
import org.springframework.stereotype.Service;

import java.util.Map;

@Slf4j
@Service
public class KafkaMessageListener {

    ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    @KafkaListener(topics = "martinsAbhi", groupId = "ShivaAbhi")
    public void consume1(String message){
        log.info("consumer 1 consume the message = [{}]",message);
    }


    @KafkaListener(topics = "library", groupId = "NewLibrary", topicPartitions = {@TopicPartition(topic = "library", partitions = {"2","1"})})
    public void consumeLibraryUser(String raw) {
        log.info("library consume the message = [{}]", raw);
        try {
            User user = OBJECT_MAPPER.readValue(raw, User.class);
            log.info("Data after parsing: {}",user);
        } catch (JsonProcessingException e) {
            log.error("Exception: {}",e.getMessage());
            throw new RuntimeException(e);
        }

    }


}
