package dev.kp.kafkademo.producer;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

@Service
public class Producer {

    private final KafkaTemplate<String, String> kafkaTemplate;

    public Producer(KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void sendMessage(String topic , String key, String value) {
        kafkaTemplate.send(topic, key, value);
    }

    public CompletableFuture<SendResult<String, String>> sendMessageWithoutKey(String topic, String value) {
       return kafkaTemplate.send(topic, value);
    }

    public void sendMessageUsingPartition(String topic, Integer partition, String key, String value) {
        kafkaTemplate.send(topic, partition, key, value);
    }

}
