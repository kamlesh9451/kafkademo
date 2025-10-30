package dev.kp.kafkademo.consumer;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Service;

@Service
public class LogsAndChatConsumer {

    @KafkaListener(
            groupId = "multi-topic-group",
            topics = {"logs", "chats"}
    )
    public void listen(String message, @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {
        System.out.println("Received message: " + message + " from topic: " + topic);
    }
}
