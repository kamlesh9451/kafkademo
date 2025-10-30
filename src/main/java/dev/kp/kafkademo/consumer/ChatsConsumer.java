package dev.kp.kafkademo.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
public class ChatsConsumer {

    @KafkaListener(topics = "chats", groupId = "chatsGroup")
    public void listenOrders1(ConsumerRecord<String, String> record) {
        System.out.printf("chatsGroup | Partition: %d | Key: %s | Value: %s%n",
                record.partition(), record.key(), record.value());
    }

    @KafkaListener(topics = "chats", groupId = "chatsGroup")
    public void listenOrders2(ConsumerRecord<String, String> record) {
        System.out.printf("chatsGroup | Partition: %d | Key: %s | Value: %s%n",
                record.partition(), record.key(), record.value());
    }
}
