package dev.kp.kafkademo.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
public class OrderConsumer {

    @KafkaListener(topics = "orders", groupId = "ordersGroup")
    public void listenOrders1(ConsumerRecord<String, String> record) {
        System.out.printf("ordersGroup | Partition: %d | Key: %s | Value: %s%n",
                record.partition(), record.key(), record.value());
    }

    @KafkaListener(topics = "orders", groupId = "ordersGroup")
    public void listenOrders2(ConsumerRecord<String, String> record) {
        System.out.printf("ordersGroup | Partition: %d | Key: %s | Value: %s%n",
                record.partition(), record.key(), record.value());
    }
}
