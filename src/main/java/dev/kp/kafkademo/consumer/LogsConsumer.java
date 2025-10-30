package dev.kp.kafkademo.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
public class LogsConsumer
{

    @KafkaListener(topics = "logs", groupId = "logsGroup")
    public void listenLogs1(ConsumerRecord<String, String> record) {
        System.out.printf("logsGroup | Partition: %d | Key: %s | Value: %s%n",
                record.partition(), record.key(), record.value());
    }

    @KafkaListener(topics = "logs", groupId = "logsGroup")
    public void listenLogs2(ConsumerRecord<String, String> record) {
        System.out.printf("logsGroup | Partition: %d | Key: %s | Value: %s%n",
                record.partition(), record.key(), record.value());
    }
}
