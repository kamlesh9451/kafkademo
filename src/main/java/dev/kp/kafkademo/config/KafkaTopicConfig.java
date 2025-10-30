package dev.kp.kafkademo.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class KafkaTopicConfig {

    @Bean
    public NewTopic orders() {
        return new NewTopic("orders", 2, (short) 3);
    }

    @Bean
    public NewTopic logs() {
        return new NewTopic("logs", 2, (short) 3);
    }

    @Bean
    public NewTopic chats() {
        return new NewTopic("chats", 2, (short) 3);
    }
}
