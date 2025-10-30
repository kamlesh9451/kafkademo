package dev.kp.kafkademo;

import dev.kp.kafkademo.producer.Producer;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.support.SendResult;

import java.util.concurrent.CompletableFuture;

@SpringBootApplication
public class KafkademoApplication implements CommandLineRunner {

    private final Producer producer;

    public KafkademoApplication(Producer producer) {
        this.producer = producer;
    }

    public static void main(String[] args) {
        SpringApplication.run(KafkademoApplication.class, args);
    }

    @Override
    public void run(String... args) throws Exception {
        for (int i = 1; i <= 100; i++) {

            //same key messages will goto to same partition of orders topic

            if(i%2 == 0) {
                producer.sendMessage("orders","key1" , "order" + i);
            } else {
                producer.sendMessage("orders","key2" , "order" + i);
            }


        }
        for (int i = 1; i <= 100; i++) {
            //key is blank so random distribution in partitions
            CompletableFuture<SendResult<String, String>> future = producer.sendMessageWithoutKey("logs" , "log" + i);
            System.out.println("🔥 Sender running on thread: " + Thread.currentThread().getName());


            future.whenComplete((result, ex) -> {
                System.out.println("🔥 Callback running on thread: " + Thread.currentThread().getName());

                if (ex == null) {
                    System.out.println("✅ Message sent successfully to topic below is acknowledgement:" + "\n"+
                            " topic: " + result.getRecordMetadata().topic() + "\n" +
                            " partition: " + result.getRecordMetadata().partition() +"\n"+
                            " value: " + result.getProducerRecord().value() +"\n"+
                            " offset: " + result.getRecordMetadata().offset());
                } else {
                    System.err.println("❌ Failed to send message: " + ex.getMessage());
                }
            });
        }

        for (int i = 1; i <= 100; i++) {
            //with partition explicit
            if(i%2 == 0) {
                producer.sendMessageUsingPartition("chats" , 0, "key", "chat" + i);
            } else {
                producer.sendMessageUsingPartition("chats" , 1, "key", "chat" + i);

            }

        }


    }
}
