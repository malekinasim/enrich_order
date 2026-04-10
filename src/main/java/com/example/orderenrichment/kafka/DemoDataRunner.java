package com.example.orderenrichment.kafka;

import com.example.avro.Order;
import com.example.avro.UserProfile;
import org.springframework.boot.CommandLineRunner;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
public class DemoDataRunner implements CommandLineRunner {

    private final KafkaTemplate<String, UserProfile> userKafkaTemplate;
    private final KafkaTemplate<String, Order> orderKafkaTemplate;

    public DemoDataRunner(KafkaTemplate<String, UserProfile> userKafkaTemplate,
                          KafkaTemplate<String, Order> orderKafkaTemplate) {
        this.userKafkaTemplate = userKafkaTemplate;
        this.orderKafkaTemplate = orderKafkaTemplate;
    }

    @Override
    public void run(String... args) throws Exception {
        UserProfile userProfile = UserProfile.newBuilder()
                .setUserId("U-1")
                .setCountry("Sweden")
                .setFullName("Nasim Maleki")
                .setTier("3")
                .build();

        //userKafkaTemplate.send("users-avro", userProfile.getUserId().toString(), userProfile).get();

        Thread.sleep(1000);

        Order order = Order.newBuilder()
                .setOrderId("ORD-1001")
                .setUserId("U-1")
                .setAmount(245.0)
                .setCurrency("SEK")
                .build();

       // orderKafkaTemplate.send("orders-avro", order.getUserId().toString(), order).get();
    }
}