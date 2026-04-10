package com.example.orderenrichment.config;

import com.example.avro.Order;
import com.example.avro.UserProfile;
import com.example.orderenrichment.kafka.Topics;
import com.example.orderenrichment.model.mapper.JoltTransformer;
import io.confluent.kafka.streams.serdes.avro.SpecificAvroSerde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.*;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;

@Configuration
public class StreamsTopologyConfig {

    @Bean
    public KStream<String, String> orderEnrichmentStream(StreamsBuilder builder,
                                                         JoltTransformer joltTransformer) {

        Map<String, String> serdeConfig = new HashMap<>();
        serdeConfig.put("schema.registry.url", "http://localhost:8081");

        SpecificAvroSerde<Order> orderSerde = new SpecificAvroSerde<>();
        orderSerde.configure(serdeConfig, false);

        SpecificAvroSerde<UserProfile> userSerde = new SpecificAvroSerde<>();
        userSerde.configure(serdeConfig, false);

        KStream<String, Order> orders =
                builder.stream(Topics.ORDERS, Consumed.with(Serdes.String(), orderSerde));

        KTable<String, UserProfile> users =
                builder.table(Topics.USERS, Consumed.with(Serdes.String(), userSerde));

        KStream<String, String> enrichedJson =
                orders.leftJoin(users,
                        (order, profile) -> {
                            Map<String, Object> map = new LinkedHashMap<>();
                            map.put("orderId", order.getOrderId().toString());
                            map.put("userId", order.getUserId().toString());
                            map.put("amount", order.getAmount());
                            map.put("currency", order.getCurrency() == null ? "SEK" : order.getCurrency().toString());

                            if (profile != null) {
                                map.put("fullName", profile.getFullName().toString());
                                map.put("tier", profile.getTier() == null ? "STANDARD" : profile.getTier().toString());
                                map.put("country", profile.getCountry() == null ? "SE" : profile.getCountry().toString());
                            } else {
                                map.put("fullName", "UNKNOWN");
                                map.put("tier", "STANDARD");
                                map.put("country", "SE");
                            }

                            return joltTransformer.transformToJson(map);
                        },
                        Joined.with(Serdes.String(), orderSerde, userSerde)
                );

        enrichedJson.to(Topics.ENRICHED_ORDERS, Produced.with(Serdes.String(), Serdes.String()));

        return enrichedJson;
    }
}