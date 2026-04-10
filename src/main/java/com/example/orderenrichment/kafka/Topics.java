package com.example.orderenrichment.kafka;
public final class Topics {
    private Topics() {}

    public static final String ORDERS = "orders-avro";
    public static final String USERS = "users-avro";
    public static final String ENRICHED_ORDERS = "orders-enriched-json";
    public static final String DLT = "orders-poison-pill-dlt";
}