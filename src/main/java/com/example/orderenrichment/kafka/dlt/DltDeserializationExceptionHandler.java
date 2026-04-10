package com.example.orderenrichment.kafka.dlt;

import com.example.orderenrichment.kafka.Topics;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.streams.errors.DeserializationExceptionHandler;
import org.apache.kafka.streams.processor.ProcessorContext;

import java.util.HashMap;
import java.util.Map;

public class DltDeserializationExceptionHandler implements DeserializationExceptionHandler {

    private KafkaProducer<byte[], byte[]> producer;

    @Override
    public void configure(Map<String, ?> configs) {
        Map<String, Object> props = new HashMap<>();
        props.put("bootstrap.servers", configs.get("bootstrap.servers"));
        props.put("key.serializer", ByteArraySerializer.class.getName());
        props.put("value.serializer", ByteArraySerializer.class.getName());
        this.producer = new KafkaProducer<>(props);
    }

    @Override
    public DeserializationHandlerResponse handle(ProcessorContext context,
                                                 ConsumerRecord<byte[], byte[]> record,
                                                 Exception exception) {
        try {
            ProducerRecord<byte[], byte[]> dltRecord =
                    new ProducerRecord<>(Topics.DLT, record.key(), record.value());
            dltRecord.headers().add("error.class", exception.getClass().getName().getBytes());
            dltRecord.headers().add("error.message", String.valueOf(exception.getMessage()).getBytes());
            producer.send(dltRecord);
        } catch (Exception ignored) {
        }

        return DeserializationHandlerResponse.CONTINUE;
    }
}