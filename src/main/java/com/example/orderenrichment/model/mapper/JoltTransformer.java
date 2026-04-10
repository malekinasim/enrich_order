package com.example.orderenrichment.model.mapper;

import com.bazaarvoice.jolt.Chainr;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.core.io.ClassPathResource;
import org.springframework.stereotype.Component;

import java.io.InputStream;
import java.util.List;
import java.util.Map;

@Component
public class JoltTransformer {

    private final Chainr chainr;
    private final ObjectMapper objectMapper = new ObjectMapper();

    public JoltTransformer() throws Exception {
        try (InputStream is = new ClassPathResource("jolt/enriched-order-spec.json").getInputStream()) {
            List<Object> spec = objectMapper.readValue(is, List.class);
            this.chainr = Chainr.fromSpec(spec);
        }
    }

    public String transformToJson(Map<String, Object> input) {
        Object out = chainr.transform(input);
        try {
            return objectMapper.writeValueAsString(out);
        } catch (Exception e) {
            throw new RuntimeException("Failed to serialize transformed JSON", e);
        }
    }
}