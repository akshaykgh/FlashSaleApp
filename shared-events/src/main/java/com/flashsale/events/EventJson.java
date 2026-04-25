package com.flashsale.events;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JavaType;
import com.fasterxml.jackson.databind.ObjectMapper;

public final class EventJson {
    private EventJson() {
    }

    public static <T> EventEnvelope<T> readEnvelope(ObjectMapper mapper, String json, Class<T> payloadType) {
        try {
            JavaType type = mapper.getTypeFactory().constructParametricType(EventEnvelope.class, payloadType);
            return mapper.readValue(json, type);
        } catch (Exception e) {
            throw new IllegalArgumentException("Cannot deserialize event envelope", e);
        }
    }

    public static EventEnvelope<?> readEnvelope(ObjectMapper mapper, String json) {
        try {
            return mapper.readValue(json, new TypeReference<>() {
            });
        } catch (Exception e) {
            throw new IllegalArgumentException("Cannot deserialize event envelope", e);
        }
    }

    public static String write(ObjectMapper mapper, Object value) {
        try {
            return mapper.writeValueAsString(value);
        } catch (Exception e) {
            throw new IllegalArgumentException("Cannot serialize event envelope", e);
        }
    }
}
