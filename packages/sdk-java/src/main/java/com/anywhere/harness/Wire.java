package com.anywhere.code.harness;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.net.ProtocolException;

final class Wire {
    static final ObjectMapper JSON = new ObjectMapper()
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .enable(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY);

    private Wire() {}

    static ObjectNode parse(byte[] bytes) throws ProtocolException {
        try {
            if (JSON.readTree(bytes) instanceof ObjectNode object) return object;
        } catch (IOException ignored) {
            // Jackson diagnostics may include parts of the original payload.
        }
        throw new ProtocolException("Expected a JSON object from Anywhere Harness");
    }

    static String text(JsonNode object, String name) throws ProtocolException {
        String value = object.path(name).textValue();
        if (value == null || value.isBlank()) throw new ProtocolException("Missing or invalid " + name);
        return value;
    }

    static void expect(JsonNode object, String name, String expected) throws ProtocolException {
        if (!expected.equals(text(object, name))) throw new ProtocolException("Unexpected " + name);
    }

    static String required(String value, String name) {
        if (value == null || value.isBlank()) throw new IllegalArgumentException(name + " is required");
        return value;
    }
}
