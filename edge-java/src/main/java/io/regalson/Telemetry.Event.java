package io.regalson.telemetry;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

public record TelemetryEvent(
    String event_id,
    String device_id,
    String metric,
    double value,
    String unit,
    String timestamp,
    Map<String, String> tags
) {

    public static TelemetryEvent create(
        String deviceId,
        String metric,
        double value,
        String unit,
        Map<String, String> tags
    ) {
        return new TelemetryEvent(
            UUID.randomUUID().toString(),
            deviceId,
            metric,
            value,
            unit,
            Instant.now().toString(),
            tags
        );
    }

    /**
     * Serialises the event into the JSON contract expected by FastAPI.
     */
    public String toJson() {
        return """
            {
              "event_id": "%s",
              "device_id": "%s",
              "metric": "%s",
              "value": %s,
              "unit": "%s",
              "timestamp": "%s",
              "tags": %s
            }
            """.formatted(
                escape(event_id),
                escape(device_id),
                escape(metric),
                Double.toString(value),
                escape(unit),
                escape(timestamp),
                tagsToJson(tags)
            );
    }

    private static String tagsToJson(Map<String, String> tags) {
        if (tags == null || tags.isEmpty()) {
            return "{}";
        }

        StringBuilder json = new StringBuilder("{");
        boolean first = true;

        for (Map.Entry<String, String> entry : tags.entrySet()) {
            if (!first) {
                json.append(",");
            }

            json.append("\"")
                .append(escape(entry.getKey()))
                .append("\":\"")
                .append(escape(entry.getValue()))
                .append("\"");

            first = false;
        }

        json.append("}");
        return json.toString();
    }

    private static String escape(String value) {
        if (value == null) {
            return "";
        }

        return value
            .replace("\\", "\\\\")
            .replace("\"", "\\\"")
            .replace("\n", "\\n")
            .replace("\r", "\\r")
            .replace("\t", "\\t");
    }
}
