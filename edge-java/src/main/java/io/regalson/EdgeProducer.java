package io.regalson.telemetry;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Simulates edge telemetry devices and delivers events to the Python API.
 */
public final class EdgeProducer {

    private static final String BACKEND_URL =
        System.getenv().getOrDefault(
            "EDGE_BACKEND_URL",
            "http://localhost:8000"
        );

    private static final int INTERVAL_MS =
        integerEnv("EDGE_INTERVAL_MS", 250);

    private static final int BATCH_SIZE =
        integerEnv("EDGE_BATCH_SIZE", 20);

    private static final int BUFFER_CAPACITY =
        integerEnv("EDGE_BUFFER_CAPACITY", 2000);

    private static final String INGEST_PATH =
        "/api/v1/telemetry/batch";

    private static final List<String> METRICS = List.of(
        "cpu_usage",
        "memory_usage",
        "latency_ms",
        "temperature_c",
        "packet_loss"
    );

    private static final List<String> DEVICES = List.of(
        "edge-nairobi-01",
        "edge-nairobi-02",
        "edge-mombasa-01",
        "edge-kisumu-01"
    );

    private final Random random = new Random();

    private final BoundedRingBuffer<TelemetryEvent> buffer =
        new BoundedRingBuffer<>(BUFFER_CAPACITY);

    private final HttpClient httpClient = HttpClient.newBuilder()
        .connectTimeout(Duration.ofSeconds(3))
        .build();

    private final ScheduledExecutorService scheduler =
        Executors.newScheduledThreadPool(2);

    private final AtomicBoolean running = new AtomicBoolean(true);

    private long generatedCount = 0;
    private int tick = 0;

    public static void main(String[] args) {
        EdgeProducer producer = new EdgeProducer();
        producer.start();

        Runtime.getRuntime().addShutdownHook(
            new Thread(producer::stop)
        );
    }

    public void start() {
        System.out.println("Reactive Telemetry Edge Producer started.");
        System.out.println("Backend: " + BACKEND_URL);
        System.out.println("Buffer capacity: " + BUFFER_CAPACITY);

        scheduler.scheduleAtFixedRate(
            this::safeGenerate,
            0,
            INTERVAL_MS,
            TimeUnit.MILLISECONDS
        );

        scheduler.scheduleAtFixedRate(
            this::safeFlush,
            1000,
            1000,
            TimeUnit.MILLISECONDS
        );
    }

    private void safeGenerate() {
        if (!running.get()) {
            return;
        }

        try {
            generateTelemetry();
        } catch (Exception exception) {
            System.err.println(
                "Telemetry generation error: " + exception.getMessage()
            );
        }
    }

    private void safeFlush() {
        if (!running.get()) {
            return;
        }

        try {
            flushBatch();
        } catch (Exception exception) {
            System.err.println(
                "Batch delivery error: " + exception.getMessage()
            );
        }
    }

    private void generateTelemetry() {
        tick++;

        for (String device : DEVICES) {
            for (String metric : METRICS) {
                double value = normalValue(metric);

                // Periodically inject a burst to exercise anomaly detection.
                if (tick % 90 == 0 && metric.equals("cpu_usage")) {
                    value = 95 + random.nextDouble() * 5;
                }

                // Gradually increase latency to simulate drift.
                if (tick % 150 < 30 && metric.equals("latency_ms")) {
                    value += (tick % 30) * 8.0;
                }

                Map<String, String> tags = new HashMap<>();
                tags.put("site", "kenya-region");
                tags.put("source", "java-edge");
                tags.put("environment", "simulation");

                TelemetryEvent event = TelemetryEvent.create(
                    device,
                    metric,
                    Math.round(value * 100.0) / 100.0,
                    unitFor(metric),
                    tags
                );

                buffer.offer(event);
                generatedCount++;
            }
        }

        if (generatedCount % 500 == 0) {
            System.out.printf(
                "Generated=%d buffered=%d dropped=%d%n",
                generatedCount,
                buffer.size(),
                buffer.droppedCount()
            );
        }
    }

    private double normalValue(String metric) {
        return switch (metric) {
            case "cpu_usage" ->
                clamp(35 + random.nextGaussian() * 8, 5, 100);

            case "memory_usage" ->
                clamp(55 + random.nextGaussian() * 6, 10, 100);

            case "latency_ms" ->
                clamp(80 + random.nextGaussian() * 15, 5, 1500);

            case "temperature_c" ->
                clamp(48 + random.nextGaussian() * 4, 10, 110);

            case "packet_loss" ->
                clamp(Math.abs(random.nextGaussian() * 0.4), 0, 100);

            default -> random.nextDouble() * 100;
        };
    }

    private String unitFor(String metric) {
        return switch (metric) {
            case "cpu_usage", "memory_usage", "packet_loss" -> "%";
            case "latency_ms" -> "ms";
            case "temperature_c" -> "°C";
            default -> "";
        };
    }

    private double clamp(double value, double minimum, double maximum) {
        return Math.max(minimum, Math.min(maximum, value));
    }

    private void flushBatch() {
        List<TelemetryEvent> batch = buffer.drain(BATCH_SIZE);

        if (batch.isEmpty()) {
            return;
        }

        String payload = buildBatchJson(batch);

        HttpRequest request = HttpRequest.newBuilder()
            .uri(URI.create(BACKEND_URL + INGEST_PATH))
            .timeout(Duration.ofSeconds(5))
            .header("Content-Type", "application/json")
            .POST(HttpRequest.BodyPublishers.ofString(payload))
            .build();

        try {
            HttpResponse<String> response = httpClient.send(
                request,
                HttpResponse.BodyHandlers.ofString()
            );

            if (response.statusCode() >= 200 &&
                response.statusCode() < 300) {

                System.out.printf(
                    "Delivered batch=%d status=%d remaining=%d%n",
                    batch.size(),
                    response.statusCode(),
                    buffer.size()
                );

            } else {
                System.err.printf(
                    "Backend rejected batch. status=%d body=%s%n",
                    response.statusCode(),
                    response.body()
                );

                requeue(batch);
            }

        } catch (Exception exception) {
            System.err.println(
                "Backend unavailable; re-queueing batch: "
                + exception.getMessage()
            );

            requeue(batch);
        }
    }

    private void requeue(List<TelemetryEvent> batch) {
        // Preserve event delivery where possible. The bounded buffer will
        // discard oldest records if it is already full.
        for (TelemetryEvent event : batch) {
            buffer.offer(event);
        }
    }

    private String buildBatchJson(List<TelemetryEvent> batch) {
        StringBuilder json = new StringBuilder("{\"events\":[");

        for (int index = 0; index < batch.size(); index++) {
            if (index > 0) {
                json.append(",");
            }

            json.append(batch.get(index).toJson());
        }

        json.append("]}");
        return json.toString();
    }

    public void stop() {
        if (!running.compareAndSet(true, false)) {
            return;
        }

        System.out.println("Stopping edge producer...");

        scheduler.shutdown();

        try {
            if (!scheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                scheduler.shutdownNow();
            }
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            scheduler.shutdownNow();
        }

        // Attempt a final flush of buffered events.
        while (!buffer.isEmpty()) {
            flushBatch();
        }

        System.out.printf(
            "Stopped. Generated=%d dropped=%d%n",
            generatedCount,
            buffer.droppedCount()
        );
    }

    private static int integerEnv(String key, int fallback) {
        try {
            return Integer.parseInt(
                System.getenv().getOrDefault(key, String.valueOf(fallback))
            );
        } catch (NumberFormatException exception) {
            return fallback;
        }
    }
}
