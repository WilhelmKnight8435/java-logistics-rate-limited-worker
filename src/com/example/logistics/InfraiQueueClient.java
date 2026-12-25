package com.example.logistics;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;

import com.example.logistics.shipment_events.ShipmentJob;
import com.example.logistics.queue_worker.QueuePort;

public final class InfraiQueueClient implements QueuePort {
    private static final String BASE = "https://api.infrai.cc";
    private final HttpClient http;
    private final String key;

    public InfraiQueueClient() {
        key = System.getenv("INFRAI_API_KEY");
        if (key == null || key.isBlank()) throw new IllegalStateException("INFRAI_API_KEY is required");
        http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
    }

    public void createQueue(String name) {
        call("POST", "/v1/queue/create", "{\"name\":" + quote(name) + "}");
    }

    public void publish(String queue, ShipmentJob job) {
        // queue.publish is POST /v1/queue/publish.
        var e = job.event();
        String payload = "{\"event_id\":" + quote(e.eventId()) + ",\"shipment_id\":" + quote(e.shipmentId())
                + ",\"status\":" + quote(e.status()) + ",\"file_id\":" + quote(e.proofOfDelivery().fileId())
                + ",\"sha256\":" + quote(e.proofOfDelivery().sha256()) + "}";
        call("POST", "/v1/queue/publish", "{\"queue\":" + quote(queue) + ",\"payload\":" + quote(payload) + "}");
    }

    @Override public List<ShipmentJob> consume(String queue, int maxMessages, int visibilityTimeoutSeconds) {
        call("POST", "/v1/queue/consume", "{\"queue\":" + quote(queue) + ",\"max_messages\":" + maxMessages
                + ",\"visibility_timeout\":" + visibilityTimeoutSeconds + "}");
        return List.of();
    }

    @Override public void ack(String queue, String messageId) {
        call("POST", "/v1/queue/ack", "{\"queue\":" + quote(queue) + ",\"message_id\":" + quote(messageId) + "}");
    }

    @Override public void nack(String queue, String messageId) {
        call("POST", "/v1/queue/nack", "{\"queue\":" + quote(queue) + ",\"message_id\":" + quote(messageId) + "}");
    }

    private String call(String method, String path, String json) {
        for (int attempt = 0; attempt < 4; attempt++) {
            try {
                HttpRequest request = HttpRequest.newBuilder(URI.create(BASE + path))
                        .timeout(Duration.ofSeconds(30)).header("Authorization", "Bearer " + key)
                        .header("Content-Type", "application/json").method(method, HttpRequest.BodyPublishers.ofString(json)).build();
                HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
                String body = response.body();
                if (!body.contains("\"ok\":true")) throw new IllegalStateException("Infrai error: " + body);
                if (response.statusCode() == 429 && attempt < 3) {
                    Thread.sleep(retryDelay(response, attempt));
                    continue;
                }
                if (response.statusCode() >= 500) throw new IllegalStateException("Infrai transport status " + response.statusCode());
                return body;
            } catch (IOException | InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Queue request failed", e);
            }
        }
        throw new IllegalStateException("Queue request retry limit reached");
    }

    private long retryDelay(HttpResponse<String> response, int attempt) {
        return response.headers().firstValue("Retry-After").map(Long::parseLong).orElse(1L << attempt) * 1000L;
    }

    private static String quote(String value) {
        return "\"" + value.replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
    }
}
