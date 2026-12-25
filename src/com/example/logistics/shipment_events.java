package com.example.logistics;

public final class shipment_events {
    private shipment_events() {}

    public record ProofOfDelivery(String fileId, String sha256) {}

    public record ShipmentEvent(
            String eventId,
            String shipmentId,
            String status,
            ProofOfDelivery proofOfDelivery,
            String exceptionCode) {}

    public record ShipmentJob(String messageId, ShipmentEvent event) {}
}
