package com.example.logistics;

import java.util.ArrayDeque;
import java.util.List;
import java.util.Queue;

import com.example.logistics.shipment_events.ProofOfDelivery;
import com.example.logistics.shipment_events.ShipmentEvent;
import com.example.logistics.shipment_events.ShipmentJob;
import com.example.logistics.queue_worker.QueuePort;
import com.example.logistics.queue_worker.Worker;

public final class LogisticsWorkerDemo {
    public static void main(String[] args) {
        Queue<ShipmentJob> jobs = new ArrayDeque<>();
        jobs.add(job("m-101", "evt-101", "shp-44"));
        Worker worker = new Worker(new LocalQueue(jobs), "shipment-events", 2, 30);
        System.out.println(worker.pollOnce());
    }

    private static ShipmentJob job(String messageId, String eventId, String shipmentId) {
        return new ShipmentJob(messageId, new ShipmentEvent(eventId, shipmentId, "DELIVERED", new ProofOfDelivery("pod-44", "abc123"), null));
    }

    private static final class LocalQueue implements QueuePort {
        private final Queue<ShipmentJob> jobs;
        LocalQueue(Queue<ShipmentJob> jobs) { this.jobs = jobs; }
        public List<ShipmentJob> consume(String queue, int max, int timeout) { return List.copyOf(jobs); }
        public void ack(String queue, String id) { jobs.removeIf(j -> j.messageId().equals(id)); }
        public void nack(String queue, String id) { }
    }
}
