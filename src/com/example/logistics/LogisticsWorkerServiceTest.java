package com.example.logistics;

import java.util.ArrayDeque;
import java.util.List;
import java.util.Queue;

import com.example.logistics.shipment_events.ProofOfDelivery;
import com.example.logistics.shipment_events.ShipmentEvent;
import com.example.logistics.shipment_events.ShipmentJob;
import com.example.logistics.queue_worker.QueuePort;
import com.example.logistics.queue_worker.Decision;
import com.example.logistics.queue_worker.Worker;

public final class LogisticsWorkerServiceTest {
    public static void main(String[] args) {
        Queue<ShipmentJob> jobs = new ArrayDeque<>(List.of(job("m-1", "e-1"), job("m-2", "e-2")));
        Worker worker = new Worker(new FakeQueue(jobs), "shipment-events", 1, 30);
        var results = worker.pollOnce();
        if (results.size() != 2 || results.get(0).decision() != Decision.PROCESSED || results.get(1).decision() != Decision.DEFERRED) {
            throw new AssertionError("expected one processed job and one deferred job: " + results);
        }
        System.out.println("PASS: concurrency budget preserves the second shipment job");
    }

    private static ShipmentJob job(String messageId, String eventId) {
        return new ShipmentJob(messageId, new ShipmentEvent(eventId, "shipment-7", "DELIVERED", new ProofOfDelivery("file-7", "hash-7"), null));
    }

    private static final class FakeQueue implements QueuePort {
        private final Queue<ShipmentJob> jobs;
        FakeQueue(Queue<ShipmentJob> jobs) { this.jobs = jobs; }
        public List<ShipmentJob> consume(String queue, int max, int timeout) { return List.copyOf(jobs); }
        public void ack(String queue, String id) { jobs.removeIf(j -> j.messageId().equals(id)); }
        public void nack(String queue, String id) { }
    }
}
