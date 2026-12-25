package com.example.logistics;

import java.util.ArrayList;
import java.util.List;

import com.example.logistics.shipment_events.ShipmentJob;

public final class queue_worker {
    public enum Decision { PROCESSED, DEFERRED, REJECTED }

    public record JobResult(String messageId, Decision decision) {}

    public interface QueuePort {
        List<ShipmentJob> consume(String queue, int maxMessages, int visibilityTimeoutSeconds);
        void ack(String queue, String messageId);
        void nack(String queue, String messageId);
    }

    public static final class Worker {
        private final QueuePort queue;
        private final String queueName;
        private final int concurrencyLimit;
        private final int visibilityTimeoutSeconds;

        public Worker(QueuePort queue, String queueName, int concurrencyLimit, int visibilityTimeoutSeconds) {
            if (concurrencyLimit < 1) throw new IllegalArgumentException("concurrencyLimit must be positive");
            this.queue = queue;
            this.queueName = queueName;
            this.concurrencyLimit = concurrencyLimit;
            this.visibilityTimeoutSeconds = visibilityTimeoutSeconds;
        }

        public List<JobResult> pollOnce() {
            List<ShipmentJob> jobs = queue.consume(queueName, concurrencyLimit, visibilityTimeoutSeconds);
            List<JobResult> results = new ArrayList<>();
            int accepted = 0;
            for (ShipmentJob job : jobs) {
                if (accepted >= concurrencyLimit) {
                    queue.nack(queueName, job.messageId());
                    results.add(new JobResult(job.messageId(), Decision.DEFERRED));
                } else if (valid(job)) {
                    accepted++;
                    queue.ack(queueName, job.messageId());
                    results.add(new JobResult(job.messageId(), Decision.PROCESSED));
                } else {
                    queue.nack(queueName, job.messageId());
                    results.add(new JobResult(job.messageId(), Decision.REJECTED));
                }
            }
            return results;
        }

        private boolean valid(ShipmentJob job) {
            return job != null && job.messageId() != null && job.event() != null
                    && job.event().eventId() != null && job.event().shipmentId() != null
                    && job.event().proofOfDelivery() != null;
        }
    }
}
