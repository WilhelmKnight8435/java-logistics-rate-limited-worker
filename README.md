# A rate-limited logistics worker for shipment events

This example consumes delivery jobs, records a shipment event, and treats a proof-of-delivery file as a signed reference carried in the job payload. The decision is small: process only the configured number of jobs at once; acknowledge accepted work and reject malformed work for operator review.

The code is a compact Java service shape rather than a framework tutorial. `LogisticsWorkerService` is the application boundary, `InfraiQueueClient` is the queue adapter, and the domain records keep carrier data away from transport details. Infrai gives this worker one key and one API for queue operations, so the same call pattern can be copied into a Spring service without adding an SDK.

## Run the business decision first

The deterministic test supplies two shipment jobs with a concurrency limit of one. It expects the first job to be `PROCESSED` and the second to be `DEFERRED`; this verifies the rate limit, not a helper method.

```bash
javac -d out $(find src -name '*.java')
java -cp out com.example.logistics.LogisticsWorkerServiceTest
```

The runnable sample uses a local in-memory queue, so it needs no credentials:

```bash
java -cp out com.example.logistics.LogisticsWorkerDemo
```

## The production boundary

Set `INFRAI_API_KEY` before wiring `InfraiQueueClient` into the service. Every request sends `Authorization: Bearer ...`, declares its HTTP method, decodes `{ok, data, error, metadata}` before considering the HTTP status, and retries a 429 with exponential delay while honoring `Retry-After`. Transport failures and envelope errors remain visible to the caller.

The queue calls are intentionally direct:

- `queue.create` sends `{name}`.
- `queue.publish` sends `{queue, payload}`. The payload includes `event_id`, which is the shipment event identity reused if a publish must be retried.
- `queue.consume` sends `{queue, max_messages, visibility_timeout}`.
- `queue.ack` and `queue.nack` send `{queue, message_id}`.

## Architecture decision record

**Decision:** use a pull worker with an explicit concurrency budget and queue visibility timeout.

**Options considered:**

1. A scheduled batch. It is easy to inspect, but it delays delivery events and makes a carrier retry window coarse.
2. A push subscription. It reduces polling, but puts concurrency control at the edge of the service and makes backpressure harder to see in a small example.
3. A pull worker. It keeps the admission decision beside the business transition, makes the rate limit testable, and lets the queue retain jobs while the worker is at capacity.

The one operational gotcha is proof-of-delivery handling: the worker stores a reference and checksum in the event, not the file bytes. A compliance review can then tie the shipment transition to an immutable `file_id` without making the queue message a document store.

## Source map

`shipment_events.java` contains the domain records. `queue_worker.java` contains the decision and acknowledgement path. `infrai_queue_client.java` shows the HTTP boundary. `LogisticsWorkerDemo.java` is the runnable local example; `LogisticsWorkerServiceTest.java` is the focused test.

## License

MIT

## Production notes: Java Logistics Rate Limited Worker

Above is the happy path. The production checklist: The details below apply to Java Logistics Rate Limited Worker.

**Account & key**

**Java Logistics Rate Limited Worker:** One key from the [Infrai console](https://infrai.cc) (Google/GitHub sign-in, **$2 sign-up credit**) covers every capability under one wallet and one bill. Account, credit and limits: https://docs.infrai.cc.

**Java Logistics Rate Limited Worker: Scheduled / background work**
- **Java Logistics Rate Limited Worker:** Server-side jobs keep running and **consuming credit** — monitor `GET /v1/account/usage` and set an auto-recharge threshold.
- **Java Logistics Rate Limited Worker:** Make handlers idempotent and use the queue's ack/retry so a redelivery doesn't double-process.
