# Reproducer: a share listener commits before its future completes

## What happens

With the default `EXPLICIT` ack mode, Spring Kafka accepts the record as soon as the share listener returns a `CompletableFuture`. If the future fails later, the recoverer is not called.

## Run

Requires Java 21, Maven, and Docker running Linux containers.

```sh
mvn test
```

Allow about 45 seconds with the Docker image and Maven dependencies cached. The first run may take longer.

## What the test shows

The test sends one record per listener. Each listener has its own topic and share group. The recoverer returns `RELEASE`. Lock auto-renewal is off. The test watches for redelivery for 20 seconds after sending.

| Listener | Deliveries | Recoverer calls | Successful commit callbacks | Time between commit and completion callbacks |
|---|---:|---:|---:|---:|
| Throws synchronously | 5 | 5 | 5 | — |
| Returns a future that fails | 1 | 0 | 1 | 894 ms |
| Returns a future that succeeds | 1 | 0 | 1 | 2,896 ms |

These numbers are from one run. The callback reports the committed offset; `ACCEPT` for the futures comes from Spring Kafka's `EXPLICIT` code path. Look for `REPRO RESULT` in `target/surefire-reports/*-output.txt`.

The assertions describe what 4.2.0 does today. They fail if Spring starts waiting for the future.

## Versions

Spring Kafka `4.2.0`, Kafka client `4.4.0`, Kafka broker `apache/kafka:4.2.1`, Testcontainers `2.0.5`. Tested with Java `21.0.13` and Maven `3.9.11`.

Not tested: `MANUAL` ack mode, `Mono`, or Kotlin `suspend` functions.
