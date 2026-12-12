package repro;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.AcknowledgeType;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicIdPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.ShareKafkaListenerContainerFactory;
import org.springframework.kafka.core.DefaultShareConsumerFactory;
import org.testcontainers.kafka.KafkaContainer;

class ShareAsyncResultTest {

    private static final String SYNC_FAILURE = "sync-failure";
    private static final String FUTURE_FAILURE = "future-failure";
    private static final String FUTURE_SUCCESS = "future-success";
    private static final List<String> TOPICS = List.of(SYNC_FAILURE, FUTURE_FAILURE, FUTURE_SUCCESS);

    @Test
    void explicitModeCommitsBeforeFuturesComplete() throws Exception {
        try (var kafka = new KafkaContainer("apache/kafka:4.2.1")
                .withEnv("KAFKA_SHARE_COORDINATOR_STATE_TOPIC_REPLICATION_FACTOR", "1")
                .withEnv("KAFKA_SHARE_COORDINATOR_STATE_TOPIC_MIN_ISR", "1")) {
            kafka.start();
            String bootstrap = kafka.getBootstrapServers();
            createTopicsAndConfigureGroups(bootstrap);
            var results = new Results();
            try (var context = new AnnotationConfigApplicationContext()) {
                context.registerBean(ListenerConfig.class, () -> new ListenerConfig(bootstrap, results));
                context.refresh();
                sendOneRecordPerTopic(bootstrap);
                // Leave time for redelivery after the failed future.
                Thread.sleep(Duration.ofSeconds(20));
            }

            results.print();
            results.assertCurrentBehavior();
        }
    }

    private static void createTopicsAndConfigureGroups(String bootstrap) throws Exception {
        try (var admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap))) {
            var topics = TOPICS.stream().map(topic -> new NewTopic(topic, 1, (short) 1)).toList();
            admin.createTopics(topics).all().get(30, TimeUnit.SECONDS);

            Map<ConfigResource, Collection<AlterConfigOp>> configs = new HashMap<>();
            for (String topic : TOPICS) {
                configs.put(new ConfigResource(ConfigResource.Type.GROUP, topic + "-group"),
                        List.of(new AlterConfigOp(new ConfigEntry("share.auto.offset.reset", "earliest"),
                                AlterConfigOp.OpType.SET)));
            }
            admin.incrementalAlterConfigs(configs).all().get(30, TimeUnit.SECONDS);
        }
    }

    private static void sendOneRecordPerTopic(String bootstrap) throws Exception {
        Map<String, Object> properties = Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        try (var producer = new KafkaProducer<String, String>(properties)) {
            for (String topic : TOPICS) {
                producer.send(new ProducerRecord<>(topic, "key", "value")).get(30, TimeUnit.SECONDS);
            }
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableKafka
    static class ListenerConfig {
        private final String bootstrap;
        private final Results results;

        ListenerConfig(String bootstrap, Results results) {
            this.bootstrap = bootstrap;
            this.results = results;
        }

        @Bean
        ShareKafkaListenerContainerFactory<String, String> shareFactory() {
            var consumerFactory = new DefaultShareConsumerFactory<String, String>(Map.of(
                    ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
                    ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                    ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class));
            var factory = new ShareKafkaListenerContainerFactory<>(consumerFactory);
            // Leave share acknowledgment mode at its default, EXPLICIT.
            factory.getContainerProperties().setShareAutoRenewLocks(false);
            factory.getContainerProperties().setAcknowledgementCommitCallback(results::recordCommit);
            factory.setShareConsumerRecordRecoverer((record, exception) -> {
                results.byTopic.get(record.topic()).recovererCalls.incrementAndGet();
                return AcknowledgeType.RELEASE;
            });
            return factory;
        }

        @Bean
        ShareListeners shareListeners() {
            return new ShareListeners(results);
        }
    }

    static class ShareListeners {
        private final Results results;

        ShareListeners(Results results) {
            this.results = results;
        }

        // Control: a synchronous throw reaches the recoverer, which releases the record.
        @KafkaListener(topics = SYNC_FAILURE, groupId = SYNC_FAILURE + "-group", containerFactory = "shareFactory")
        public void throwSynchronously(ConsumerRecord<String, String> record) {
            results.recordDelivery(record);
            throw new IllegalStateException("intentional synchronous failure");
        }

        // The returned future fails one second later.
        @KafkaListener(topics = FUTURE_FAILURE, groupId = FUTURE_FAILURE + "-group", containerFactory = "shareFactory")
        public CompletableFuture<Void> returnFailingFuture(ConsumerRecord<String, String> record) {
            return returnDelayedFuture(record, 1, () -> {
                throw new IllegalStateException("intentional asynchronous failure");
            });
        }

        // A successful future also shows whether the commit waits.
        @KafkaListener(topics = FUTURE_SUCCESS, groupId = FUTURE_SUCCESS + "-group", containerFactory = "shareFactory")
        public CompletableFuture<Void> returnSuccessfulFuture(ConsumerRecord<String, String> record) {
            return returnDelayedFuture(record, 3, () -> {});
        }

        private CompletableFuture<Void> returnDelayedFuture(
                ConsumerRecord<String, String> record, int delaySeconds, Runnable task) {
            var result = results.recordDelivery(record);
            var future = CompletableFuture.runAsync(task, CompletableFuture.delayedExecutor(delaySeconds, TimeUnit.SECONDS));
            result.future = future;
            future.whenComplete((unused, failure) ->
                    result.completions.add(new Completion(results.elapsedMillis(), failure != null)));
            return future;
        }
    }

    record Commit(long millis, int partition, Set<Long> offsets, Exception error, boolean futurePending) {}

    record Completion(long millis, boolean failed) {}

    static class ListenerResult {
        final List<Integer> deliveries = new CopyOnWriteArrayList<>();
        final AtomicInteger recovererCalls = new AtomicInteger();
        final List<Commit> commits = new CopyOnWriteArrayList<>();
        final List<Completion> completions = new CopyOnWriteArrayList<>();
        volatile CompletableFuture<Void> future;
    }

    static class Results {
        private final long start = System.nanoTime();
        private final Map<String, ListenerResult> byTopic = Map.of(
                SYNC_FAILURE, new ListenerResult(), FUTURE_FAILURE, new ListenerResult(),
                FUTURE_SUCCESS, new ListenerResult());
        private final List<String> unexpectedCallbacks = new CopyOnWriteArrayList<>();

        long elapsedMillis() {
            return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        }

        ListenerResult recordDelivery(ConsumerRecord<?, ?> record) {
            var result = byTopic.get(record.topic());
            result.deliveries.add((int) record.deliveryCount().orElse((short) -1));
            return result;
        }

        void recordCommit(Map<TopicIdPartition, Set<Long>> offsets, Exception error) {
            long millis = elapsedMillis();
            if (offsets.isEmpty()) {
                unexpectedCallbacks.add("empty offsets: " + error);
            }
            offsets.forEach((partition, committedOffsets) -> {
                var result = byTopic.get(partition.topic());
                if (result == null) {
                    unexpectedCallbacks.add("unexpected topic: " + partition.topic());
                } else {
                    var future = result.future;
                    result.commits.add(new Commit(millis, partition.partition(), Set.copyOf(committedOffsets), error,
                            future != null && !future.isDone()));
                }
            });
        }

        void print() {
            for (String topic : TOPICS) {
                var result = byTopic.get(topic);
                System.out.printf("REPRO RESULT %s: deliveries=%s, recoverer calls=%d, commits=%s, futures=%s%n",
                        topic, result.deliveries, result.recovererCalls.get(), result.commits, result.completions);
            }
        }

        void assertCurrentBehavior() {
            assertTrue(unexpectedCallbacks.isEmpty(), unexpectedCallbacks::toString);

            var control = byTopic.get(SYNC_FAILURE);
            assertEquals(List.of(1, 2, 3, 4, 5), control.deliveries, SYNC_FAILURE);
            assertEquals(5, control.recovererCalls.get(), SYNC_FAILURE);
            assertCommits(SYNC_FAILURE, control, 5);

            assertCommittedWhilePending(FUTURE_FAILURE, true);
            assertCommittedWhilePending(FUTURE_SUCCESS, false);
        }

        private void assertCommittedWhilePending(String topic, boolean failed) {
            var result = byTopic.get(topic);
            assertEquals(List.of(1), result.deliveries, topic + " is not redelivered");
            assertEquals(0, result.recovererCalls.get(), topic + " does not reach the recoverer");
            assertCommits(topic, result, 1);
            assertEquals(1, result.completions.size(), topic + " future completion count");
            var completion = result.completions.getFirst();
            var commit = result.commits.getFirst();
            assertEquals(failed, completion.failed(), topic + " future failure flag");
            assertTrue(commit.futurePending() && commit.millis() < completion.millis(),
                    topic + " commits before the future completes");
        }

        private static void assertCommits(String topic, ListenerResult result, int count) {
            assertEquals(count, result.commits.size(), topic + " commit callback count");
            for (var commit : result.commits) {
                assertNull(commit.error(), topic + " commit error");
                assertEquals(0, commit.partition(), topic + " partition");
                assertEquals(Set.of(0L), commit.offsets(), topic + " offsets");
            }
        }
    }
}
