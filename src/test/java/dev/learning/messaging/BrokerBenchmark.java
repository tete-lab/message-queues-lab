package dev.learning.messaging;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import org.testcontainers.containers.RabbitMQContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

@Testcontainers
class BrokerBenchmark {
    private static final int[] COUNTS = {100, 1_000, 10_000};
    private static final int REPEATS = 3;
    private static final int PAYLOAD_BYTES = 256;
    private static final byte[] BODY = new byte[PAYLOAD_BYTES];
    private static final Duration WAIT = Duration.ofSeconds(40);
    private static final AtomicLong CHECKSUM = new AtomicLong();
    private static final String[] MODES = {"rabbit-ack", "rabbit-dlq", "kafka-groups", "kafka-replay", "scheduled"};

    @Container
    static final RabbitMQContainer RABBIT = new RabbitMQContainer("rabbitmq:4.1.8-management")
            .withAdminUser("lab").withAdminPassword("lab-benchmark");

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.9.1");

    @Test
    void measureFivePaths() throws Exception {
        Arrays.fill(BODY, (byte) 7);
        var rabbit = new ConnectionFactory();
        rabbit.setHost(RABBIT.getHost());
        rabbit.setPort(RABBIT.getAmqpPort());
        rabbit.setUsername(RABBIT.getAdminUsername());
        rabbit.setPassword(RABBIT.getAdminPassword());
        var producerConfig = Map.<String, Object>of("bootstrap.servers", KAFKA.getBootstrapServers(),
                "acks", "all", "linger.ms", 5, "enable.idempotence", true);
        try (var connection = rabbit.newConnection();
                var producer = new KafkaProducer<>(producerConfig, new ByteArraySerializer(), new ByteArraySerializer());
                var admin = Admin.create(Map.of("bootstrap.servers", KAFKA.getBootstrapServers()));
                var workers = Executors.newFixedThreadPool(2);
                var spring = new AnnotationConfigApplicationContext(ScheduledBaseline.class)) {
            var baseline = spring.getBean(ScheduledBaseline.class);
            for (String mode : MODES) {
                measure(mode, 100, connection, producer, admin, workers, baseline);
            }
            System.out.println("MQBENCH mode,count,trial,elapsed_ms");
            for (int count : COUNTS) {
                for (int trial = 1; trial <= REPEATS; trial++) {
                    for (int path = 0; path < MODES.length; path++) {
                        String mode = MODES[(path + trial - 1) % MODES.length];
                        double elapsed = measure(mode, count, connection, producer, admin, workers, baseline);
                        System.out.printf(Locale.ROOT, "MQBENCH %s,%d,%d,%.3f%n", mode, count, trial, elapsed);
                    }
                }
            }
            System.out.println("MQBENCH_ENV " + System.getProperty("os.name")
                    + " JDK " + System.getProperty("java.version") + " CPU " + Runtime.getRuntime().availableProcessors());
        }
    }

    private double measure(String mode, int count, Connection rabbit,
            KafkaProducer<byte[],byte[]> producer, Admin admin, ExecutorService workers,
            ScheduledBaseline baseline) throws Exception {
        return switch (mode) {
            case "rabbit-ack" -> rabbit(count, rabbit, false);
            case "rabbit-dlq" -> rabbit(count, rabbit, true);
            case "kafka-groups" -> kafka(count, producer, admin, workers, false);
            case "kafka-replay" -> kafka(count, producer, admin, workers, true);
            case "scheduled" -> baseline.submit(count);
            default -> throw new IllegalArgumentException(mode);
        };
    }

    private double rabbit(int count, Connection connection, boolean fail) throws Exception {
        try (var sender = connection.createChannel(); var worker = connection.createChannel();
                var deadReader = connection.createChannel()) {
            String dead = sender.queueDeclare("dead-" + UUID.randomUUID(), true, false, false, Map.of()).getQueue();
            String jobs = sender.queueDeclare("jobs-" + UUID.randomUUID(), true, false, false,
                    Map.of("x-dead-letter-exchange", "", "x-dead-letter-routing-key", dead)).getQueue();
            var completed = new CountDownLatch(count);
            var workerFailure = new CompletableFuture<Void>();
            try {
                worker.basicQos(128);
                deadReader.basicQos(128);
                worker.basicConsume(jobs, false, (tag, delivery) -> {
                    try {
                        long id = delivery.getEnvelope().getDeliveryTag();
                        if (fail) {
                            worker.basicNack(id, false, false);
                        } else {
                            handle(delivery.getBody());
                            worker.basicAck(id, false);
                            completed.countDown();
                        }
                    } catch (Exception failure) {
                        workerFailure.completeExceptionally(failure);
                    }
                }, tag -> {});
                if (fail) {
                    deadReader.basicConsume(dead, false, (tag, delivery) -> {
                        try {
                            handle(delivery.getBody());
                            deadReader.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
                            completed.countDown();
                        } catch (Exception failure) {
                            workerFailure.completeExceptionally(failure);
                        }
                    }, tag -> {});
                }
                sender.confirmSelect();
                var properties = new AMQP.BasicProperties.Builder().deliveryMode(2).build();
                long start = System.nanoTime();
                for (int i = 0; i < count; i++) {
                    sender.basicPublish("", jobs, properties, BODY);
                }
                sender.waitForConfirmsOrDie(WAIT.toMillis());
                await(completed);
                if (workerFailure.isCompletedExceptionally()) {
                    workerFailure.join();
                }
                return millisSince(start);
            } finally {
                sender.queueDelete(jobs);
                sender.queueDelete(dead);
            }
        }
    }

    private double kafka(int count, KafkaProducer<byte[],byte[]> producer, Admin admin,
            ExecutorService workers, boolean replay) throws Exception {
        String topic = "mqbench-" + UUID.randomUUID();
        admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get(20, TimeUnit.SECONDS);
        try {
            if (replay) {
                publish(producer, topic, count);
                try (var consumer = newConsumer(null)) {
                    var partition = new TopicPartition(topic, 0);
                    consumer.assign(List.of(partition));
                    consumer.seek(partition, 0);
                    long start = System.nanoTime();
                    read(consumer, count);
                    return millisSince(start);
                }
            }
            var ready = new CountDownLatch(2);
            var readers = new ArrayList<Future<Long>>();
            for (int group = 0; group < 2; group++) {
                readers.add(workers.submit(() -> {
                    try (var consumer = newConsumer("mqbench-" + UUID.randomUUID())) {
                        consumer.subscribe(List.of(topic));
                        long cutoff = System.nanoTime() + WAIT.toNanos();
                        while (consumer.assignment().isEmpty() && System.nanoTime() < cutoff) {
                            consumer.poll(Duration.ofMillis(100));
                        }
                        if (consumer.assignment().isEmpty()) {
                            throw new TimeoutException("Kafka group did not receive its partition");
                        }
                        ready.countDown();
                        read(consumer, count);
                        consumer.commitSync(WAIT);
                        return System.nanoTime();
                    }
                }));
            }
            try {
                await(ready);
                long start = System.nanoTime();
                publish(producer, topic, count);
                long finished = System.nanoTime();
                for (Future<Long> reader : readers) {
                    finished = Math.max(finished, reader.get(WAIT.toSeconds(), TimeUnit.SECONDS));
                }
                return (finished - start) / 1_000_000.0;
            } finally {
                readers.forEach(future -> future.cancel(true));
            }
        } finally {
            admin.deleteTopics(List.of(topic)).all().get(20, TimeUnit.SECONDS);
        }
    }

    private static KafkaConsumer<byte[],byte[]> newConsumer(String group) {
        var config = new HashMap<String,Object>();
        config.put("bootstrap.servers", KAFKA.getBootstrapServers());
        config.put("enable.auto.commit", false);
        config.put("auto.offset.reset", "earliest");
        if (group != null) {
            config.put("group.id", group);
        }
        return new KafkaConsumer<>(config, new ByteArrayDeserializer(), new ByteArrayDeserializer());
    }

    private static void publish(KafkaProducer<byte[],byte[]> producer, String topic, int count) throws Exception {
        var pending = new ArrayList<Future<?>>();
        for (int i = 0; i < count; i++) {
            pending.add(producer.send(new ProducerRecord<>(topic, 0, null, BODY)));
        }
        producer.flush();
        for (Future<?> record : pending) {
            record.get(WAIT.toSeconds(), TimeUnit.SECONDS);
        }
    }

    private static void read(KafkaConsumer<byte[],byte[]> consumer, int count) throws TimeoutException {
        int read = 0;
        long cutoff = System.nanoTime() + WAIT.toNanos();
        while (read < count && System.nanoTime() < cutoff) {
            var records = consumer.poll(Duration.ofMillis(100));
            for (var record : records) {
                handle(record.value());
            }
            read += records.count();
        }
        if (read != count) {
            throw new TimeoutException("Expected " + count + " records, received " + read);
        }
    }

    private static void handle(byte[] message) {
        CHECKSUM.addAndGet(message[0]);
    }

    private static void await(CountDownLatch latch) throws Exception {
        if (!latch.await(WAIT.toMillis(), TimeUnit.MILLISECONDS)) {
            throw new TimeoutException("Completion latch still has " + latch.getCount() + " pending");
        }
    }

    private static double millisSince(long start) {
        return (System.nanoTime() - start) / 1_000_000.0;
    }

    @Configuration(proxyBeanMethods = false)
    @EnableScheduling
    static class ScheduledBaseline {
        private final ConcurrentLinkedQueue<Runnable> queue = new ConcurrentLinkedQueue<>();

        double submit(int count) throws Exception {
            var completed = new CountDownLatch(count);
            long start = System.nanoTime();
            for (int i = 0; i < count; i++) {
                queue.add(() -> {
                    handle(BODY);
                    completed.countDown();
                });
            }
            await(completed);
            return millisSince(start);
        }

        @Scheduled(fixedDelay = 10)
        void drain() {
            for (int i = 0; i < 256; i++) {
                Runnable task = queue.poll();
                if (task == null) {
                    break;
                }
                task.run();
            }
        }
    }
}
