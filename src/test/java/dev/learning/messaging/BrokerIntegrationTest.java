package dev.learning.messaging;

import java.time.Duration;
import java.util.List;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.containers.RabbitMQContainer;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
class BrokerIntegrationTest {
    @Container
    static final RabbitMQContainer RABBIT = new RabbitMQContainer("rabbitmq:4.1.8-management")
            .withEnv("RABBITMQ_DEFAULT_USER", "lab")
            .withEnv("RABBITMQ_DEFAULT_PASS", "lab-test");

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.9.1");

    @DynamicPropertySource
    static void brokerAddresses(DynamicPropertyRegistry registry) {
        registry.add("spring.rabbitmq.host", RABBIT::getHost);
        registry.add("spring.rabbitmq.port", RABBIT::getAmqpPort);
        registry.add("spring.rabbitmq.username", () -> "lab");
        registry.add("spring.rabbitmq.password", () -> "lab-test");
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
    }

    @Autowired RabbitOrders rabbit;
    @Autowired RabbitTemplate rabbitTemplate;
    @Autowired KafkaOrders kafka;
    @Autowired TraceLog trace;

    @Test
    void rabbitAcknowledgesSuccessAndRoutesRejectedMessageToDeadQueue() throws Exception {
        rabbit.publish("rabbit-success", "ORDER-42", false);
        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(entries("rabbit-success")).extracting(TraceLog.Entry::stage)
                        .contains("publish", "confirm", "worker", "ack"));

        rabbit.publish("rabbit-failure", "ORDER-43", true);
        var dead = rabbitTemplate.receive(Topology.DEAD, 10_000);
        assertThat(dead).isNotNull();
        assertThat(dead.getMessageProperties().getMessageId()).isEqualTo("rabbit-failure");
        assertThat(entries("rabbit-failure")).extracting(TraceLog.Entry::stage).doesNotContain("ack");
    }

    @Test
    void kafkaGroupsCommitIndependentlyAndReplayPreservesTheirOffsets() throws Exception {
        kafka.publish("kafka-first", "ORDER-41");
        kafka.publish("kafka-second", "ORDER-41");
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            for (String id : List.of("kafka-first", "kafka-second")) {
                assertThat(entries(id).stream().filter(entry -> entry.stage().equals("commit")))
                        .extracting(TraceLog.Entry::details)
                        .anyMatch(details -> details.startsWith(Topology.INVENTORY))
                        .anyMatch(details -> details.startsWith(Topology.ANALYTICS));
            }
        });

        var records = kafka.replay().stream().filter(record -> record.orderId().equals("ORDER-41")).toList();
        assertThat(records).extracting(KafkaOrders.ReplayRecord::eventId)
                .containsExactly("kafka-first", "kafka-second");
        var first = records.get(0);
        var second = records.get(1);
        assertThat(first.partition()).isEqualTo(second.partition());
        assertThat(first.offset()).isLessThan(second.offset());

        try (var admin = Admin.create(java.util.Map.of(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers()))) {
            var partition = new TopicPartition(Topology.EVENTS, first.partition());
            for (String group : List.of(Topology.INVENTORY, Topology.ANALYTICS)) {
                var offsets = admin.listConsumerGroupOffsets(group)
                        .partitionsToOffsetAndMetadata().get(8, SECONDS);
                assertThat(offsets).containsKey(partition);
                assertThat(offsets.get(partition).offset()).isEqualTo(second.offset() + 1);
            }
        }
    }

    private List<TraceLog.Entry> entries(String eventId) {
        return trace.after(0).stream().filter(entry -> entry.eventId().equals(eventId)).toList();
    }
}
