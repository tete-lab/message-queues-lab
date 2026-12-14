package dev.learning.messaging;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;
import static dev.learning.messaging.Topology.*;

@Service
class KafkaOrders {
    private final KafkaTemplate<String, String> kafka;
    private final ConsumerFactory<String, String> consumers;
    private final TraceLog trace;

    KafkaOrders(KafkaTemplate<String, String> kafka, ConsumerFactory<String, String> consumers, TraceLog trace) {
        this.kafka = kafka;
        this.consumers = consumers;
        this.trace = trace;
    }

    void publish(String eventId, String orderId)
            throws ExecutionException, InterruptedException, TimeoutException {
        trace.add("kafka", "publish", eventId, "key " + orderId);
        var metadata = kafka.send(EVENTS, orderId, eventId).get(17, TimeUnit.SECONDS).getRecordMetadata();
        trace.add("kafka", "append", eventId, "P" + metadata.partition() + " · offset " + metadata.offset());
    }

    @KafkaListener(topics = EVENTS, groupId = INVENTORY, concurrency = "2")
    void inventory(ConsumerRecord<String, String> record, Acknowledgment acknowledgment) {
        process(INVENTORY, record, acknowledgment);
    }

    @KafkaListener(topics = EVENTS, groupId = ANALYTICS)
    void analytics(ConsumerRecord<String, String> record, Acknowledgment acknowledgment) {
        process(ANALYTICS, record, acknowledgment);
    }

    private void process(String group, ConsumerRecord<String, String> record, Acknowledgment acknowledgment) {
        trace.add("kafka", "read", record.value(), group + " · " + location(record));
        acknowledgment.acknowledge();
        trace.add("kafka", "commit", record.value(), group + " · P" + record.partition()
                + " · next offset " + (record.offset() + 1));
    }

    List<ReplayRecord> replay() throws TimeoutException {
        // A manually assigned observer reads a bounded snapshot without committing any group offset.
        var properties = new HashMap<>(consumers.getConfigurationProperties());
        properties.remove(ConsumerConfig.GROUP_ID_CONFIG);
        properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        try (var reader = new KafkaConsumer<String, String>(properties)) {
            var partitions = reader.partitionsFor(EVENTS, Duration.ofSeconds(5)).stream()
                    .map(partition -> new TopicPartition(EVENTS, partition.partition())).toList();
            if (partitions.isEmpty()) {
                return List.of();
            }
            var endOffsets = reader.endOffsets(partitions, Duration.ofSeconds(5));
            reader.assign(partitions);
            reader.seekToBeginning(partitions);

            var pending = new ArrayList<>(partitions);
            var result = new ArrayList<ReplayRecord>();
            long deadline = System.nanoTime() + Duration.ofSeconds(7).toNanos();
            while (!pending.isEmpty() && result.size() < 100 && System.nanoTime() < deadline) {
                for (var record : reader.poll(Duration.ofMillis(300))) {
                    var partition = new TopicPartition(EVENTS, record.partition());
                    if (record.offset() < endOffsets.get(partition)) {
                        result.add(new ReplayRecord(record.partition(), record.offset(), record.key(), record.value()));
                        trace.add("kafka", "replay", record.value(), location(record));
                        if (result.size() == 100) {
                            break;
                        }
                    }
                }
                for (var iterator = pending.iterator(); iterator.hasNext();) {
                    var partition = iterator.next();
                    if (reader.position(partition, Duration.ofSeconds(2)) >= endOffsets.get(partition)) {
                        reader.pause(List.of(partition));
                        iterator.remove();
                    }
                }
            }
            if (!pending.isEmpty() && result.size() < 100) {
                throw new TimeoutException("Kafka replay did not reach the snapshot end");
            }
            return result;
        }
    }

    private String location(ConsumerRecord<String, String> record) {
        return "P" + record.partition() + " · offset " + record.offset() + " · key " + record.key();
    }

    record ReplayRecord(int partition, long offset, String orderId, String eventId) {}
}
