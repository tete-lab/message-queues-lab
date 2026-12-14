package dev.learning.messaging;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import org.springframework.amqp.AmqpException;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/api")
class LabController {
    private final RabbitOrders rabbit;
    private final KafkaOrders kafka;
    private final TraceLog traces;

    LabController(RabbitOrders rabbit, KafkaOrders kafka, TraceLog traces) {
        this.rabbit = rabbit;
        this.kafka = kafka;
        this.traces = traces;
    }

    @PostMapping("/orders/{broker}")
    Published publish(@PathVariable String broker, @RequestBody Order order) {
        if (order.orderId() == null || !order.orderId().matches("[A-Za-z0-9_-]{1,40}")) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid order ID");
        }
        String eventId = UUID.randomUUID().toString();
        try {
            switch (broker) {
                case "rabbit" -> rabbit.publish(eventId, order.orderId(), order.fail());
                case "kafka" -> kafka.publish(eventId, order.orderId());
                default -> throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Unknown broker");
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw unavailable(interrupted);
        } catch (AmqpException | ExecutionException | TimeoutException | org.apache.kafka.common.KafkaException error) {
            throw unavailable(error);
        }
        return new Published(eventId);
    }

    @GetMapping("/events")
    List<TraceLog.Entry> events(@RequestParam(defaultValue = "0") long after) {
        return traces.after(after);
    }

    @GetMapping("/kafka/replay")
    List<KafkaOrders.ReplayRecord> replay() {
        try {
            return kafka.replay();
        } catch (TimeoutException | org.apache.kafka.common.KafkaException error) {
            throw unavailable(error);
        }
    }

    private ResponseStatusException unavailable(Exception cause) {
        return new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Messaging operation did not complete", cause);
    }

    record Order(String orderId, boolean fail) {}
    record Published(String eventId) {}
}
