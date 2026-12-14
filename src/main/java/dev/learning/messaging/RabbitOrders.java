package dev.learning.messaging;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import com.rabbitmq.client.Channel;
import org.springframework.amqp.AmqpException;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Service;
import static dev.learning.messaging.Topology.*;

@Service
class RabbitOrders {
    private final RabbitTemplate rabbit;
    private final TraceLog trace;

    RabbitOrders(RabbitTemplate rabbit, TraceLog trace) {
        this.rabbit = rabbit;
        this.trace = trace;
    }

    void publish(String eventId, String orderId, boolean fail)
            throws ExecutionException, InterruptedException, TimeoutException {
        MessageProperties properties = new MessageProperties();
        properties.setMessageId(eventId);
        properties.setDeliveryMode(MessageDeliveryMode.PERSISTENT);
        properties.setHeader("demo-fail", fail);
        Message message = new Message(orderId.getBytes(StandardCharsets.UTF_8), properties);
        CorrelationData correlation = new CorrelationData(eventId);
        trace.add("rabbit", "publish", eventId, "routing key " + ROUTING_KEY + " · " + orderId);
        rabbit.send(EXCHANGE, ROUTING_KEY, message, correlation);
        var confirm = correlation.getFuture().get(8, TimeUnit.SECONDS);
        if (!confirm.isAck() || correlation.getReturned() != null) {
            throw new AmqpException("RabbitMQ could not route or confirm " + eventId);
        }
        trace.add("rabbit", "confirm", eventId, "브로커의 발행 확인");
    }

    @RabbitListener(queues = JOBS)
    void handle(Message message, Channel channel) throws IOException {
        MessageProperties properties = message.getMessageProperties();
        String eventId = properties.getMessageId();
        long delivery = properties.getDeliveryTag();
        trace.add("rabbit", "worker", eventId, Thread.currentThread().getName());
        if (Boolean.TRUE.equals(properties.getHeader("demo-fail"))) {
            channel.basicNack(delivery, false, false);
            trace.add("rabbit", "nack", eventId, "requeue=false · DLX 경로로 전달 요청");
            return;
        }
        channel.basicAck(delivery, false);
        trace.add("rabbit", "ack", eventId, "알림 작업 처리 후 ACK · 원본 큐에서 제거");
    }
}
