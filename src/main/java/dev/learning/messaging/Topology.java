package dev.learning.messaging;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.amqp.core.*;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
class Topology {
    static final String EXCHANGE = "lab.order.commands";
    static final String JOBS = "lab.notification.jobs";
    static final String DEAD = "lab.notification.dead";
    static final String ROUTING_KEY = "notification.send";
    static final String EVENTS = "lab.order.events";
    static final String INVENTORY = "lab-inventory";
    static final String ANALYTICS = "lab-analytics";

    @Bean
    Declarables notificationTopology() {
        DirectExchange exchange = new DirectExchange(EXCHANGE);
        Queue jobs = QueueBuilder.durable(JOBS)
                .deadLetterExchange("")
                .deadLetterRoutingKey(DEAD)
                .build();
        Queue dead = QueueBuilder.durable(DEAD).build();

        return new Declarables(exchange, jobs, dead,
                BindingBuilder.bind(jobs).to(exchange).with(ROUTING_KEY));
    }

    @Bean
    NewTopic orderEvents() {
        return TopicBuilder.name(EVENTS).partitions(3).replicas(1).build();
    }
}
