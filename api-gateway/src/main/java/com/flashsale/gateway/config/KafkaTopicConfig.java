package com.flashsale.gateway.config;

import com.flashsale.events.Topics;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {
    @Bean
    NewTopic orderRequested() {
        return TopicBuilder.name(Topics.ORDER_REQUESTED).partitions(20).replicas(1).build();
    }

    @Bean
    NewTopic fraudScoreCalculated() {
        return TopicBuilder.name(Topics.FRAUD_SCORE_CALCULATED).partitions(20).replicas(1).build();
    }

    @Bean
    NewTopic inventoryReserved() {
        return TopicBuilder.name(Topics.INVENTORY_RESERVED).partitions(20).replicas(1).build();
    }

    @Bean
    NewTopic inventoryFailed() {
        return TopicBuilder.name(Topics.INVENTORY_FAILED).partitions(20).replicas(1).build();
    }

    @Bean
    NewTopic paymentProcessed() {
        return TopicBuilder.name(Topics.PAYMENT_PROCESSED).partitions(20).replicas(1).build();
    }

    @Bean
    NewTopic paymentFailed() {
        return TopicBuilder.name(Topics.PAYMENT_FAILED).partitions(20).replicas(1).build();
    }

    @Bean
    NewTopic orderCompleted() {
        return TopicBuilder.name(Topics.ORDER_COMPLETED).partitions(20).replicas(1).build();
    }

    @Bean
    NewTopic orderCancelled() {
        return TopicBuilder.name(Topics.ORDER_CANCELLED).partitions(20).replicas(1).build();
    }

    @Bean
    NewTopic dlq() {
        return TopicBuilder.name("flash-sale-dlq").partitions(20).replicas(1).build();
    }
}
