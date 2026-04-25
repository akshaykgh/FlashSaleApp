package com.flashsale.gateway.api;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashsale.events.EventEnvelope;
import com.flashsale.events.EventJson;
import com.flashsale.events.OrderRequested;
import com.flashsale.events.Topics;
import jakarta.servlet.http.HttpServletRequest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

@RestController
public class OrderController {
    private static final Logger log = LoggerFactory.getLogger(OrderController.class);

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;

    public OrderController(KafkaTemplate<String, String> kafkaTemplate, ObjectMapper objectMapper) {
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
    }

    @PostMapping("/orders")
    @ResponseStatus(HttpStatus.ACCEPTED)
    public OrderAcceptedDto requestOrder(
            @RequestBody OrderRequestDto dto,
            @RequestHeader(value = "User-Agent", required = false) String headerUserAgent,
            HttpServletRequest request
    ) {
        String orderId = UUID.randomUUID().toString();
        String userId = dto.userId() == null ? "anonymous" : dto.userId();
        String ip = dto.ipAddress() == null ? request.getRemoteAddr() : dto.ipAddress();
        String userAgent = dto.userAgent() == null ? headerUserAgent : dto.userAgent();
        OrderRequested event = new OrderRequested(
                orderId,
                userId,
                dto.productId() == null ? "flash-product-1" : dto.productId(),
                Math.max(dto.quantity(), 1),
                dto.amount() == null ? BigDecimal.valueOf(99.99) : dto.amount(),
                ip,
                userAgent == null ? "unknown" : userAgent,
                Boolean.TRUE.equals(dto.suspectedBot()),
                Instant.now()
        );
        EventEnvelope<OrderRequested> envelope = EventEnvelope.of("OrderRequested", orderId, event);
        kafkaTemplate.send(Topics.ORDER_REQUESTED, userId, EventJson.write(objectMapper, envelope));
        log.info("event=OrderRequested orderId={} userId={} productId={} ip={} suspectedBot={}",
                orderId, userId, event.productId(), ip, event.suspectedBot());
        return new OrderAcceptedDto(orderId, "ACCEPTED_FOR_ASYNC_PROCESSING");
    }
}
