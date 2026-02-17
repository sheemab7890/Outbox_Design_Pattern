package com.sheemab.order_service.events;



import lombok.*;

import java.math.BigDecimal;
import java.time.LocalDateTime;

/**
 * Event published to Kafka after an order is created.
 * Inventory Service consumes this to reserve stock.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class OrderCreatedEvent {

    private String eventId;       // Unique event ID for idempotency
    private String orderId;
    private String customerId;
    private String productId;
    private String productName;
    private Integer quantity;
    private BigDecimal totalAmount;
    private LocalDateTime createdAt;
}
