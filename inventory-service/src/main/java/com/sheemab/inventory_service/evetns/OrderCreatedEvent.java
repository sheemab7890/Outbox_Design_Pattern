package com.sheemab.inventory_service.evetns;



import lombok.*;

import java.math.BigDecimal;
import java.time.LocalDateTime;

/**
 * Consumed from Kafka topic "order.created".
 * Produced by Order Service — we just need to deserialize it here.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class OrderCreatedEvent {

    private String eventId;
    private String orderId;
    private String customerId;
    private String productId;
    private String productName;
    private Integer quantity;
    private BigDecimal totalAmount;
    private LocalDateTime createdAt;
}
