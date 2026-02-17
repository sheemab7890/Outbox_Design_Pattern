package com.sheemab.order_service.events;


import lombok.*;

import java.time.LocalDateTime;

/**
 * Event consumed from Kafka, published by Inventory Service.
 * Tells this service whether inventory reservation succeeded or failed.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class InventoryReservedEvent {

    private String eventId;         // Unique event ID for idempotency
    private String reservationId;   // ID of the reservation record in Inventory Service
    private String orderId;         // Which order this relates to
    private String productId;
    private Integer quantity;
    private boolean success;        // true = reserved OK, false = not enough stock
    private String reason;          // Failure reason if success=false
    private LocalDateTime reservedAt;
}
