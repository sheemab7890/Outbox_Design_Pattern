package com.sheemab.inventory_service.evetns;



import lombok.*;

import java.time.LocalDateTime;

/**
 * Published to Kafka topic "inventory.reserved".
 * Order Service consumes this to confirm or cancel the order.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class InventoryReservedEvent {

    private String eventId;          // unique UUID for idempotency on the consumer side
    private String reservationId;    // PK of the InventoryReservation row
    private String orderId;          // echo back so Order Service knows which order
    private String productId;
    private Integer quantity;
    private boolean success;         // true → stock reserved, false → insufficient stock
    private String reason;           // failure reason when success=false
    private LocalDateTime reservedAt;
}
