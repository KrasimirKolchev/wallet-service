package com.krasimirkolchev.walletservice.persistence;

import com.krasimirkolchev.walletservice.enums.ReservationStatus;
import jakarta.persistence.*;
import lombok.*;

import java.math.BigDecimal;
import java.time.Instant;

@Entity
@Table(name = "reservations", uniqueConstraints = {@UniqueConstraint(name = "uk_reservation_saga_id", columnNames = "saga_id")})
@NoArgsConstructor
@Getter
@Setter
@EqualsAndHashCode
public class Reservation {
    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    private String id;
    @Column(name = "saga_id", nullable = false)
    private String sagaId;
    @Column(name = "keycloak_id", nullable = false)
    private String keycloakId;
    @Column(name = "currency", nullable = false)
    private String currency;
    @Column(name = "quantity", nullable = false)
    private BigDecimal quantity;
    @Column(name = "remaining_quantity", nullable = false)
    private BigDecimal remainingAmount;
    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false)
    private ReservationStatus status;
    @Column(name = "created_at", nullable = false)
    private Instant createdAt;
    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    public Reservation(String sagaId,
                       String keycloakId,
                       String currency,
                       BigDecimal quantity,
                       BigDecimal remainingAmount,
                       ReservationStatus status,
                       Instant createdAt,
                       Instant updatedAt) {
        this.sagaId = sagaId;
        this.keycloakId = keycloakId;
        this.currency = currency;
        this.quantity = quantity;
        this.remainingAmount = remainingAmount;
        this.status = status;
        this.createdAt = createdAt;
        this.updatedAt = updatedAt;
    }
}


