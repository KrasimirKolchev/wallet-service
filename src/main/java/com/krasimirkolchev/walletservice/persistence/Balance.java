package com.krasimirkolchev.walletservice.persistence;

import jakarta.persistence.*;
import lombok.*;

import java.math.BigDecimal;
import java.time.Instant;

@Entity
@Table(name = "balances")
@NoArgsConstructor
@Getter
@Setter
@EqualsAndHashCode
public class Balance {
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;
    @Column(name = "currency", nullable = false)
    private String currency;
    @Column(name = "quantity", nullable = false)
    private BigDecimal quantity;
    @Column(name = "locked_qty", nullable = false)
    private BigDecimal lockedQty = BigDecimal.ZERO;
    @Column(name = "created_at", nullable = false)
    private Instant createdAt;
    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    public Balance(String currency, BigDecimal quantity, BigDecimal lockedQty) {
        this.currency = currency;
        this.quantity = quantity;
        this.lockedQty = lockedQty;
        this.createdAt = Instant.now();
        this.updatedAt = Instant.now();
    }
}
