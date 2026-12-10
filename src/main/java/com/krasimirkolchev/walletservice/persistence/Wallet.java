package com.krasimirkolchev.walletservice.persistence;

import jakarta.persistence.*;
import lombok.*;

import java.time.Instant;
import java.util.Map;

@Entity
@Table(name = "wallets")
@NoArgsConstructor
@Getter
@Setter
@EqualsAndHashCode
public class Wallet {
    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    private String walletId;
    @Column(name = "keycloakId", unique = true, nullable = false)
    private String keycloakId;
    @Column(name = "main_currency_id", nullable = false)
    private String mainCurrencyId;
    @OneToMany(cascade = CascadeType.ALL, orphanRemoval = true)
    @JoinColumn(name = "wallet_id", nullable = false)
    @MapKey(name = "currency")
    private Map<String, Balance> balances;
    @Column(name = "created_at", nullable = false)
    private Instant createdAt;
    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;
    @Column(name = "disabled", nullable = false)
    private boolean disabled = false;

    public Wallet(
            String keycloakId,
            String mainCurrencyId,
            Map<String, Balance> balances) {
        this.keycloakId = keycloakId;
        this.mainCurrencyId = mainCurrencyId;
        this.balances = balances;
        this.createdAt = Instant.now();
        this.updatedAt = Instant.now();
    }
}
