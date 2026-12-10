package com.krasimirkolchev.walletservice.persistence;

import jakarta.persistence.LockModeType;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.stereotype.Repository;

import java.util.Optional;

@Repository
public interface WalletRepository extends JpaRepository<Wallet, String> {

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    Optional<Wallet> findByKeycloakId(String keycloakId);

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    Optional<Wallet> findByKeycloakIdAndDisabledFalse(String keycloakId);

    boolean existsByKeycloakIdAndDisabledTrue(String keycloakId);

    boolean existsByKeycloakIdAndDisabledFalse(String keycloakId);
}
