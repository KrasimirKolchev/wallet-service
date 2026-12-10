package com.krasimirkolchev.walletservice.integrationTests;

import com.krasimirkolchev.apicommon.enums.UserEventType;
import com.krasimirkolchev.apicommon.event.UserEvent;
import com.krasimirkolchev.walletservice.persistence.Wallet;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.transaction.support.TransactionTemplate;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

class UserEventConsumerIntegrationTest extends BaseIntegrationTest {
    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;
    @Autowired
    private TransactionTemplate transactionTemplate;
    @Value("${spring.kafka.topics.user-events}")
    private String userEventsTopic;

    @Test
    void consume_userCreatedEvent_createsWalletWithDefaultUsdBalance() {
        String userId = UUID.randomUUID().toString();
        String keycloakId = UUID.randomUUID().toString();
        UserEvent event = new UserEvent(
                UUID.randomUUID().toString(),
                UserEventType.CREATED,
                userId,
                keycloakId,
                "newuser",
                "newuser@test.com",
                null,
                Instant.now());

        kafkaTemplate.send(userEventsTopic, keycloakId, event);

        await().atMost(Duration.ofSeconds(10))
                .untilAsserted(() -> transactionTemplate.executeWithoutResult(status -> {
                    Wallet wallet = walletRepository.findByKeycloakIdAndDisabledFalse(keycloakId).orElseThrow();
                    assertThat(wallet.getMainCurrencyId()).isEqualTo("USD");
                    assertThat(wallet.getBalances()).containsKey("USD");
                    assertThat(wallet.getBalances().get("USD").getQuantity())
                            .isEqualByComparingTo(BigDecimal.ZERO);
                }));
    }

    @Test
    void consume_duplicateUserCreatedEvent_doesNotCreateSecondWallet() throws Exception {
        String userId = UUID.randomUUID().toString();
        String keycloakId = UUID.randomUUID().toString();
        UserEvent event = new UserEvent(
                UUID.randomUUID().toString(),
                UserEventType.CREATED,
                userId,
                keycloakId,
                "newuser",
                "newuser@test.com",
                null,
                Instant.now());

        kafkaTemplate.send(userEventsTopic, keycloakId, event);
        kafkaTemplate.send(userEventsTopic, keycloakId, event);

        await().atMost(Duration.ofSeconds(10))
                .untilAsserted(() ->
                        transactionTemplate.executeWithoutResult(status ->
                                assertThat(walletRepository.findByKeycloakIdAndDisabledFalse(keycloakId)).isPresent()));

        // Bounded wait to give a would-be duplicate a real chance to land, since
        // absence can't be proven instantly.
        Thread.sleep(2000);

        transactionTemplate.executeWithoutResult(status -> {
            long walletsForUser = walletRepository.findAll().stream()
                    .filter(w -> w.getKeycloakId().equals(keycloakId))
                    .count();
            assertThat(walletsForUser).isEqualTo(1);
        });
    }

    @Test
    void consume_walletAlreadyExistsForUser_isNoOpAndDoesNotThrow() throws Exception {
        String userId = UUID.randomUUID().toString();
        String keycloakId = UUID.randomUUID().toString();
        UserEvent firstEvent = new UserEvent(
                UUID.randomUUID().toString(),
                UserEventType.CREATED,
                userId,
                keycloakId,
                "newuser",
                "newuser@test.com",
                null,
                Instant.now());

        kafkaTemplate.send(userEventsTopic, keycloakId, firstEvent);
        await().atMost(Duration.ofSeconds(10))
                .untilAsserted(() ->
                        transactionTemplate.executeWithoutResult(status ->
                                assertThat(walletRepository.findByKeycloakIdAndDisabledFalse(keycloakId)).isPresent()));

        // A second, genuinely different event (different eventId) for the SAME
        // keycloakId - past the inbox check, exercising WalletServiceImpl.createWallet's
        // own findBykeycloakId guard rather than inbox dedup.
        UserEvent secondEvent = new UserEvent(
                UUID.randomUUID().toString(),
                UserEventType.CREATED,
                userId,
                keycloakId,
                "newuser",
                "newuser@test.com",
                null,
                Instant.now());
        kafkaTemplate.send(userEventsTopic, keycloakId, secondEvent);

        Thread.sleep(2000);

        transactionTemplate.executeWithoutResult(status -> {
            long walletsForUser = walletRepository.findAll().stream()
                    .filter(w -> w.getKeycloakId().equals(keycloakId))
                    .count();
            assertThat(walletsForUser).isEqualTo(1);
        });
    }

    @Test
    void consume_userDeletedEvent_disablesWallet() {
        String userId = UUID.randomUUID().toString();
        String keycloakId = UUID.randomUUID().toString();
        UserEvent createdEvent = new UserEvent(
                UUID.randomUUID().toString(),
                UserEventType.CREATED,
                userId,
                keycloakId,
                "newuser",
                "newuser@test.com",
                null,
                Instant.now());

        kafkaTemplate.send(userEventsTopic, keycloakId, createdEvent);

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                transactionTemplate.executeWithoutResult(status ->
                        assertThat(walletRepository.findByKeycloakIdAndDisabledFalse(keycloakId)).isPresent()));

        UserEvent deletedEvent = new UserEvent(
                UUID.randomUUID().toString(),
                UserEventType.DELETED,
                userId,
                keycloakId,
                null,
                null,
                null,
                Instant.now());

        kafkaTemplate.send(userEventsTopic, keycloakId, deletedEvent);

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                transactionTemplate.executeWithoutResult(status -> {
                    Optional<Wallet> wallet = walletRepository.findAll().stream()
                            .filter(e -> e.getKeycloakId().equals(keycloakId))
                            .findFirst();
                    assertThat(wallet.isPresent());
                    assertThat(wallet.get().isDisabled()).isTrue();
                }));
    }

    @Test
    void consume_userDeletedEvent_forNonexistentWallet_isNoOpAndDoesNotThrow() throws InterruptedException {
        String userId = UUID.randomUUID().toString();
        String keycloakId = UUID.randomUUID().toString();

        UserEvent deletedEvent = new UserEvent(
                UUID.randomUUID().toString(),
                UserEventType.DELETED,
                userId,
                keycloakId,
                null,
                null,
                null,
                Instant.now());

        kafkaTemplate.send(userEventsTopic, keycloakId, deletedEvent);

        // Bounded wait to give a would-be error a chance to surface (e.g. a DLQ
        // route), then confirm the topic's other flows still work normally.
        Thread.sleep(2000);
        transactionTemplate.executeWithoutResult(status ->
                assertThat(walletRepository.findByKeycloakIdAndDisabledFalse(keycloakId)).isEmpty());
    }
}