package com.krasimirkolchev.walletservice.integrationTests;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.krasimirkolchev.apicommon.enums.TradeEventType;
import com.krasimirkolchev.apicommon.enums.UserEventType;
import com.krasimirkolchev.apicommon.event.TradeEvent;
import com.krasimirkolchev.apicommon.event.UserEvent;
import com.krasimirkolchev.walletservice.dto.ReservationResult;
import com.krasimirkolchev.walletservice.enums.ReservationStatus;
import com.krasimirkolchev.walletservice.exception.BalanceNotFoundException;
import com.krasimirkolchev.walletservice.exception.ReservationNotFoundException;
import com.krasimirkolchev.walletservice.exception.WalletNotFoundException;
import com.krasimirkolchev.walletservice.messaging.TradeEventConsumer;
import com.krasimirkolchev.walletservice.persistence.*;
import com.krasimirkolchev.walletservice.messaging.WalletOutboxService;
import com.krasimirkolchev.walletservice.service.WalletService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.transaction.support.TransactionTemplate;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.stream.IntStream;

import static com.krasimirkolchev.walletservice.common.WalletTestsCommon.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.AssertionsForClassTypes.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@SpringBootTest
class TradeEventConsumerIntegrationTest extends BaseIntegrationTest {
    private static final BigDecimal INITIAL_BALANCE = new BigDecimal("1000.00");
    private static final BigDecimal RESERVATION_AMOUNT = new BigDecimal("10.00");
    @Autowired
    private TransactionTemplate transactionTemplate;
    @MockitoSpyBean
    private OutboxEventRepository outboxEventRepository;
    @Autowired
    private TradeEventConsumer tradeEventConsumer;
    @Autowired
    private WalletService walletService;
    @MockitoSpyBean
    private WalletOutboxService walletOutboxService;

    @Test
    void shouldAtomicallyReserveFundsAndCreateFundsReservedOutboxEvent() {
        insertBalance(INITIAL_BALANCE);

        TradeEvent event = createTradeEvent(TradeEventType.TRADE_REQUESTED);
        Acknowledgment acknowledgement = mock(Acknowledgment.class);

        tradeEventConsumer.consume(event, acknowledgement);

        transactionTemplate.executeWithoutResult(status -> {
            Wallet wallet = walletRepository.findByKeycloakIdAndDisabledFalse(KEYCLOAK_ID)
                    .orElseThrow();

            Balance balance = wallet.getBalances().get(CURRENCY_USD);

            Reservation reservation = reservationRepository
                    .findBySagaId(SAGA_ID)
                    .orElseThrow();

            List<OutboxEvent> outboxEvents = outboxEventRepository.findAll();

            assertThat(balance.getQuantity()).isEqualByComparingTo("990.00");
            assertThat(balance.getLockedQty()).isEqualByComparingTo(RESERVATION_AMOUNT);

            assertThat(reservation.getSagaId()).isEqualTo(SAGA_ID);
            assertThat(reservation.getKeycloakId()).isEqualTo(KEYCLOAK_ID);
            assertThat(reservation.getCurrency()).isEqualTo(CURRENCY_USD);
            assertThat(reservation.getQuantity()).isEqualByComparingTo(RESERVATION_AMOUNT);
            assertThat(reservation.getRemainingAmount()).isEqualByComparingTo(RESERVATION_AMOUNT);
            assertThat(reservation.getStatus()).isEqualTo(ReservationStatus.ACTIVE);

            assertThat(outboxEvents).hasSize(1);

            OutboxEvent outboxEvent = outboxEvents.get(0);

            assertThat(outboxEvent.getAggregateId()).isEqualTo(SAGA_ID);
            assertThat(outboxEvent.getEventType())
                    .isEqualTo(TradeEventType.FUNDS_RESERVED.name());

            assertThat(outboxEvent.isPublished()).isFalse();

            assertThat(inboxEventRepository.existsById(TRADE_EVENT_ID)).isTrue();
        });

        verify(acknowledgement).acknowledge();
    }

    @Test
    void shouldPublishFundsReservationFailedWhenInsufficientFunds() {
        insertBalance(INITIAL_BALANCE);

        TradeEvent event = createTradeEvent(TradeEventType.TRADE_REQUESTED);
        event.setQuantity(new BigDecimal("10000"));

        Acknowledgment acknowledgement = mock(Acknowledgment.class);

        tradeEventConsumer.consume(event, acknowledgement);

        transactionTemplate.executeWithoutResult(status -> {
            assertThat(inboxEventRepository.existsById(TRADE_EVENT_ID)).isTrue();

            Wallet wallet = walletRepository.findByKeycloakIdAndDisabledFalse(KEYCLOAK_ID)
                    .orElseThrow();

            Balance balance = wallet.getBalances().get(CURRENCY_USD);

            assertThat(balance.getQuantity()).isEqualByComparingTo(INITIAL_BALANCE);
            assertThat(balance.getLockedQty()).isEqualByComparingTo(BigDecimal.ZERO);
            assertThat(reservationRepository.findBySagaId(SAGA_ID)).isEmpty();

            List<OutboxEvent> outboxEvents = outboxEventRepository.findAll();

            assertThat(outboxEvents).hasSize(1);

            OutboxEvent outboxEvent = outboxEvents.get(0);

            assertThat(outboxEvent.getAggregateId()).isEqualTo(SAGA_ID);
            assertThat(outboxEvent.getEventType())
                    .isEqualTo(TradeEventType.FUNDS_RESERVATION_FAILED.name());

            assertThat(outboxEvent.isPublished()).isFalse();

            TradeEvent payload = null;
            try {
                payload = objectMapper.readValue(
                        outboxEvent.getPayload(),
                        TradeEvent.class
                );
            } catch (JsonProcessingException e) {
                throw new RuntimeException(e);
            }

            assertThat(payload.getEventId()).isNotEqualTo(event.getEventId());
            assertThat(payload.getSagaId()).isEqualTo(event.getSagaId());
            assertThat(payload.getTradeEventType()).isEqualTo(TradeEventType.FUNDS_RESERVATION_FAILED);
            assertThat(payload.getKeycloakId()).isEqualTo(event.getKeycloakId());
            assertThat(payload.getReason()).startsWith("INSUFFICIENT_FUNDS");
        });

        verify(acknowledgement).acknowledge();
    }

    @Test
    void shouldPublishFundsReservationFailedWhenWalletIsDisabled() {
        insertBalance(INITIAL_BALANCE);

        transactionTemplate.executeWithoutResult(status -> {
            Wallet wallet = walletRepository.findByKeycloakId(KEYCLOAK_ID).orElseThrow();
            wallet.setDisabled(true);
            walletRepository.saveAndFlush(wallet);
        });

        TradeEvent event = createTradeEvent(TradeEventType.TRADE_REQUESTED);
        Acknowledgment acknowledgement = mock(Acknowledgment.class);

        tradeEventConsumer.consume(event, acknowledgement);

        transactionTemplate.executeWithoutResult(status -> {
            assertThat(reservationRepository.findBySagaId(SAGA_ID)).isEmpty();
            assertThat(inboxEventRepository.existsById(TRADE_EVENT_ID)).isTrue();
            assertReservationFailedOutbox("WALLET_NOT_FOUND");
        });

        verify(acknowledgement).acknowledge();
    }

    @Test
    void shouldRollbackReservationAndWalletWhenOutboxCreationFails() {
        insertBalance(INITIAL_BALANCE);

        TradeEvent event = createTradeEvent(TradeEventType.TRADE_REQUESTED);
        Acknowledgment acknowledgement = mock(Acknowledgment.class);

        doThrow(new RuntimeException("Injected outbox failure"))
                .when(outboxEventRepository)
                .saveAndFlush(any(OutboxEvent.class));

        assertThatThrownBy(() -> tradeEventConsumer.consume(event, acknowledgement))
                .isInstanceOf(RuntimeException.class)
                .hasMessage("Unable to create wallet outbox event for sagaId=" + event.getSagaId());

        transactionTemplate.executeWithoutResult(status -> {
            Wallet wallet = walletRepository.findByKeycloakIdAndDisabledFalse(KEYCLOAK_ID)
                    .orElseThrow();

            Balance balance = wallet.getBalances().get(CURRENCY_USD);

            assertThat(balance.getQuantity()).isEqualByComparingTo(INITIAL_BALANCE);
            assertThat(balance.getLockedQty()).isEqualByComparingTo(BigDecimal.ZERO);
            assertThat(reservationRepository.findBySagaId(SAGA_ID)).isEmpty();
            assertThat(outboxEventRepository.findAll()).isEmpty();
            assertThat(inboxEventRepository.existsById(TRADE_EVENT_ID)).isFalse();
        });

        verify(acknowledgement, never()).acknowledge();
    }

    @Test
    void shouldConfirmReservationAndCreateFundsConfirmedOutboxEvent() {
        insertBalance(INITIAL_BALANCE);

        TradeEvent requestedEvent = createTradeEvent(TradeEventType.TRADE_REQUESTED);
        Acknowledgment acknowledgement = mock(Acknowledgment.class);

        tradeEventConsumer.consume(requestedEvent, acknowledgement);

        reset(acknowledgement);

        TradeEvent executedEvent = createTradeEvent(TradeEventType.TRADE_EXECUTED);
        executedEvent.setEventId("executed-event-1");
        executedEvent.setQuantity(RESERVATION_AMOUNT);
        executedEvent.setReceivedQty(new BigDecimal("9.50"));

        tradeEventConsumer.consume(executedEvent, acknowledgement);

        transactionTemplate.executeWithoutResult(status -> {
            Wallet wallet = walletRepository.findByKeycloakIdAndDisabledFalse(KEYCLOAK_ID)
                    .orElseThrow();

            Balance fromBalance = wallet.getBalances().get(CURRENCY_USD);
            Balance toBalance = wallet.getBalances().get(executedEvent.getToCurrency());

            Reservation reservation = reservationRepository.findBySagaId(SAGA_ID)
                    .orElseThrow();

            List<OutboxEvent> outboxEvents = outboxEventRepository.findAll();

            assertThat(fromBalance.getQuantity()).isEqualByComparingTo("990.00");
            assertThat(fromBalance.getLockedQty()).isEqualByComparingTo(BigDecimal.ZERO);
            assertThat(toBalance.getQuantity()).isEqualByComparingTo("9.50");
            assertThat(reservation.getRemainingAmount()).isEqualByComparingTo(BigDecimal.ZERO);
            assertThat(reservation.getStatus()).isEqualTo(ReservationStatus.CONFIRMED);
            assertThat(outboxEvents).hasSize(2);

            OutboxEvent confirmedEvent = outboxEvents.stream()
                    .filter(e -> e.getEventType().equals(TradeEventType.FUNDS_CONFIRMED.name()))
                    .findFirst()
                    .orElseThrow();

            assertThat(confirmedEvent.getAggregateId()).isEqualTo(SAGA_ID);
            assertThat(confirmedEvent.isPublished()).isFalse();
            assertThat(confirmedEvent.getPayload())
                    .contains(SAGA_ID)
                    .contains(KEYCLOAK_ID)
                    .contains("FUNDS_CONFIRMED");

            assertThat(inboxEventRepository.existsById(executedEvent.getEventId())).isTrue();
        });

        verify(acknowledgement).acknowledge();
    }

    @Test
    void shouldNotConfirmReservationTwice() {
        insertBalance(INITIAL_BALANCE);

        TradeEvent requestedEvent = createTradeEvent(TradeEventType.TRADE_REQUESTED);

        Acknowledgment requestedAck = mock(Acknowledgment.class);

        tradeEventConsumer.consume(requestedEvent, requestedAck);

        TradeEvent executedEvent = createTradeEvent(TradeEventType.TRADE_EXECUTED);

        executedEvent.setEventId("executed-event-1");
        executedEvent.setQuantity(RESERVATION_AMOUNT);

        Acknowledgment firstAck = mock(Acknowledgment.class);
        Acknowledgment secondAck = mock(Acknowledgment.class);

        tradeEventConsumer.consume(executedEvent, firstAck);

        tradeEventConsumer.consume(executedEvent, secondAck);

        transactionTemplate.executeWithoutResult(status -> {
            Wallet wallet = walletRepository.findByKeycloakIdAndDisabledFalse(KEYCLOAK_ID)
                    .orElseThrow();

            Balance fromBalance = wallet.getBalances().get(CURRENCY_USD);
            Reservation reservation = reservationRepository.findBySagaId(SAGA_ID)
                    .orElseThrow();
            assertThat(reservationRepository.findAll().size()).isEqualTo(1);
            assertThat(fromBalance.getQuantity()).isEqualByComparingTo("990.00");
            assertThat(fromBalance.getLockedQty()).isEqualByComparingTo(BigDecimal.ZERO);
            assertThat(reservation.getRemainingAmount()).isEqualByComparingTo(BigDecimal.ZERO);
            assertThat(reservation.getStatus()).isEqualTo(ReservationStatus.CONFIRMED);

            assertThat(outboxEventRepository.findAll().stream()
                    .filter(e -> e.getEventType().equals(TradeEventType.FUNDS_CONFIRMED.name()))
                    .count())
                    .isEqualTo(1);

            assertThat(inboxEventRepository.existsById(executedEvent.getEventId())).isTrue();
        });

        verify(firstAck).acknowledge();
        verify(secondAck).acknowledge();
    }

    @Test
    void shouldRollbackConfirmationWhenReceivedQuantityIsMissing() {
        insertBalance(INITIAL_BALANCE);

        TradeEvent requestedEvent = createTradeEvent(TradeEventType.TRADE_REQUESTED);
        Acknowledgment requestedAcknowledgement = mock(Acknowledgment.class);

        tradeEventConsumer.consume(requestedEvent, requestedAcknowledgement);

        TradeEvent executedEvent = createTradeEvent(TradeEventType.TRADE_EXECUTED);
        executedEvent.setEventId("executed-event-1");
        executedEvent.setQuantity(RESERVATION_AMOUNT);
        executedEvent.setReceivedQty(null);

        Acknowledgment executedAcknowledgement = mock(Acknowledgment.class);

        assertThatThrownBy(() -> tradeEventConsumer.consume(executedEvent, executedAcknowledgement))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Missing received quantity");

        transactionTemplate.executeWithoutResult(status -> {
            Wallet wallet = walletRepository.findByKeycloakIdAndDisabledFalse(KEYCLOAK_ID)
                    .orElseThrow();

            Balance balance = wallet.getBalances().get(CURRENCY_USD);

            Reservation reservation = reservationRepository.findBySagaId(SAGA_ID)
                    .orElseThrow();

            assertThat(balance.getQuantity()).isEqualByComparingTo("990.00");
            assertThat(balance.getLockedQty()).isEqualByComparingTo(RESERVATION_AMOUNT);
            assertThat(reservation.getRemainingAmount()).isEqualByComparingTo(RESERVATION_AMOUNT);
            assertThat(reservation.getStatus()).isEqualTo(ReservationStatus.ACTIVE);

            assertThat(outboxEventRepository.findAll().stream()
                    .filter(e -> e.getEventType().equals(TradeEventType.FUNDS_CONFIRMED.name()))
                    .count()
            ).isZero();

            assertThat(inboxEventRepository.existsById(executedEvent.getEventId())).isFalse();
        });

        verify(executedAcknowledgement, never()).acknowledge();
    }

    @Test
    void shouldRollbackConfirmationWhenFundsConfirmedOutboxCreationFails() {
        insertBalance(INITIAL_BALANCE);

        TradeEvent requestedEvent = createTradeEvent(TradeEventType.TRADE_REQUESTED);
        Acknowledgment requestedAcknowledgement = mock(Acknowledgment.class);

        tradeEventConsumer.consume(requestedEvent, requestedAcknowledgement);

        TradeEvent executedEvent = createTradeEvent(TradeEventType.TRADE_EXECUTED);
        executedEvent.setEventId("executed-event-1");
        executedEvent.setQuantity(RESERVATION_AMOUNT);
        executedEvent.setReceivedQty(new BigDecimal("9.50"));

        Acknowledgment executedAcknowledgement = mock(Acknowledgment.class);

        doThrow(new RuntimeException("Injected outbox failure"))
                .when(outboxEventRepository)
                .saveAndFlush(any(OutboxEvent.class));

        assertThatThrownBy(() -> tradeEventConsumer.consume(executedEvent, executedAcknowledgement))
                .isInstanceOf(RuntimeException.class)
                .hasMessage("Unable to create wallet outbox event for sagaId=" +
                        executedEvent.getSagaId()
                );

        transactionTemplate.executeWithoutResult(status -> {
            Wallet wallet = walletRepository.findByKeycloakIdAndDisabledFalse(KEYCLOAK_ID)
                    .orElseThrow();

            Balance balance = wallet.getBalances().get(CURRENCY_USD);

            Reservation reservation = reservationRepository.findBySagaId(SAGA_ID)
                    .orElseThrow();

            assertThat(balance.getQuantity()).isEqualByComparingTo("990.00");
            assertThat(balance.getLockedQty()).isEqualByComparingTo("10.00");
            assertThat(reservation.getRemainingAmount()).isEqualByComparingTo("10.00");
            assertThat(reservation.getStatus()).isEqualTo(ReservationStatus.ACTIVE);

            assertThat(outboxEventRepository.findAll().stream()
                    .filter(e -> e.getEventType().equals(TradeEventType.FUNDS_RESERVED.name()))
                    .count()
            ).isEqualTo(1);

            assertThat(outboxEventRepository.findAll().stream()
                    .filter(e -> e.getEventType().equals(TradeEventType.FUNDS_CONFIRMED.name()))
                    .count()
            ).isZero();

            assertThat(inboxEventRepository.existsById(executedEvent.getEventId())).isFalse();
        });

        verify(executedAcknowledgement, never()).acknowledge();
    }

    @Test
    void shouldReleaseReservationAndCreateFundsReleasedOutboxEvent() {
        insertBalance(INITIAL_BALANCE);

        TradeEvent requestedEvent = createTradeEvent(TradeEventType.TRADE_REQUESTED);
        Acknowledgment requestedAcknowledgement = mock(Acknowledgment.class);

        tradeEventConsumer.consume(requestedEvent, requestedAcknowledgement);

        TradeEvent failedEvent = createTradeEvent(TradeEventType.TRADE_FAILED);
        failedEvent.setEventId("failed-event-1");
        failedEvent.setQuantity(RESERVATION_AMOUNT);

        Acknowledgment failedAcknowledgement = mock(Acknowledgment.class);

        tradeEventConsumer.consume(failedEvent, failedAcknowledgement);

        transactionTemplate.executeWithoutResult(status -> {
            Wallet wallet = walletRepository.findByKeycloakIdAndDisabledFalse(KEYCLOAK_ID)
                    .orElseThrow();

            Balance balance = wallet.getBalances().get(CURRENCY_USD);

            Reservation reservation = reservationRepository.findBySagaId(SAGA_ID)
                    .orElseThrow();

            List<OutboxEvent> outboxEvents = outboxEventRepository.findAll();

            assertThat(balance.getQuantity()).isEqualByComparingTo(INITIAL_BALANCE);
            assertThat(balance.getLockedQty()).isEqualByComparingTo(BigDecimal.ZERO);
            assertThat(reservation.getRemainingAmount()).isEqualByComparingTo(BigDecimal.ZERO);
            assertThat(reservation.getStatus()).isEqualTo(ReservationStatus.RELEASED);
            assertThat(outboxEvents).hasSize(2);

            OutboxEvent releasedEvent = outboxEvents.stream()
                    .filter(e -> e.getEventType().equals(TradeEventType.FUNDS_RELEASED.name()))
                    .findFirst()
                    .orElseThrow();

            assertThat(releasedEvent.getAggregateId()).isEqualTo(SAGA_ID);
            assertThat(releasedEvent.isPublished()).isFalse();
            assertThat(releasedEvent.getPayload())
                    .contains(SAGA_ID)
                    .contains(KEYCLOAK_ID)
                    .contains("FUNDS_RELEASED");

            assertThat(inboxEventRepository.existsById(failedEvent.getEventId())).isTrue();
        });

        verify(failedAcknowledgement).acknowledge();
    }

    @Test
    void shouldRollbackInboxRegistrationWhenReservationDoesNotExist() {
        insertBalance(INITIAL_BALANCE);

        TradeEvent failedEvent = createTradeEvent(TradeEventType.TRADE_FAILED);
        failedEvent.setEventId("failed-event-1");
        failedEvent.setQuantity(RESERVATION_AMOUNT);

        Acknowledgment acknowledgement = mock(Acknowledgment.class);

        assertThatThrownBy(() -> tradeEventConsumer.consume(failedEvent, acknowledgement))
                .isInstanceOf(ReservationNotFoundException.class);

        transactionTemplate.executeWithoutResult(status -> {

            assertThat(reservationRepository.findBySagaId(SAGA_ID)).isEmpty();
            assertThat(inboxEventRepository.existsById(failedEvent.getEventId())).isFalse();
            assertThat(outboxEventRepository.findAll().stream()
                    .filter(e -> e.getEventType().equals(TradeEventType.FUNDS_RELEASED.name()))
                    .count()
            ).isZero();

            Wallet wallet = walletRepository.findByKeycloakIdAndDisabledFalse(KEYCLOAK_ID)
                    .orElseThrow();

            Balance balance = wallet.getBalances().get(CURRENCY_USD);

            assertThat(balance.getQuantity()).isEqualByComparingTo(INITIAL_BALANCE);
            assertThat(balance.getLockedQty()).isEqualByComparingTo(BigDecimal.ZERO);
        });

        verify(acknowledgement, never()).acknowledge();
    }

    @Test
    void shouldRollbackReleaseWhenOutboxCreationFails() {
        insertBalance(INITIAL_BALANCE);

        TradeEvent requestedEvent = createTradeEvent(TradeEventType.TRADE_REQUESTED);
        Acknowledgment requestedAcknowledgement = mock(Acknowledgment.class);

        tradeEventConsumer.consume(requestedEvent, requestedAcknowledgement);

        TradeEvent failedEvent = createTradeEvent(TradeEventType.TRADE_FAILED);
        failedEvent.setEventId("failed-event-1");
        failedEvent.setQuantity(RESERVATION_AMOUNT);

        Acknowledgment failedAcknowledgement = mock(Acknowledgment.class);

        doThrow(new RuntimeException("Injected outbox failure"))
                .when(outboxEventRepository)
                .saveAndFlush(any(OutboxEvent.class));

        assertThatThrownBy(() -> tradeEventConsumer.consume(failedEvent, failedAcknowledgement))
                .isInstanceOf(RuntimeException.class)
                .hasMessage("Unable to create wallet outbox event for sagaId=" +
                        failedEvent.getSagaId()
                );

        transactionTemplate.executeWithoutResult(status -> {
            Wallet wallet = walletRepository.findByKeycloakIdAndDisabledFalse(KEYCLOAK_ID)
                    .orElseThrow();

            Balance balance = wallet.getBalances().get(CURRENCY_USD);

            Reservation reservation = reservationRepository.findBySagaId(SAGA_ID)
                    .orElseThrow();

            assertThat(balance.getQuantity()).isEqualByComparingTo("990.00");
            assertThat(balance.getLockedQty()).isEqualByComparingTo("10.00");

            assertThat(reservation.getRemainingAmount()).isEqualByComparingTo("10.00");
            assertThat(reservation.getStatus()).isEqualTo(ReservationStatus.ACTIVE);

            assertThat(outboxEventRepository.findAll().stream()
                    .filter(e -> e.getEventType().equals(TradeEventType.FUNDS_RESERVED.name()))
                    .count()
            ).isEqualTo(1);

            assertThat(outboxEventRepository.findAll().stream()
                    .filter(e -> e.getEventType().equals(TradeEventType.FUNDS_RELEASED.name()))
                    .count()
            ).isZero();

            assertThat(inboxEventRepository.existsById(failedEvent.getEventId())).isFalse();
        });

        verify(failedAcknowledgement, never()).acknowledge();
    }

    @Test
    void shouldNotReleaseFundsWhenReservationIsAlreadyReleased() {
        insertBalance(INITIAL_BALANCE);

        TradeEvent requestedEvent = createTradeEvent(TradeEventType.TRADE_REQUESTED);
        Acknowledgment requestedAcknowledgement = mock(Acknowledgment.class);

        tradeEventConsumer.consume(requestedEvent, requestedAcknowledgement);

        TradeEvent firstFailedEvent = createTradeEvent(TradeEventType.TRADE_FAILED);
        firstFailedEvent.setEventId("failed-event-1");
        firstFailedEvent.setQuantity(RESERVATION_AMOUNT);

        Acknowledgment firstAcknowledgement = mock(Acknowledgment.class);

        tradeEventConsumer.consume(firstFailedEvent, firstAcknowledgement);

        TradeEvent secondFailedEvent = createTradeEvent(TradeEventType.TRADE_FAILED);
        secondFailedEvent.setEventId("failed-event-2");
        secondFailedEvent.setQuantity(RESERVATION_AMOUNT);

        Acknowledgment secondAcknowledgement = mock(Acknowledgment.class);

        tradeEventConsumer.consume(secondFailedEvent, secondAcknowledgement);

        transactionTemplate.executeWithoutResult(status -> {
            Wallet wallet = walletRepository.findByKeycloakIdAndDisabledFalse(KEYCLOAK_ID)
                    .orElseThrow();

            Balance balance = wallet.getBalances().get(CURRENCY_USD);

            Reservation reservation = reservationRepository.findBySagaId(SAGA_ID)
                    .orElseThrow();

            assertThat(balance.getQuantity()).isEqualByComparingTo(INITIAL_BALANCE);
            assertThat(balance.getLockedQty()).isEqualByComparingTo(BigDecimal.ZERO);
            assertThat(reservation.getRemainingAmount()).isEqualByComparingTo(BigDecimal.ZERO);
            assertThat(reservation.getStatus()).isEqualTo(ReservationStatus.RELEASED);

            assertThat(outboxEventRepository.findAll().stream()
                    .filter(e -> e.getEventType().equals(TradeEventType.FUNDS_RELEASED.name()))
                    .count()
            ).isEqualTo(2);

            assertThat(inboxEventRepository.existsById(firstFailedEvent.getEventId())).isTrue();
            assertThat(inboxEventRepository.existsById(secondFailedEvent.getEventId())).isTrue();
        });

        verify(firstAcknowledgement).acknowledge();
        verify(secondAcknowledgement).acknowledge();
    }

    @Test
    void shouldPublishFundsReservationFailedWhenReserveCurrencyBalanceMissing() {
        insertBalance(INITIAL_BALANCE);

        TradeEvent event = createTradeEvent(TradeEventType.TRADE_REQUESTED);
        event.setFromCurrency("GBP");

        Acknowledgment acknowledgement = mock(Acknowledgment.class);

        tradeEventConsumer.consume(event, acknowledgement);

        transactionTemplate.executeWithoutResult(status -> {
            assertThat(reservationRepository.findBySagaId(SAGA_ID)).isEmpty();
            assertThat(inboxEventRepository.existsById(TRADE_EVENT_ID)).isTrue();
            assertReservationFailedOutbox("BALANCE_NOT_FOUND");

            Wallet wallet = walletRepository.findByKeycloakIdAndDisabledFalse(KEYCLOAK_ID).orElseThrow();
            Balance balance = wallet.getBalances().get(CURRENCY_USD);
            assertThat(balance.getQuantity()).isEqualByComparingTo(INITIAL_BALANCE);
            assertThat(balance.getLockedQty()).isEqualByComparingTo(BigDecimal.ZERO);
        });

        verify(acknowledgement).acknowledge();
    }

    @Test
    void shouldPublishFundsReservationFailedWhenAmountIsNotPositive() {
        insertBalance(INITIAL_BALANCE);

        TradeEvent event = createTradeEvent(TradeEventType.TRADE_REQUESTED);
        event.setQuantity(BigDecimal.ZERO);

        Acknowledgment acknowledgement = mock(Acknowledgment.class);

        tradeEventConsumer.consume(event, acknowledgement);

        transactionTemplate.executeWithoutResult(status -> {
            assertThat(reservationRepository.findBySagaId(SAGA_ID)).isEmpty();
            assertThat(inboxEventRepository.existsById(TRADE_EVENT_ID)).isTrue();
            assertReservationFailedOutbox("INVALID_AMOUNT");
        });

        verify(acknowledgement).acknowledge();
    }

    @Test
    void shouldRollbackConfirmationWhenExecutedQuantityExceedsReservation() {
        insertBalance(INITIAL_BALANCE);

        TradeEvent requestedEvent = createTradeEvent(TradeEventType.TRADE_REQUESTED);
        tradeEventConsumer.consume(requestedEvent, mock(Acknowledgment.class));

        TradeEvent executedEvent = createTradeEvent(TradeEventType.TRADE_EXECUTED);
        executedEvent.setEventId("executed-event-1");
        executedEvent.setQuantity(new BigDecimal("20.00"));
        executedEvent.setReceivedQty(new BigDecimal("19.00"));

        Acknowledgment executedAck = mock(Acknowledgment.class);

        assertThatThrownBy(() -> tradeEventConsumer.consume(executedEvent, executedAck))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Executed quantity exceeds reservation");

        transactionTemplate.executeWithoutResult(status -> {
            Wallet wallet = walletRepository.findByKeycloakIdAndDisabledFalse(KEYCLOAK_ID).orElseThrow();
            Balance balance = wallet.getBalances().get(CURRENCY_USD);
            Reservation reservation = reservationRepository.findBySagaId(SAGA_ID).orElseThrow();

            assertThat(balance.getQuantity()).isEqualByComparingTo("990.00");
            assertThat(balance.getLockedQty()).isEqualByComparingTo(RESERVATION_AMOUNT);
            assertThat(reservation.getRemainingAmount()).isEqualByComparingTo(RESERVATION_AMOUNT);
            assertThat(reservation.getStatus()).isEqualTo(ReservationStatus.ACTIVE);
            assertThat(outboxEventRepository.findAll().stream()
                    .filter(e -> e.getEventType().equals(TradeEventType.FUNDS_CONFIRMED.name()))
                    .count()).isZero();
            assertThat(inboxEventRepository.existsById(executedEvent.getEventId())).isFalse();
        });

        verify(executedAck, never()).acknowledge();
    }

    @Test
    void shouldThrowWhenConfirmingReservationBelongingToDifferentUser() {
        insertBalance(INITIAL_BALANCE);
        createWalletForUser("keycloak-2", new BigDecimal("500.00"));

        TradeEvent requestedEvent = createTradeEvent(TradeEventType.TRADE_REQUESTED);
        tradeEventConsumer.consume(requestedEvent, mock(Acknowledgment.class));

        TradeEvent executedEvent = createTradeEvent(TradeEventType.TRADE_EXECUTED);
        executedEvent.setEventId("executed-event-1");
        executedEvent.setKeycloakId("keycloak-2"); // different from the reservation's owner
        executedEvent.setQuantity(RESERVATION_AMOUNT);
        executedEvent.setReceivedQty(new BigDecimal("9.50"));

        Acknowledgment executedAck = mock(Acknowledgment.class);

        assertThatThrownBy(() -> tradeEventConsumer.consume(executedEvent, executedAck))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Reservation does not belong to user:keycloak-2");

        transactionTemplate.executeWithoutResult(status -> {
            Reservation reservation = reservationRepository.findBySagaId(SAGA_ID).orElseThrow();
            assertThat(reservation.getStatus()).isEqualTo(ReservationStatus.ACTIVE);
            assertThat(reservation.getRemainingAmount()).isEqualByComparingTo(RESERVATION_AMOUNT);
            assertThat(inboxEventRepository.existsById(executedEvent.getEventId())).isFalse();
        });

        verify(executedAck, never()).acknowledge();
    }

    @Test
    void shouldThrowWhenReleasingReservationBelongingToDifferentUser() {
        insertBalance(INITIAL_BALANCE);
        createWalletForUser("keycloak-2", new BigDecimal("500.00"));

        TradeEvent requestedEvent = createTradeEvent(TradeEventType.TRADE_REQUESTED);
        tradeEventConsumer.consume(requestedEvent, mock(Acknowledgment.class));

        TradeEvent failedEvent = createTradeEvent(TradeEventType.TRADE_FAILED);
        failedEvent.setEventId("failed-event-1");
        failedEvent.setKeycloakId("keycloak-2");
        failedEvent.setQuantity(RESERVATION_AMOUNT);

        Acknowledgment failedAck = mock(Acknowledgment.class);

        assertThatThrownBy(() -> tradeEventConsumer.consume(failedEvent, failedAck))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Reservation does not belong to user: keycloak-2");

        transactionTemplate.executeWithoutResult(status -> {
            Reservation reservation = reservationRepository.findBySagaId(SAGA_ID).orElseThrow();
            assertThat(reservation.getStatus()).isEqualTo(ReservationStatus.ACTIVE);
            assertThat(inboxEventRepository.existsById(failedEvent.getEventId())).isFalse();
        });

        verify(failedAck, never()).acknowledge();
    }

    @Test
    void shouldHandleConcurrentReservations() throws Exception {
        insertBalance(new BigDecimal("100.00"));

        int concurrentRequests = 20;
        BigDecimal reservationAmount = new BigDecimal("10.00");

        ExecutorService executor = Executors.newFixedThreadPool(concurrentRequests);

        try {
            CountDownLatch start = new CountDownLatch(1);

            List<CompletableFuture<ReservationResult>> futures = IntStream.range(0, concurrentRequests)
                    .mapToObj(i -> CompletableFuture.supplyAsync(() -> {
                        try {
                            start.await();

                            TradeEvent event = createTradeEvent(TradeEventType.TRADE_REQUESTED);
                            event.setEventId("event-" + i);
                            event.setSagaId("saga-" + i);
                            event.setQuantity(reservationAmount);

                            return transactionTemplate.execute(status ->
                                    walletService.reserve(KEYCLOAK_ID, event));

                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new RuntimeException(e);
                        }
                    }, executor))
                    .toList();

            start.countDown();

            List<ReservationResult> results = futures.stream()
                    .map(CompletableFuture::join)
                    .toList();

            long successfulReservations = results.stream()
                    .filter(ReservationResult::success)
                    .count();

            long failedReservations = results.stream()
                    .filter(e -> !e.success())
                    .count();

            assertThat(successfulReservations).isEqualTo(10);
            assertThat(failedReservations).isEqualTo(10);

            transactionTemplate.executeWithoutResult(status -> {
                Wallet wallet = walletRepository.findByKeycloakIdAndDisabledFalse(KEYCLOAK_ID)
                        .orElseThrow();

                Balance balance = wallet.getBalances().get(CURRENCY_USD);

                assertThat(balance.getQuantity()).isEqualByComparingTo("0.00");
                assertThat(balance.getLockedQty()).isEqualByComparingTo("100.00");
                assertThat(reservationRepository.count()).isEqualTo(10);

                List<Reservation> reservations = reservationRepository.findAll();

                assertThat(reservations)
                        .allMatch(r -> r.getStatus() == ReservationStatus.ACTIVE);
                assertThat(reservations)
                        .allMatch(r -> r.getQuantity().compareTo(reservationAmount) == 0);
                assertThat(reservations)
                        .allMatch(r -> r.getRemainingAmount().compareTo(reservationAmount) == 0);
            });

        } finally {
            executor.shutdown();
            assertThat(executor.awaitTermination(10, TimeUnit.SECONDS))
                    .isTrue();
        }
    }

    @Test
    void shouldHandleConcurrentPartialFillConfirmationsWithoutLostUpdates() throws Exception {
        insertBalance(INITIAL_BALANCE);

        TradeEvent requestedEvent = createTradeEvent(TradeEventType.TRADE_REQUESTED);
        requestedEvent.setQuantity(new BigDecimal("100.00"));
        tradeEventConsumer.consume(requestedEvent, mock(Acknowledgment.class));

        int concurrentFills = 10;
        BigDecimal fillAmount = new BigDecimal("10.00");
        BigDecimal receivedPerFill = new BigDecimal("9.50");

        ExecutorService executor = Executors.newFixedThreadPool(concurrentFills);
        try {
            CountDownLatch start = new CountDownLatch(1);

            List<CompletableFuture<Void>> futures = IntStream.range(0, concurrentFills)
                    .mapToObj(i -> CompletableFuture.runAsync(() -> {
                        try {
                            start.await();
                            TradeEvent executedEvent = createTradeEvent(TradeEventType.TRADE_EXECUTED);
                            executedEvent.setEventId("executed-fill-" + i);
                            executedEvent.setQuantity(fillAmount);
                            executedEvent.setReceivedQty(receivedPerFill);
                            tradeEventConsumer.consume(executedEvent, mock(Acknowledgment.class));
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new RuntimeException(e);
                        }
                    }, executor))
                    .toList();

            start.countDown();
            futures.forEach(CompletableFuture::join);

            transactionTemplate.executeWithoutResult(status -> {
                Wallet wallet = walletRepository.findByKeycloakIdAndDisabledFalse(KEYCLOAK_ID).orElseThrow();
                Balance fromBalance = wallet.getBalances().get(CURRENCY_USD);
                Balance toBalance = wallet.getBalances().get(CURRENCY_EUR);
                Reservation reservation = reservationRepository.findBySagaId(SAGA_ID).orElseThrow();

                assertThat(fromBalance.getLockedQty()).isEqualByComparingTo(BigDecimal.ZERO);
                assertThat(fromBalance.getQuantity()).isEqualByComparingTo("900.00");

                assertThat(toBalance.getQuantity()).isEqualByComparingTo("95.00");
                assertThat(reservation.getRemainingAmount()).isEqualByComparingTo(BigDecimal.ZERO);
                assertThat(reservation.getStatus()).isEqualTo(ReservationStatus.CONFIRMED);

                long confirmedEvents = outboxEventRepository.findAll().stream()
                        .filter(e -> e.getEventType().equals(TradeEventType.FUNDS_CONFIRMED.name()))
                        .count();
                assertThat(confirmedEvents).isEqualTo(concurrentFills);
            });
        } finally {
            executor.shutdown();
            assertThat(executor.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
        }
    }

    private void createWalletForUser(String keycloakId, BigDecimal amount) {
        transactionTemplate.executeWithoutResult(status -> {
            UserEvent event = new UserEvent(
                    UUID.randomUUID().toString(),
                    UserEventType.CREATED,
                    USER_ID,
                    keycloakId,
                    "username-" + USER_ID,
                    USER_ID + "@test.com",
                    null,
                    Instant.now());
            walletService.createWallet(event);

            Wallet wallet = walletRepository.findByKeycloakIdAndDisabledFalse(keycloakId).orElseThrow();
            Balance balance = wallet.getBalances().get(CURRENCY_USD);
            balance.setQuantity(amount);
            balance.setLockedQty(BigDecimal.ZERO);
            walletRepository.saveAndFlush(wallet);
        });
    }

    private void insertBalance(BigDecimal amount) {
        transactionTemplate.executeWithoutResult(e -> {
            walletService.createWallet(createUserCreatedEvent());

            Wallet wallet = walletRepository.findByKeycloakIdAndDisabledFalse(KEYCLOAK_ID)
                    .orElseThrow();

            Balance balance = wallet.getBalances().get(CURRENCY_USD);
            balance.setQuantity(amount);
            balance.setLockedQty(BigDecimal.ZERO);

            walletRepository.saveAndFlush(wallet);
        });
    }

    private void assertReservationFailedOutbox(String reasonPrefix) {
        List<OutboxEvent> outboxEvents = outboxEventRepository.findAll();
        assertThat(outboxEvents).hasSize(1);

        OutboxEvent outboxEvent = outboxEvents.get(0);
        assertThat(outboxEvent.getAggregateId()).isEqualTo(SAGA_ID);
        assertThat(outboxEvent.getEventType())
                .isEqualTo(TradeEventType.FUNDS_RESERVATION_FAILED.name());
        assertThat(outboxEvent.isPublished()).isFalse();

        TradeEvent payload;
        try {
            payload = objectMapper.readValue(outboxEvent.getPayload(), TradeEvent.class);
        } catch (JsonProcessingException e) {
            throw new RuntimeException(e);
        }

        assertThat(payload.getSagaId()).isEqualTo(SAGA_ID);
        assertThat(payload.getTradeEventType()).isEqualTo(TradeEventType.FUNDS_RESERVATION_FAILED);
        assertThat(payload.getKeycloakId()).isEqualTo(KEYCLOAK_ID);
        assertThat(payload.getReason()).startsWith(reasonPrefix);
    }

}
