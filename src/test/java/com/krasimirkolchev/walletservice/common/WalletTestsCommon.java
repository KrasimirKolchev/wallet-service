package com.krasimirkolchev.walletservice.common;

import com.krasimirkolchev.apicommon.dto.ConversionResponse;
import com.krasimirkolchev.apicommon.enums.RateStatus;
import com.krasimirkolchev.apicommon.enums.UserEventType;
import com.krasimirkolchev.apicommon.event.TradeEvent;
import com.krasimirkolchev.apicommon.enums.TradeEventType;
import com.krasimirkolchev.apicommon.event.UserEvent;
import com.krasimirkolchev.walletservice.enums.ReservationStatus;
import com.krasimirkolchev.walletservice.persistence.Balance;
import com.krasimirkolchev.walletservice.persistence.Reservation;
import com.krasimirkolchev.walletservice.persistence.Wallet;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.util.LinkedHashMap;

public class WalletTestsCommon {
    public static final int SCALE = 8;
    public static final String USER_ID = "user-1";
    public static final String KEYCLOAK_ID = "keycloak-1";
    public static final String SAGA_ID = "saga-1";
    public static final String EVENT_ID = "event-1";
    public static final String TRADE_EVENT_ID = "trade-event-1";
    public static final String CURRENCY_USD = "USD";
    public static final String CURRENCY_EUR = "EUR";

    public static Wallet createWallet() {
        Wallet wallet = new Wallet(KEYCLOAK_ID, CURRENCY_USD, new LinkedHashMap<>());

        wallet.getBalances().put(
                CURRENCY_USD,
                new Balance(CURRENCY_USD, new BigDecimal("100.00"), BigDecimal.ZERO)
        );

        return wallet;
    }

    public static UserEvent createUserCreatedEvent() {
        return new UserEvent(
                EVENT_ID,
                UserEventType.CREATED,
                USER_ID,
                KEYCLOAK_ID,
                "username",
                "email@test.com",
                null,
                Instant.now()
        );
    }

    public static Reservation createReservation(String remaining, ReservationStatus status) {
        Reservation reservation = new Reservation();

        reservation.setSagaId(SAGA_ID);
        reservation.setKeycloakId(KEYCLOAK_ID);
        reservation.setCurrency(CURRENCY_USD);
        reservation.setQuantity(new BigDecimal("40.00"));
        reservation.setRemainingAmount(new BigDecimal(remaining));
        reservation.setStatus(status);
        reservation.setCreatedAt(Instant.now());
        reservation.setUpdatedAt(Instant.now());

        return reservation;
    }

    public static TradeEvent createTradeEvent() {
        TradeEvent event = new TradeEvent();

        event.setEventId(TRADE_EVENT_ID);
        event.setSagaId(SAGA_ID);
        event.setTradeEventType(TradeEventType.TRADE_REQUESTED);
        event.setKeycloakId(KEYCLOAK_ID);
        event.setFromCurrency(CURRENCY_USD);
        event.setToCurrency(CURRENCY_EUR);
        event.setQuantity(new BigDecimal(10));
        event.setReceivedQty(new BigDecimal(0));
        event.setCreatedAt(Instant.now());

        return event;
    }

    public static TradeEvent createTradeEvent(String quantity, String receivedQty) {
        TradeEvent event = createTradeEvent();
        event.setQuantity(new BigDecimal(quantity));
        event.setReceivedQty(receivedQty != null ? new BigDecimal(receivedQty) : null);
        return event;
    }

    public static TradeEvent createTradeEvent(TradeEventType eventType) {
        TradeEvent event = createTradeEvent();
        event.setTradeEventType(eventType);
        return event;
    }

    public static ConversionResponse conversion(
            String from,
            String to,
            String input,
            String rate) {

        BigDecimal inputAmount = new BigDecimal(input);
        BigDecimal outputRate = new BigDecimal(rate);

        BigDecimal outputAmount = inputAmount
                .multiply(outputRate)
                .setScale(SCALE, RoundingMode.HALF_UP);

        return new ConversionResponse(
                from,
                to,
                inputAmount,
                outputRate,
                outputAmount,
                RateStatus.FRESH,
                Instant.now(),
                "cmc"
        );
    }
}
