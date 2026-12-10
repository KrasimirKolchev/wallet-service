package com.krasimirkolchev.walletservice.messaging;

import com.krasimirkolchev.apicommon.enums.TradeEventType;
import com.krasimirkolchev.apicommon.event.TradeEvent;
import com.krasimirkolchev.walletservice.dto.ReservationResult;
import com.krasimirkolchev.walletservice.service.InboxService;
import com.krasimirkolchev.walletservice.service.WalletService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.UUID;

@Slf4j
@Service
public class TradeEventProcessor {
    private final InboxService inboxService;
    private final WalletOutboxService outboxService;
    private final WalletService walletService;

    @Autowired
    public TradeEventProcessor(InboxService inboxService,
                               WalletOutboxService outboxService,
                               WalletService walletService) {
        this.inboxService = inboxService;
        this.outboxService = outboxService;
        this.walletService = walletService;
    }

    @Transactional
    public boolean process(TradeEvent event) {
        if (!inboxService.register(event.getEventId())) {
            return false;
        }

        switch (event.getTradeEventType()) {
            case TRADE_REQUESTED -> handleTradeRequested(event);
            case TRADE_EXECUTED -> handleTradeExecuted(event);
            case TRADE_FAILED -> handleTradeFailed(event);
            default -> throw new IllegalArgumentException(
                    "Unexpected trade event type for wallet: " + event.getTradeEventType()
            );
        }
        return true;
    }

    @Transactional
    public void handleTradeRequested(TradeEvent event) {
        ReservationResult result = walletService.reserve(event.getKeycloakId(), event);

        outboxService.save(result.success() ? buildReserved(event) : buildReservationFailed(event, result.reason()));
    }

    @Transactional
    public void handleTradeExecuted(TradeEvent event) {
        boolean confirmed = walletService.confirm(event.getKeycloakId(), event);

        if (confirmed) {
            outboxService.save(buildFundsConfirmed(event));
        }
    }

    @Transactional
    public void handleTradeFailed(TradeEvent event) {
        boolean released = walletService.release(event.getKeycloakId(), event);

        if (released) {
            outboxService.save(buildFundsReleased(event));
        }
    }

    private TradeEvent buildReserved(TradeEvent event) {
        TradeEvent reserved = new TradeEvent();
        reserved.setEventId(UUID.randomUUID().toString());
        reserved.setSagaId(event.getSagaId());
        reserved.setTradeEventType(TradeEventType.FUNDS_RESERVED);
        reserved.setKeycloakId(event.getKeycloakId());
        reserved.setFromCurrency(event.getFromCurrency());
        reserved.setToCurrency(event.getToCurrency());
        reserved.setQuantity(event.getQuantity());
        reserved.setReceivedQty(null);
        reserved.setCreatedAt(Instant.now());

        return reserved;
    }

    private TradeEvent buildReservationFailed(TradeEvent event, String reason) {
        TradeEvent failed = new TradeEvent();
        failed.setEventId(UUID.randomUUID().toString());
        failed.setSagaId(event.getSagaId());
        failed.setTradeEventType(TradeEventType.FUNDS_RESERVATION_FAILED);
        failed.setKeycloakId(event.getKeycloakId());
        failed.setFromCurrency(event.getFromCurrency());
        failed.setToCurrency(event.getToCurrency());
        failed.setQuantity(event.getQuantity());
        failed.setCreatedAt(Instant.now());
        failed.setReason(reason);

        return failed;
    }

    private TradeEvent buildFundsConfirmed(TradeEvent event) {
        TradeEvent confirmed = new TradeEvent();
        confirmed.setEventId(UUID.randomUUID().toString());
        confirmed.setSagaId(event.getSagaId());
        confirmed.setTradeEventType(TradeEventType.FUNDS_CONFIRMED);
        confirmed.setKeycloakId(event.getKeycloakId());
        confirmed.setCreatedAt(Instant.now());
        return confirmed;
    }

    private TradeEvent buildFundsReleased(TradeEvent event) {
        TradeEvent released = new TradeEvent();
        released.setEventId(UUID.randomUUID().toString());
        released.setSagaId(event.getSagaId());
        released.setTradeEventType(TradeEventType.FUNDS_RELEASED);
        released.setKeycloakId(event.getKeycloakId());
        released.setCreatedAt(Instant.now());
        return released;
    }
}
