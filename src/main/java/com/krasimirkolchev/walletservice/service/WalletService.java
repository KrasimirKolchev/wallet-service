package com.krasimirkolchev.walletservice.service;

import com.krasimirkolchev.apicommon.event.TradeEvent;
import com.krasimirkolchev.apicommon.event.UserEvent;
import com.krasimirkolchev.walletservice.dto.*;

public interface WalletService {
    void createWallet(UserEvent event);

    WalletResponse addCurrency(String keycloakId, AddNewBalanceRequest request);

    WalletResponse getUserWallet(String keycloakId);

    WalletResponse walletOperation(String keycloakId, BalanceChangeRequest request);

    WalletResponse transfer(String keycloakId, TransferRequest request);

    void disableWallet(String userId);

    ReservationResult reserve(String keycloakId, TradeEvent tradeEvent);

    boolean confirm(String keycloakId, TradeEvent tradeEvent);

    boolean release(String keycloakId, TradeEvent tradeEvent);
}
