package com.krasimirkolchev.walletservice.dto;

import java.time.Instant;
import java.util.Map;

public record WalletResponse(
        String userId,
        String currencyId,
        Instant createdAt,
        Map<String, BalanceResponse> balances) {
}
