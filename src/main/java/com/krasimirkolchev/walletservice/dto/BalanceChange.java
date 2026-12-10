package com.krasimirkolchev.walletservice.dto;

import com.krasimirkolchev.walletservice.enums.TransactionType;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Positive;

import java.math.BigDecimal;

public record BalanceChange(
        @NotBlank
        String currency,
        @NotBlank
        @Positive
        BigDecimal amount,
        @NotBlank
        TransactionType transactionType) {
}
