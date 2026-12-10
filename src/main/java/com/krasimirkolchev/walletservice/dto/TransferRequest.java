package com.krasimirkolchev.walletservice.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Positive;

import java.math.BigDecimal;

public record TransferRequest(
        @NotBlank
        String currencyFrom,
        @NotBlank
        String currencyTo,
        @NotBlank
        @Positive
        BigDecimal amount) {
}
