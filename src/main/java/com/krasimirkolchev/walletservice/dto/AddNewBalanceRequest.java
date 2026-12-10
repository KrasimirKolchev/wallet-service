package com.krasimirkolchev.walletservice.dto;

import jakarta.validation.constraints.NotBlank;

public record AddNewBalanceRequest(@NotBlank String currency) {
}
