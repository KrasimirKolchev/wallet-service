package com.krasimirkolchev.walletservice.dto;

import jakarta.validation.constraints.NotEmpty;

import java.util.List;

public record BalanceChangeRequest(@NotEmpty List<BalanceChange> balanceChanges) {
}
