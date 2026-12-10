package com.krasimirkolchev.walletservice.dto;

public record BalanceResponse(String currency, Double amount, Double balance) {
}
