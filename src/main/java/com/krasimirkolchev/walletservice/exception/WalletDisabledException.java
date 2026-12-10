package com.krasimirkolchev.walletservice.exception;

public class WalletDisabledException extends RuntimeException {
    public WalletDisabledException(String message) {
        super(message);
    }
}
