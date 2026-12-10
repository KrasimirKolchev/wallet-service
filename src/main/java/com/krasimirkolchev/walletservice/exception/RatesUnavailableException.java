package com.krasimirkolchev.walletservice.exception;

public class RatesUnavailableException extends RuntimeException {
    public RatesUnavailableException(String message, Throwable cause) {
        super("Rates Service unavailable provider: " + message, cause);
    }

    public RatesUnavailableException(Throwable cause) {
        super("Rates Service unavailable provider: " + cause);
    }
}
