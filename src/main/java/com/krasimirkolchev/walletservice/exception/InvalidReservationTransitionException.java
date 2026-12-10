package com.krasimirkolchev.walletservice.exception;

import com.krasimirkolchev.walletservice.enums.ReservationStatus;

public class InvalidReservationTransitionException extends RuntimeException {
    public InvalidReservationTransitionException(ReservationStatus current, ReservationStatus next) {
        super("Invalid reservation transition from " + current + " to " + next);
    }
}
