package com.krasimirkolchev.walletservice.service;

import com.krasimirkolchev.walletservice.enums.ReservationStatus;
import com.krasimirkolchev.walletservice.exception.InvalidReservationTransitionException;
import com.krasimirkolchev.walletservice.persistence.Reservation;
import org.springframework.stereotype.Service;

import static com.krasimirkolchev.walletservice.enums.ReservationStatus.*;

@Service
public class ReservationStateMachine {

    public void changeStatus(Reservation reservation, ReservationStatus nextStatus) {
        ReservationStatus currentStatus = reservation.getStatus();

        if (!isValidState(currentStatus, nextStatus)) {
            throw new InvalidReservationTransitionException(currentStatus, nextStatus);
        }

        reservation.setStatus(nextStatus);
    }

    private boolean isValidState(ReservationStatus currentStatus, ReservationStatus nextStatus) {
        return switch (currentStatus) {
            case ACTIVE -> nextStatus == CONFIRMED || nextStatus == RELEASED;
            case CONFIRMED, RELEASED -> false;
        };
    }
}
