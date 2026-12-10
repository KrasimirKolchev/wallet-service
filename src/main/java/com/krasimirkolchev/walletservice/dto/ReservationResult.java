package com.krasimirkolchev.walletservice.dto;

import com.krasimirkolchev.walletservice.enums.ReservationFailureReason;

public record ReservationResult(boolean success, String reason) {
    public static ReservationResult ok() {
        return new ReservationResult(true, null);
    }
    public static ReservationResult rejected(ReservationFailureReason r, String msg) {
        return new ReservationResult(false, r + ": " + msg);
    }
}
