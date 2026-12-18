package com.example.inventoryservice.model;

import java.time.Instant;

/** Un mensaje que acabó en la DLT, con el motivo y su posición original. */
public record DeadLetter(
        String value,
        String exceptionClass,
        /** Excepción original envuelta por Spring (por ejemplo, InvalidOrderException). */
        String causeClass,
        String exceptionMessage,
        Integer originalPartition,
        Long originalOffset,
        Instant receivedAt
) {
}
