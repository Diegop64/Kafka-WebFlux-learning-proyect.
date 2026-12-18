package com.example.inventoryservice.exception;

/**
 * El pedido viola una regla de negocio (por ejemplo, cantidad negativa).
 * Reintentarlo no lo arreglará nunca: el manejador de errores lo envía directamente a la DLT.
 */
public class InvalidOrderException extends RuntimeException {
    public InvalidOrderException(String message) {
        super(message);
    }
}
