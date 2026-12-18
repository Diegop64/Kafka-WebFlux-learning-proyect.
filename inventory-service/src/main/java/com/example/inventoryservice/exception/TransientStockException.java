package com.example.inventoryservice.exception;

/**
 * Fallo temporal (en la vida real: base de datos caída un momento, timeout de red...).
 * Tiene sentido reintentarlo con espera creciente (backoff).
 */
public class TransientStockException extends RuntimeException {
    public TransientStockException(String message) {
        super(message);
    }
}
