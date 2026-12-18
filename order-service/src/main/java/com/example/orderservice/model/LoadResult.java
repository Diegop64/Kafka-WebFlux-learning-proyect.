package com.example.orderservice.model;

import java.util.Map;
import java.util.TreeMap;

/**
 * Resultado del generador de carga: cuántos pedidos se enviaron, cuánto tardó
 * y cómo se repartieron entre las particiones.
 */
public record LoadResult(long sent, long millis, double ordersPerSecond, Map<Integer, Long> perPartition) {

    /** Acumulador mutable que usa {@code Flux.collect}. Solo lo toca un hilo a la vez. */
    public static final class Stats {
        private long sent;
        private final Map<Integer, Long> perPartition = new TreeMap<>();

        public void add(OrderAccepted accepted) {
            sent++;
            perPartition.merge(accepted.partition(), 1L, Long::sum);
        }

        public LoadResult finish(long millis) {
            double rate = millis == 0 ? sent : sent * 1000.0 / millis;
            return new LoadResult(sent, millis, Math.round(rate * 10) / 10.0, perPartition);
        }
    }
}
