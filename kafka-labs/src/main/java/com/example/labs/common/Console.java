package com.example.labs.common;

/** Salida por consola legible para los laboratorios. */
public final class Console {

    private Console() {
    }

    public static void title(String text) {
        System.out.println();
        System.out.println("=".repeat(78));
        System.out.println(" " + text);
        System.out.println("=".repeat(78));
    }

    public static void step(String text) {
        System.out.println();
        System.out.println("--- " + text);
    }

    public static void info(String format, Object... args) {
        System.out.println("    " + String.format(format, args));
    }

    public static void lesson(String text) {
        System.out.println();
        System.out.println("  >> " + text);
    }

    public static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
