package com.example.analyticsservice.model;

/** Respuesta de la API: unidades vendidas en total de un producto (consulta al state store). */
public record UnitsSold(String productId, long units) {
}
