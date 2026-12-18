# Comandos curl (PowerShell)

En PowerShell, `curl` puede ser un alias de `Invoke-WebRequest`. Usa **`curl.exe`** para el curl de verdad.
Las comillas del JSON se escapan con `\"` dentro de una cadena entre comillas dobles.

## order-service (8091)

```powershell
# Crear un pedido
curl.exe -X POST http://localhost:8091/api/orders -H "Content-Type: application/json" -d "{\"productId\":\"sku-123\",\"quantity\":5}"

# Generador de carga
curl.exe -X POST "http://localhost:8091/api/orders/random?count=2000&products=10&concurrency=32"

# Laboratorios de errores
curl.exe -X POST http://localhost:8091/api/orders/poison
curl.exe -X POST http://localhost:8091/api/orders/invalid
curl.exe -X POST http://localhost:8091/api/orders/flaky
curl.exe -X POST http://localhost:8091/api/orders/duplicate
```

## inventory-service (8092)

```powershell
curl.exe http://localhost:8092/api/inventory
curl.exe http://localhost:8092/api/dlt

# Server-Sent Events en vivo (-N desactiva el buffer). Déjalo abierto y lanza pedidos desde otra terminal.
curl.exe -N http://localhost:8092/api/inventory/stream
```

## analytics-service (8093)

```powershell
curl.exe http://localhost:8093/api/analytics/units-sold
curl.exe "http://localhost:8093/api/analytics/sales/sku-1?minutes=15"
curl.exe http://localhost:8093/api/analytics/stock/sku-1
curl.exe http://localhost:8093/api/analytics/topology

# Ventas por minuto en vivo y alertas de stock bajo (SSE)
curl.exe -N http://localhost:8093/api/analytics/sales/stream
curl.exe -N http://localhost:8093/api/analytics/alerts/stream
```
