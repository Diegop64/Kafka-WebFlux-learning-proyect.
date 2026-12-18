@echo off
rem Para Kafka conservando sus datos. Los servicios se paran con Ctrl+C en cada pestana (o cerrando la ventana).
rem Para borrar tambien los datos de Kafka: docker compose down
setlocal
set "ROOT=%~dp0"
if "%ROOT:~-1%"=="\" set "ROOT=%ROOT:~0,-1%"

echo Primero para los servicios: Ctrl+C en cada pestana de Windows Terminal.
echo Despues pulsa una tecla para parar Kafka (los datos se conservan).
pause >nul
docker compose -f "%ROOT%\docker-compose.yml" stop
echo.
pause
endlocal
