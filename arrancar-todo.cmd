@echo off
rem Arranca Kafka (Docker) y abre una ventana de Windows Terminal con una pestana por proyecto.
rem Doble clic para ejecutarlo. Se puede ejecutar desde cualquier carpeta.
setlocal
set "ROOT=%~dp0"
if "%ROOT:~-1%"=="\" set "ROOT=%ROOT:~0,-1%"

echo [1/3] Comprobando Docker...
docker info >nul 2>nul
if errorlevel 1 (
  echo.
  echo Docker no responde. Abre Docker Desktop, espera a que diga "Engine running" y vuelve a ejecutar esto.
  pause
  exit /b 1
)

echo [2/3] Arrancando Kafka (espera a que este listo)...
docker compose -f "%ROOT%\docker-compose.yml" up -d --wait
if errorlevel 1 (
  echo.
  echo No se pudo arrancar Kafka. Mira el mensaje de arriba.
  pause
  exit /b 1
)

echo [3/3] Abriendo los servicios...
where wt >nul 2>nul
if errorlevel 1 goto fallback

rem Windows Terminal: una ventana con 4 pestanas. El ";" separa las pestanas (lo interpreta wt, no cmd).
wt new-tab --title "order-service (8091)"     --suppressApplicationTitle -d "%ROOT%\order-service"     powershell -NoExit -Command ".\mvnw.cmd spring-boot:run" ; ^
   new-tab --title "inventory-service (8092)" --suppressApplicationTitle -d "%ROOT%\inventory-service" powershell -NoExit -Command ".\mvnw.cmd spring-boot:run" ; ^
   new-tab --title "analytics-service (8093)" --suppressApplicationTitle -d "%ROOT%\analytics-service" powershell -NoExit -Command ".\mvnw.cmd spring-boot:run" ; ^
   new-tab --title "dashboard (8090)"         --suppressApplicationTitle -d "%ROOT%\dashboard"         powershell -NoExit -Command ".\mvnw.cmd spring-boot:run"
goto abrir

:fallback
rem Sin Windows Terminal: cuatro ventanas de PowerShell sueltas.
echo No se encontro Windows Terminal (wt). Abro cuatro ventanas de PowerShell.
start "order-service"     /D "%ROOT%\order-service"     powershell -NoExit -Command ".\mvnw.cmd spring-boot:run"
start "inventory-service" /D "%ROOT%\inventory-service" powershell -NoExit -Command ".\mvnw.cmd spring-boot:run"
start "analytics-service" /D "%ROOT%\analytics-service" powershell -NoExit -Command ".\mvnw.cmd spring-boot:run"
start "dashboard"         /D "%ROOT%\dashboard"         powershell -NoExit -Command ".\mvnw.cmd spring-boot:run"

:abrir
echo.
echo Abriendo el panel en el navegador dentro de 45 segundos (Maven tarda un poco en arrancar)...
timeout /t 45 /nobreak >nul
start "" http://localhost:8090
endlocal
