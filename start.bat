@echo off
setlocal EnableExtensions
cd /d "%~dp0"

where docker >nul 2>&1
if errorlevel 1 (
  echo Docker nu este disponibil in PATH.
  exit /b 1
)

set "COMPOSE=docker compose"
docker compose version >nul 2>&1
if errorlevel 1 (
  docker-compose version >nul 2>&1
  if errorlevel 1 (
    echo Docker Compose nu este disponibil.
    exit /b 1
  )
  set "COMPOSE=docker-compose"
)

docker info >nul 2>&1
if errorlevel 1 (
  echo Docker nu ruleaza. Porneste Docker Desktop si ruleaza din nou start.bat.
  exit /b 1
)

echo Construiesc si pornesc serverul plus doi clienti procesatori...
%COMPOSE% up --build -d server client1 client2
if errorlevel 1 exit /b 1

timeout /t 2 /nobreak >nul

start "DP_SERVER" cmd /k "cd /d ""%~dp0"" & %COMPOSE% logs -f server"
start "DP_CLIENT1" cmd /k "cd /d ""%~dp0"" & %COMPOSE% logs -f client1"
start "DP_CLIENT2" cmd /k "cd /d ""%~dp0"" & %COMPOSE% logs -f client2"
start "DP_REQUESTER" cmd /k "cd /d ""%~dp0"" & echo Exemple: & echo %COMPOSE% run --rm requester python client.py clients & echo %COMPOSE% run --rm requester python client.py submit tasks/exit_with_code.py 0 & echo %COMPOSE% run --rm requester python client.py submit tasks/exit_with_code.py 7"

echo Sistem pornit. Foloseste fereastra DP_REQUESTER pentru comenzi de trimitere task.
