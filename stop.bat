@echo off
setlocal
cd /d "%~dp0"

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

for %%T in (DP_SERVER DP_CLIENT1 DP_CLIENT2 DP_REQUESTER) do (
  taskkill /FI "IMAGENAME eq cmd.exe" /FI "WINDOWTITLE eq %%T*" /T /F >nul 2>&1
)

%COMPOSE% down --remove-orphans
