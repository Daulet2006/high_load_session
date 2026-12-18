@echo off
rem OmniStock: build, start and seed the whole stack. Windows cmd and PowerShell 5.
rem   cmd:          start.cmd
rem   PowerShell:   .\start.cmd
rem Needs only Docker Desktop (curl ships with Windows 10/11). Stop and delete data: docker compose down -v
setlocal
cd /d "%~dp0"
set INV=http://localhost:8082

docker info >nul 2>&1 || (echo Docker is not running: start Docker Desktop & exit /b 1)

echo == Building and starting 24 containers (first build 3-5 min)
docker compose up -d --build || exit /b 1

echo == Waiting for inventory-service
set /a n=0
:wait
curl -sf -o nul %INV%/healthz && goto ready
set /a n+=1
if %n% gtr 150 (echo inventory-service did not start in 5 min, check: docker compose ps & exit /b 1)
ping -n 3 127.0.0.1 >nul
goto wait
:ready

echo == Seeding products
for %%f in (scripts\products\*.json) do (
  curl -sf -o nul %INV%/products/%%~nf && (echo   %%~nf exists) || (
    curl -sf -o nul -X POST -H "Content-Type: application/json" --data-binary "@%%f" %INV%/products && (echo   %%~nf created) || (echo   %%~nf FAILED)
  )
)

echo == Ready: http://localhost:8090
start "" http://localhost:8090
