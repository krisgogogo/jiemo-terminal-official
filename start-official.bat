@echo off
chcp 65001 >nul
REM ============================================
REM  Jiemo Terminal - OFFICIAL (real account bindings)
REM  Double-click to start. Auto installs deps on first run.
REM ============================================
cd /d "%~dp0"

echo ================================================
echo   Jiemo Terminal - OFFICIAL
echo ================================================

where node >nul 2>nul
if errorlevel 1 (
  echo.
  echo  [ERROR] Node.js not found.
  echo  Install Node.js 20 LTS from https://nodejs.org
  echo  Then double-click this file again.
  echo.
  pause
  exit /b 1
)

echo  Node.js version:
node -v

if not exist "node_modules" (
  echo  First run - installing dependencies (needs internet, a few seconds)...
  call npm install --omit=dev
  if errorlevel 1 (
    echo  [ERROR] npm install failed. Check your network and retry.
    pause
    exit /b 1
  )
)

set PORT=8788
echo.
echo  Starting... Open in browser after it starts:
echo  >>> http://localhost:8788
echo  >>> Other devices on same network: http://THIS-PC-IP:8788
echo.
echo.
echo  [SECURITY] This build contains REAL Binance account bindings.
echo  For public sharing, use the DEMO build, or run in sandbox mode:
echo    set ATLAS_TEST_MODE=1 ^& node work\server.js
echo.
echo  To stop: press Ctrl + C
echo ================================================
echo.

node work\server.js
pause
