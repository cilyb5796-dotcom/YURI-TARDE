@echo off
setlocal enabledelayedexpansion
cd /d "%~dp0"

set "PORT=%~1"
if "%PORT%"=="" set "PORT=8787"
if "%HOST%"=="" set "HOST=0.0.0.0"

echo.
echo ===============================================================
echo   Portable Trading Journal - Local Server Launcher
echo ===============================================================
echo.

rem Auto-create data folders on first run
if not exist "%~dp0data" mkdir "%~dp0data"
if not exist "%~dp0data\backups" mkdir "%~dp0data\backups"

rem Detect primary LAN IPv4 address for easy display
set "LAN_IP="
for /f "usebackq delims=" %%I in (`powershell -NoProfile -Command "$ips = [System.Net.Dns]::GetHostAddresses([System.Net.Dns]::GetHostName()) | Where-Object { $_.AddressFamily -eq 'InterNetwork' -and -not $_.IPAddressToString.StartsWith('127.') -and -not $_.IPAddressToString.StartsWith('169.254.') } | ForEach-Object { $_.IPAddressToString }; $pref = ($ips | Where-Object { $_.StartsWith('192.168.') } | Select-Object -First 1); if (-not $pref) { $pref = ($ips | Where-Object { $_.StartsWith('10.') } | Select-Object -First 1) }; if (-not $pref) { $pref = ($ips | Select-Object -First 1) }; if ($pref) { Write-Output $pref }" 2^>nul`) do (
  set "LAN_IP=%%I"
)

echo   Local URL   : http://localhost:%PORT%
if defined LAN_IP (
  echo   LAN / Wi-Fi : http://!LAN_IP!:%PORT%   ^(share on same Wi-Fi^)
) else (
  echo   LAN / Wi-Fi : ^(no active LAN IPv4 detected^)
)
echo   Bind Host   : %HOST%:%PORT%
echo   Data Store  : .\data\journal-data.json ^(auto-created^)
echo.

:try_node
rem 1) Try Node.js (recommended, zero external npm packages required)
where node >nul 2>nul
if %errorlevel%==0 (
  echo [OK] Node.js detected.
  if exist "%~dp0package.json" (
    node -e "const p=require('./package.json'); const n=Object.keys(p.dependencies||{}).length; process.exit(n>0?0:1);" >nul 2>nul
    if !errorlevel!==0 (
      if not exist "%~dp0node_modules" (
        echo [INFO] Installing Node.js dependencies from package.json ...
        call npm install --no-audit --no-fund
      )
    ) else (
      echo [OK] Zero external npm packages required - skipping npm install.
    )
  )
  echo [OK] Starting server.js ...
  node "%~dp0server.js" %PORT% --open
  goto :end
)

rem 2) Try Windows Python launcher (py -3), verifying it is real Python 3 (not Store stub)
where py >nul 2>nul
if %errorlevel%==0 (
  py -3 -c "import sys; raise SystemExit(0 if sys.version_info[0]>=3 else 1)" >nul 2>nul
  if !errorlevel!==0 (
    echo [OK] Python 3 detected via py launcher.
    if exist "%~dp0requirements.txt" (
      echo [INFO] Installing Python dependencies from requirements.txt ...
      py -3 -m pip install -r "%~dp0requirements.txt"
    ) else (
      echo [OK] Zero external pip packages required.
    )
    echo [OK] Starting server.py ...
    py -3 "%~dp0server.py" %PORT% --open
    goto :end
  )
)

rem 3) Try python in PATH (guard against Microsoft Store alias stub)
where python >nul 2>nul
if %errorlevel%==0 (
  python -c "import sys; raise SystemExit(0 if sys.version_info[0]>=3 else 1)" >nul 2>nul
  if !errorlevel!==0 (
    echo [OK] Python 3 detected.
    if exist "%~dp0requirements.txt" (
      echo [INFO] Installing Python dependencies from requirements.txt ...
      python -m pip install -r "%~dp0requirements.txt"
    ) else (
      echo [OK] Zero external pip packages required.
    )
    echo [OK] Starting server.py ...
    python "%~dp0server.py" %PORT% --open
    goto :end
  )
)

rem 4) Try python3 in PATH
where python3 >nul 2>nul
if %errorlevel%==0 (
  python3 -c "import sys; raise SystemExit(0 if sys.version_info[0]>=3 else 1)" >nul 2>nul
  if !errorlevel!==0 (
    echo [OK] Python 3 detected.
    if exist "%~dp0requirements.txt" (
      echo [INFO] Installing Python dependencies from requirements.txt ...
      python3 -m pip install -r "%~dp0requirements.txt"
    ) else (
      echo [OK] Zero external pip packages required.
    )
    echo [OK] Starting server.py ...
    python3 "%~dp0server.py" %PORT% --open
    goto :end
  )
)

rem 5) Neither Node.js nor Python 3 found — offer optional winget install or standalone fallback
echo [WARN] Neither Node.js nor Python 3 is installed on this PC.
echo        A runtime is needed only for multi-device live server sync.
echo.
where winget >nul 2>nul
if %errorlevel%==0 (
  set "DO_INSTALL="
  set /p "DO_INSTALL=Install Node.js LTS now via winget for shared live server? (Y/N): "
  if /i "!DO_INSTALL!"=="Y" (
    echo [INFO] Installing Node.js LTS ...
    winget install --id OpenJS.NodeJS.LTS -e --accept-package-agreements --accept-source-agreements
    if !errorlevel!==0 (
      echo.
      echo [OK] Node.js installed. Close this window and re-run start.bat to launch the server.
      pause
      goto :end
    ) else (
      echo [WARN] Installation skipped or failed. Falling back to standalone mode.
    )
  )
)

echo.
echo [INFO] Opening index.html directly in standalone browser mode.
echo        All trades, edits, notes, and imports still save automatically
echo        to IndexedDB + localStorage on this browser.
echo.
start "" "%~dp0index.html"
pause

:end
endlocal
