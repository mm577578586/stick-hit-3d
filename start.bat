@echo off
title Stick Hit 3D - Local Server
cd /d "%~dp0"

echo ========================================
echo   Stick Hit 3D - Launcher
echo ========================================
echo.

set "PORT=8000"
set "URL=http://127.0.0.1:8000/game.html"

rem ---- 1) Prefer Node.js (verify it really runs) ----
where node >nul 2>nul
if %errorlevel%==0 (
  node --version >nul 2>nul
  if not errorlevel 1 (
    echo Using Node.js built-in server - LAN multiplayer enabled...
    echo URL: %URL%
    echo LAN address is printed below - share it with the other player.
    echo Close this window to stop the server.
    echo.
    start "" "%URL%"
    node serve.js
    goto END
  )
)

rem ---- 2) DSH bundled Python (verify it really runs) ----
set "DSHPY=%USERPROFILE%\.dsh\dsh-runtimes\dsh-primary-runtime\dependencies\python\python.exe"
if exist "%DSHPY%" (
  "%DSHPY%" --version >nul 2>nul
  if not errorlevel 1 (
    echo Using DSH bundled Python server...
    echo URL: %URL%
    echo Close this window to stop the server.
    echo.
    start "" "%URL%"
    "%DSHPY%" -m http.server %PORT% --bind 127.0.0.1
    goto END
  )
)

rem ---- 3) System python / py (verify, skip Store stub) ----
for %%P in (python.exe py.exe) do (
  where %%P >nul 2>nul
  if %errorlevel%==0 (
    %%P --version >nul 2>nul
    if not errorlevel 1 (
      echo Using %%P server...
      echo URL: %URL%
      echo Close this window to stop the server.
      echo.
      start "" "%URL%"
      %%P -m http.server %PORT% --bind 127.0.0.1
      goto END
    )
  )
)

echo [ERROR] No usable Node.js or Python found.
echo Please install Node.js or a real Python, then run this again.
echo The Microsoft Store Python stub does not work.
echo.
pause

:END
pause
