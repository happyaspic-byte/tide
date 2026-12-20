@echo off
setlocal EnableExtensions DisableDelayedExpansion
title Tide
if not exist "%~dp0tide.exe" (
    echo Extract the ZIP first. Keep Start-Tide.cmd and tide.exe together.
    goto :failed
)
if not defined LOCALAPPDATA goto :failed
set "TIDE_IP="
if not exist "%ProgramFiles%\Tailscale\tailscale.exe" goto :offline
pushd "%ProgramFiles%\Tailscale" || goto :offline
for /f "delims=" %%i in ('tailscale.exe ip -4') do if not defined TIDE_IP set "TIDE_IP=%%i"
popd
if not defined TIDE_IP goto :offline
echo Keep this window open. Press Ctrl+C to stop.
echo Open http://127.0.0.1:8787/ when Tide is ready.
"%~dp0tide.exe" serve --data-dir "%LOCALAPPDATA%\Tide" --listen "%TIDE_IP%:7654" --advertise-addr "%TIDE_IP%:7654" --api-listen "127.0.0.1:8787"
if errorlevel 1 goto :failed
exit /b 0

:offline
echo Install Tailscale in Program Files, sign in and connect, then try again.
echo https://tailscale.com/download/windows
:failed
pause
exit /b 1
