@echo off
rem Runs demo and chaos scripts with the built-in PowerShell 5.1.
rem Usage: scripts\run.cmd demo   or   scripts\run.cmd chaos\leader-failover
if "%~1"=="" (
  echo usage: scripts\run.cmd demo ^| seed ^| chaos\^<name^> [-NoPause]
  echo failure scenarios:
  for %%f in ("%~dp0chaos\*.ps1") do echo   chaos\%%~nf
  exit /b 1
)
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0%~1.ps1" %2 %3 %4 %5
