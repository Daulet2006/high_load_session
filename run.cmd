@echo off
rem Runs the demo and failure scripts with the PowerShell 5.1 built into Windows.
rem   cmd:          run.cmd demo            run.cmd chaos\leader-failover
rem   PowerShell:   .\run.cmd demo -NoPause
if "%~1"=="" (
  echo usage: run.cmd demo ^| seed ^| chaos\^<name^> [-NoPause]
  echo failure scenarios:
  for %%f in ("%~dp0scripts\chaos\*.ps1") do echo   chaos\%%~nf
  exit /b 1
)
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0scripts\%~1.ps1" %2 %3 %4 %5
