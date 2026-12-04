@echo off
rem Запускает регистрацию сверки тиков в Планировщике Windows.
rem Передаёт параметры скрипту PowerShell и сохраняет окно до нажатия клавиши.
rem Примеры запуска: enable_tick_reconciliation.cmd
rem Пробный запуск: enable_tick_reconciliation.cmd -WhatIf
setlocal
"%SystemRoot%\System32\WindowsPowerShell\v1.0\powershell.exe" -NoLogo -NoProfile -ExecutionPolicy RemoteSigned -File "%~dp0register_tick_reconciliation.ps1" -Enable -NoPause %*
set "QUIK_REGISTRATION_EXIT=%ERRORLEVEL%"
pause
exit /b %QUIK_REGISTRATION_EXIT%
