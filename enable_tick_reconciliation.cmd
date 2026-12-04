@echo off
rem Запускает регистрацию сверки тиков в Планировщике Windows.
rem Ищет pwsh.exe в PATH или в стандартной папке PowerShell 7.
rem Передаёт параметры скрипту регистрации и сохраняет окно до нажатия клавиши.
rem Примеры запуска: enable_tick_reconciliation.cmd
rem Пробный запуск: enable_tick_reconciliation.cmd -WhatIf
setlocal
for %%P in (pwsh.exe) do set "QUIK_PWSH=%%~$PATH:P"
if not defined QUIK_PWSH set "QUIK_PWSH=%ProgramFiles%\PowerShell\7\pwsh.exe"
"%QUIK_PWSH%" -NoLogo -NoProfile -ExecutionPolicy RemoteSigned -File "%~dp0register_tick_reconciliation.ps1" -Enable -NoPause %*
set "QUIK_REGISTRATION_EXIT=%ERRORLEVEL%"
pause
exit /b %QUIK_REGISTRATION_EXIT%
