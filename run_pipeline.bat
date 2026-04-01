@echo off
echo ==========================================
echo Employee Data Pipeline - Batch Wrapper
echo ==========================================
echo Running PowerShell script with ExecutionPolicy Bypass...
powershell.exe -ExecutionPolicy Bypass -File "%~dp0run_pipeline.ps1"

if %ERRORLEVEL% NEQ 0 (
    echo.
    echo Script exited with error level %ERRORLEVEL%
    pause
    exit /b %ERRORLEVEL%
)

echo.
pause
