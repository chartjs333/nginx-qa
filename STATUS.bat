@echo off
setlocal
cd /d "%~dp0"
where py >nul 2>nul
if not errorlevel 1 (
  py -3 -m tools.local_twin_launcher status %*
) else (
  python -m tools.local_twin_launcher status %*
)
exit /b %errorlevel%
