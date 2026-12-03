@echo off
cd /d "%~dp0"
where py >nul 2>nul
if errorlevel 1 (python dwa.py server --open-browser --local-worker) else (py -3 dwa.py server --open-browser --local-worker)
pause
