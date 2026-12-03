@echo off
cd /d "%~dp0"
set /p ENDERECO=IP do coordenador (exemplo 192.168.1.10, Enter para localhost): 
if "%ENDERECO%"=="" set ENDERECO=localhost
set /p NOME=Nome exclusivo deste worker (exemplo Notebook-2): 
if "%NOME%"=="" set NOME=%COMPUTERNAME%
where py >nul 2>nul
if errorlevel 1 (python dwa.py worker "http://%ENDERECO%:8000" --name "%NOME%") else (py -3 dwa.py worker "http://%ENDERECO%:8000" --name "%NOME%")
pause
