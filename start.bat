@echo off
setlocal
cd /d "%~dp0" || exit /b 1
chcp 65001 >nul
set "PYTHONUTF8=1"
set "PY=py -3"
%PY% -c "import sys;sys.exit(sys.version_info < (3,10))" >nul 2>&1
if not errorlevel 1 goto run
set "PY=python"
%PY% -c "import sys;sys.exit(sys.version_info < (3,10))" >nul 2>&1
if not errorlevel 1 goto run
echo [ERROR] Cần Python 3.10 trở lên.
pause
exit /b 1
:run
%PY% launcher.py
if not errorlevel 1 exit /b 0
pause
exit /b 1
