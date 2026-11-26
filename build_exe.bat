@echo off
chcp 65001 >nul
cd /d "%~dp0"
call .venv\Scripts\activate
pyinstaller --noconfirm --clean --windowed --name MeshCoreDesktop --collect-all meshcore --collect-all bleak -m meshcore_desktop
echo.
echo EXE: dist\MeshCoreDesktop\MeshCoreDesktop.exe
pause
