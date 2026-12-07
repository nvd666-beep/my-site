@echo off
cd /d "%~dp0"
for /f %%i in ('powershell -NoProfile -Command "Get-Date -Format yyyy-MM-dd_HH-mm"') do set STAMP=%%i
if not exist backups mkdir backups
xcopy "data" "backups\data_%STAMP%" /E /I /Y >nul
echo Backup saved in: backups\data_%STAMP%
echo (Keep the backups folder private. It contains your chat and files.)
pause
