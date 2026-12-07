@echo off
cd /d "%~dp0"
echo Starting the chat server...
start "Chat server (keep open)" cmd /k node server.js
timeout /t 3 /nobreak >nul
echo Starting the tunnel...
start "Tunnel (keep open) - copy the trycloudflare.com link" cmd /k cloudflared tunnel --url http://localhost:3000
echo.
echo Two windows opened. Keep both open.
echo Copy the link ending in trycloudflare.com from the Tunnel window.
pause
