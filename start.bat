@echo off
title XAUUSD Pro Signal Terminal (Real-Time TradingView)
cd /d "%~dp0"
echo ================================================================
echo   Menjalankan XAUUSD Pro Signal Terminal (Real-Time TradingView)
echo   URL: http://localhost:8080
echo ================================================================
start "" http://localhost:8080
python server.py
pause
