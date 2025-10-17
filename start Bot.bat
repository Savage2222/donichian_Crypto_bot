@echo off
title Donchian Trading Bot - Auto Installer & Runner
color 0a
echo.
echo ==================================================
echo         Donchian Trading Bot - Setup Wizard
echo ==================================================
echo.

:: Keep window open on error
setlocal EnableDelayedExpansion
set "ERRORFLAG=0"

:: Check Python
python --version >nul 2>&1
if errorlevel 1 (
    echo [!] Python not found on this system.
    echo Please install Python 3.9 or higher from https://www.python.org/downloads/
    echo Then re-run this script.
    pause
    exit /b
)

:: Create venv if missing
if not exist venv (
    echo [+] Creating Python virtual environment...
    python -m venv venv
)

:: Activate venv
call venv\Scripts\activate.bat

:: Upgrade pip
echo [+] Upgrading pip...
python -m pip install --upgrade pip >nul 2>&1

:: Install dependencies
echo [+] Installing dependencies (this may take a few minutes)...
pip install pandas numpy ccxt python-dotenv flask matplotlib sqlalchemy pytest >nul 2>&1

:: Ask for API input (always prompts, even if .env exists)
echo.
echo ==================================================
echo        Binance Testnet API Configuration
echo ==================================================
echo.
set /p BIN_KEY=Enter your Binance Testnet API KEY: 
set /p BIN_SECRET=Enter your Binance Testnet SECRET KEY: 
echo.
set /p PAIR=Enter trading pair [default: BTC/USDT]: 
if "%PAIR%"=="" set PAIR=BTC/USDT
echo.
set /p LIVE=Enable LIVE mode on Testnet? (true/false) [default: false]: 
if "%LIVE%"=="" set LIVE=false

:: Write .env file
echo.
echo [+] Writing .env file...
(
    echo BINANCE_API_KEY=%BIN_KEY%
    echo BINANCE_API_SECRET=%BIN_SECRET%
    echo LIVE=%LIVE%
    echo PAIR=%PAIR%
    echo START_BALANCE=100000
    echo DB_FILE=bot_state.db
    echo DASHBOARD_PORT=5000
) > .env

if errorlevel 1 (
    echo [!] Failed to write .env file.
    set "ERRORFLAG=1"
)

:: Check bot file exists
if not exist donchian_full_bot.py (
    echo [!] ERROR: donchian_full_bot.py not found in this folder.
    echo Please place it here before running this installer.
    set "ERRORFLAG=1"
)

if "%ERRORFLAG%"=="1" (
    echo.
    echo [!] Setup failed due to one or more errors.
    pause
    exit /b
)

echo.
echo ==================================================
echo [+] Launching Donchian Trading Bot...
echo ==================================================
echo.

python donchian_full_bot.py
if errorlevel 1 (
    echo.
    echo [!] The bot encountered an error or crashed.
    echo Check messages above for details.
)

echo.
echo ==================================================
echo Bot stopped or completed.
echo You can view the dashboard at: http://127.0.0.1:5000
echo ==================================================
pause
