@echo off
setlocal
title Telco Churn - Durdur
cd /d "%~dp0project"

docker info >nul 2>&1
if errorlevel 1 (
  echo Docker zaten kapali; calisan servis yok.
  pause
  exit /b 0
)
echo Servisler durduruluyor...
docker compose stop
echo.
docker compose ps -a
echo.
echo Proje durduruldu. Veriler silinmedi. Yeniden baslatmak icin Baslat.bat.
pause
