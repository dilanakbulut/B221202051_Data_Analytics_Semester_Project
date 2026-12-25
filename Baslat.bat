@echo off
setlocal
title Telco Churn - Baslat
cd /d "%~dp0project"

docker info >nul 2>&1
if not errorlevel 1 goto dockerok
echo [1/4] Docker Desktop baslatiliyor...
start "" "C:\Program Files\Docker\Docker\Docker Desktop.exe"
set /a n=0
:waitdocker
ping -n 6 127.0.0.1 >nul
docker info >nul 2>&1
if not errorlevel 1 goto dockerok
set /a n+=1
if %n% lss 60 goto waitdocker
echo HATA: Docker 5 dakika icinde acilmadi.
pause
exit /b 1

:dockerok
echo [2/4] Docker hazir. Servisler baslatiliyor (ilk seferde birkac dakika surebilir)...
docker compose up -d --build
if errorlevel 1 (
  echo HATA: servisler baslatilamadi. Yukaridaki mesaja bakin.
  pause
  exit /b 1
)

echo [3/4] Grafana ve Spark bekleniyor...
set /a n=0
:waitui
curl -s -f -o nul http://localhost:3000/api/health && curl -s -f -o nul http://localhost:4040/StreamingQuery/ && goto uiok
ping -n 6 127.0.0.1 >nul
set /a n+=1
if %n% lss 60 goto waitui
echo UYARI: sayfalar henuz hazir degil, yine de aciliyor.

:uiok
echo [4/4] Sayfalar aciliyor...
start "" "http://localhost:3000/d/churn-monitor/telco-churn-monitor?refresh=5s"
start "" "http://localhost:4040/StreamingQuery/"
echo.
docker compose ps
echo.
echo Proje calisiyor. Durdurmak icin Durdur.bat dosyasina cift tiklayin.
pause
