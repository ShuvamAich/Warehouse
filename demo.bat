@echo off
chcp 65001 >nul
setlocal

echo ============================================================
echo   Distributed Warehouse System — Demo Launcher
echo ============================================================
echo.
echo  Port Layout:
echo    Warehouse-Alpha  HTTP=8001  WS=8101  TCP=9001
echo    Warehouse-Beta   HTTP=8002  WS=8102  TCP=9002
echo.
echo  Dashboard URLs (open in browser after nodes start):
echo    http://localhost:8001  ^(Alpha^)
echo    http://localhost:8002  ^(Beta^)
echo.

echo [1/2] Starting Warehouse-Alpha (HTTP=8001, TCP=9001) ...
start "Warehouse-Alpha" cmd /k "cd /d d:\Warehouse && set PYTHONIOENCODING=utf-8 && python warehouse_node.py --name Alpha --http-port 8001 --tcp-port 9001"
timeout /t 2 >nul

echo [2/2] Starting Warehouse-Beta  (HTTP=8002, TCP=9002) ...
start "Warehouse-Beta" cmd /k "cd /d d:\Warehouse && set PYTHONIOENCODING=utf-8 && python warehouse_node.py --name Beta --http-port 8002 --tcp-port 9002"
timeout /t 3 >nul

echo.
echo ============================================================
echo  All 2 nodes started!
echo.
echo  Open any of these dashboards to watch the system in action:
echo    http://localhost:8001
echo    http://localhost:8002
echo.
echo  To stop: close the individual node windows.
echo ============================================================
echo.
pause
