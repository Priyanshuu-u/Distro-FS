@echo off
setlocal

REM DistroFS demo script for cmd.exe
REM Prereq: master + workers already running in separate terminals.

set ROOT=%~dp0\..\..
pushd "%ROOT%"

set CLI=bin\distro-fs.exe
set MASTER_HTTP=http://localhost:8081
set MASTER_GRPC=localhost:8080
set TEST_FILE=.\testdata\small.txt
set OUT_FILE=.\demo_grpc_copy.txt
set WORKER1_GRPC_PORT=9000
set WORKER2_GRPC_PORT=9003

echo.
echo [1/7] Cluster health (HTTP)
%CLI% --protocol http --master %MASTER_HTTP% status
echo Expected: active_nodes=2, dead_nodes=0

echo.
echo [2/7] Upload via HTTP control plane
%CLI% --protocol http --master %MASTER_HTTP% upload %TEST_FILE%
echo Note: copy the returned File ID for your demo notes.

echo.
echo [3/7] List files via gRPC control plane
%CLI% --protocol grpc --master-grpc %MASTER_GRPC% list

echo.
echo [4/7] Upload via gRPC control plane
%CLI% --protocol grpc --master-grpc %MASTER_GRPC% upload %TEST_FILE%
echo Note: copy this File ID.

echo.
echo [5/7] Download + integrity check via gRPC
set /p FILE_ID=Paste the File ID from step [4]: 
if "%FILE_ID%"=="" (
  echo No File ID provided. Skipping step [5].
  goto AFTER_DOWNLOAD
)
%CLI% --protocol grpc --master-grpc %MASTER_GRPC% download %FILE_ID% %OUT_FILE%
if exist %OUT_FILE% (
  fc /b %TEST_FILE% %OUT_FILE%
)
:AFTER_DOWNLOAD

echo.
echo [6/7] Manual failure step
echo Optional deterministic mode:
echo Enter worker gRPC port to kill now (9000 or 9003), or press Enter to skip.
set /p KILL_PORT=Kill port:
if not "%KILL_PORT%"=="" (
  call :kill_port %KILL_PORT%
)
echo Stop one worker terminal now (Ctrl+C) if you skipped auto-kill, then press any key.
pause >nul
echo Worker port status before timeout:
call :print_port_status %WORKER1_GRPC_PORT%
call :print_port_status %WORKER2_GRPC_PORT%
echo Waiting 12 seconds for heartbeat timeout...
timeout /t 12 >nul
%CLI% --protocol grpc --master-grpc %MASTER_GRPC% status
echo Expected after ~10-15s: active_nodes=1, dead_nodes=1

echo.
echo [7/7] Manual recovery step
echo Restart that worker, wait a few heartbeats, then press any key.
pause >nul
echo Worker port status after restart:
call :print_port_status %WORKER1_GRPC_PORT%
call :print_port_status %WORKER2_GRPC_PORT%
echo Waiting 6 seconds for heartbeats...
timeout /t 6 >nul
%CLI% --protocol grpc --master-grpc %MASTER_GRPC% status
echo Expected: active_nodes=2, dead_nodes=0

echo.
echo Demo complete.
popd
endlocal
exit /b 0

:kill_port
for /f "tokens=5" %%P in ('netstat -ano ^| findstr ":%1" ^| findstr LISTENING') do (
  echo Killing PID %%P on port %1...
  taskkill /PID %%P /F >nul 2>&1
  exit /b 0
)
echo No LISTENING process found on port %1.
exit /b 0

:print_port_status
set PORT=%1
netstat -ano | findstr ":%PORT%" | findstr LISTENING >nul
if errorlevel 1 (
  echo Port %PORT%: DOWN
) else (
  echo Port %PORT%: UP
)
exit /b 0
