@echo off
title VoxPhone Relay Server (Port 8765)
cd /d "%~dp0"

set PORT=8765
set PASSCODE=

if not "%~1"=="" set PORT=%~1
if not "%~2"=="" set PASSCODE=%~2

set JAR_PATH=build\libs\voxphone-relay.jar
if exist "voxphone-relay.jar" set JAR_PATH=voxphone-relay.jar

if not exist "%JAR_PATH%" (
    echo [ERROR] Could not find voxphone-relay.jar!
    echo Run "gradlew.bat :relay-server:build" first or place voxphone-relay.jar next to this script.
    pause
    exit /b 1
)

echo Starting VoxPhone Relay Server on local port %PORT%...
if "%PASSCODE%"=="" (
    java -jar "%JAR_PATH%" --port %PORT%
) else (
    java -jar "%JAR_PATH%" --port %PORT% --passcode "%PASSCODE%"
)
pause
