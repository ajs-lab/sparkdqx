@echo off
setlocal EnableDelayedExpansion

:: ============================================================
:: sparkdqx – Windows test environment setup
:: ============================================================
:: Requirements:
::   - Python 3.9, 3.10, or 3.11  (https://www.python.org/downloads/)
::   - Java 11 JDK                 (https://adoptium.net/)
::   - winutils for Hadoop         (see STEP 3 below)
::
:: Usage:
::   Run this script from the repo root:
::     cd /d D:\just_like_that\git\sparkdqx\sparkdqx
::     tests\env\setup_env_windows.bat
::
::   To run tests after setup:
::     call .venv\Scripts\activate
::     pytest
:: ============================================================

set REPO_ROOT=%~dp0..\..
set VENV_DIR=%REPO_ROOT%\.venv
set MIN_PYTHON_MAJOR=3
set MIN_PYTHON_MINOR=9

echo.
echo ============================================================
echo  sparkdqx - Windows Test Environment Setup
echo ============================================================
echo.

:: ------------------------------------------------------------
:: STEP 1 — Locate Python
:: ------------------------------------------------------------
echo [1/5] Checking Python...

:: Try py launcher first, then python
set PYTHON_EXE=
where py >nul 2>&1
if %ERRORLEVEL% == 0 (
    set PYTHON_EXE=py
) else (
    where python >nul 2>&1
    if %ERRORLEVEL% == 0 (
        set PYTHON_EXE=python
    )
)

if "!PYTHON_EXE!" == "" (
    echo [ERROR] Python not found on PATH.
    echo         Install Python 3.9+ from https://www.python.org/downloads/
    echo         Make sure to tick "Add Python to PATH" during install.
    exit /b 1
)

:: Verify version
for /f "tokens=2 delims= " %%V in ('!PYTHON_EXE! --version 2^>^&1') do set PY_VERSION=%%V
for /f "tokens=1,2 delims=." %%A in ("!PY_VERSION!") do (
    set PY_MAJOR=%%A
    set PY_MINOR=%%B
)

if !PY_MAJOR! LSS %MIN_PYTHON_MAJOR% (
    echo [ERROR] Python !PY_VERSION! is too old. Need 3.9 or newer.
    exit /b 1
)
if !PY_MAJOR! EQU %MIN_PYTHON_MAJOR% if !PY_MINOR! LSS %MIN_PYTHON_MINOR% (
    echo [ERROR] Python !PY_VERSION! is too old. Need 3.9 or newer.
    exit /b 1
)
echo        Found Python !PY_VERSION! at: !PYTHON_EXE!

:: ------------------------------------------------------------
:: STEP 2 — Check Java (required by PySpark)
:: ------------------------------------------------------------
echo.
echo [2/5] Checking Java...

where java >nul 2>&1
if %ERRORLEVEL% NEQ 0 (
    echo [ERROR] Java not found on PATH.
    echo         PySpark requires Java 11.
    echo         Install from: https://adoptium.net/temurin/releases/?version=11
    echo         Then add the JDK bin folder to your PATH and set JAVA_HOME.
    exit /b 1
)

for /f "tokens=3 delims= " %%J in ('java -version 2^>^&1 ^| findstr /i "version"') do (
    set JAVA_VERSION_RAW=%%J
)
echo        Found Java: !JAVA_VERSION_RAW!

if not defined JAVA_HOME (
    echo [WARN]  JAVA_HOME is not set. PySpark may fail to start.
    echo         Set it to your JDK folder, e.g.:
    echo           setx JAVA_HOME "C:\Program Files\Eclipse Adoptium\jdk-11.0.xx-hotspot"
)

:: ------------------------------------------------------------
:: STEP 3 — Check / configure winutils (Hadoop on Windows)
:: ------------------------------------------------------------
echo.
echo [3/5] Checking winutils (Hadoop Windows shim)...

if defined HADOOP_HOME (
    if exist "!HADOOP_HOME!\bin\winutils.exe" (
        echo        HADOOP_HOME already set and winutils.exe found: !HADOOP_HOME!
        goto :hadoop_ok
    ) else (
        echo [WARN]  HADOOP_HOME is set but winutils.exe is missing from !HADOOP_HOME!\bin
    )
)

:: Default location this script will use
set WINUTILS_DIR=%REPO_ROOT%\winutils
set WINUTILS_BIN=%WINUTILS_DIR%\bin

if exist "%WINUTILS_BIN%\winutils.exe" (
    echo        Found winutils.exe at: %WINUTILS_BIN%
    set HADOOP_HOME=%WINUTILS_DIR%
    goto :hadoop_ok
)

echo.
echo        winutils.exe not found. PySpark requires it on Windows.
echo        Downloading winutils for Hadoop 3.3 into %WINUTILS_BIN%...

if not exist "%WINUTILS_BIN%" mkdir "%WINUTILS_BIN%"

:: Attempt download with PowerShell
powershell -NoProfile -Command ^
  "try { Invoke-WebRequest -Uri 'https://github.com/cdarlint/winutils/raw/master/hadoop-3.3.5/bin/winutils.exe' -OutFile '%WINUTILS_BIN%\winutils.exe' -UseBasicParsing; Write-Host 'Download OK' } catch { Write-Host ('Download failed: ' + $_.Exception.Message); exit 1 }"

if %ERRORLEVEL% NEQ 0 (
    echo.
    echo [ERROR] Automatic download of winutils.exe failed.
    echo         Download it manually:
    echo           https://github.com/cdarlint/winutils
    echo         Place winutils.exe in: %WINUTILS_BIN%\winutils.exe
    echo         Then re-run this script.
    exit /b 1
)

set HADOOP_HOME=%WINUTILS_DIR%
echo        winutils.exe downloaded to: %WINUTILS_BIN%

:hadoop_ok

:: ------------------------------------------------------------
:: STEP 4 — Create virtual environment and install dependencies
:: ------------------------------------------------------------
echo.
echo [4/5] Setting up Python virtual environment...

if exist "%VENV_DIR%\Scripts\python.exe" (
    echo        Existing .venv found, skipping creation.
    echo        To rebuild: delete %VENV_DIR% and re-run this script.
) else (
    echo        Creating .venv at %VENV_DIR%...
    !PYTHON_EXE! -m venv "%VENV_DIR%"
    if %ERRORLEVEL% NEQ 0 (
        echo [ERROR] Failed to create virtual environment.
        exit /b 1
    )
)

echo        Upgrading pip...
"%VENV_DIR%\Scripts\python.exe" -m pip install --quiet --upgrade pip

echo        Installing sparkdqx[dev] (pyspark, pytest, ruff, mypy, pre-commit)...
"%VENV_DIR%\Scripts\python.exe" -m pip install --quiet -e "%REPO_ROOT%[dev]"
if %ERRORLEVEL% NEQ 0 (
    echo [ERROR] pip install failed. See output above for details.
    exit /b 1
)
echo        Dependencies installed.

:: ------------------------------------------------------------
:: STEP 5 — Write activation helper and verify
:: ------------------------------------------------------------
echo.
echo [5/5] Verifying environment...

set PYSPARK_PYTHON=%VENV_DIR%\Scripts\python.exe

:: Quick sanity: import sparkdqx and pyspark
"%VENV_DIR%\Scripts\python.exe" -c "import sparkdqx; import pyspark; print('sparkdqx', sparkdqx.__version__ if hasattr(sparkdqx,'__version__') else 'ok', '| pyspark', pyspark.__version__)"
if %ERRORLEVEL% NEQ 0 (
    echo [ERROR] Import check failed. Check install output above.
    exit /b 1
)

:: Write a small helper that sets env vars and activates the venv
set ACTIVATE_SCRIPT=%REPO_ROOT%\activate_test_env.bat
(
echo @echo off
echo :: Auto-generated by tests\env\setup_env_windows.bat
echo :: Activates the sparkdqx test environment for this shell session.
echo set HADOOP_HOME=%HADOOP_HOME%
echo set PYSPARK_PYTHON=%VENV_DIR%\Scripts\python.exe
echo set PYSPARK_DRIVER_PYTHON=%VENV_DIR%\Scripts\python.exe
echo call "%VENV_DIR%\Scripts\activate"
echo echo.
echo echo sparkdqx test environment active. Run: pytest
echo echo.
) > "%ACTIVATE_SCRIPT%"

echo.
echo ============================================================
echo  Setup complete!
echo ============================================================
echo.
echo  Activate the environment before running tests:
echo.
echo    call activate_test_env.bat
echo    pytest
echo.
echo  Or run tests directly:
echo.
echo    set HADOOP_HOME=%HADOOP_HOME%
echo    set PYSPARK_PYTHON=%VENV_DIR%\Scripts\python.exe
echo    call "%VENV_DIR%\Scripts\activate"
echo    pytest tests\
echo.
echo  Run with coverage:
echo    pytest tests\ --cov=sparkdqx --cov-report=term-missing
echo.
endlocal
