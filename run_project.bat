@echo off
setlocal
cd /d "%~dp0"

set "RSCRIPT="
if defined R_HOME if exist "%R_HOME%\bin\Rscript.exe" set "RSCRIPT=%R_HOME%\bin\Rscript.exe"

if not defined RSCRIPT (
  for /f "delims=" %%I in ('where Rscript.exe 2^>nul') do if not defined RSCRIPT set "RSCRIPT=%%I"
)

if not defined RSCRIPT if exist "%ProgramFiles%\R\R-4.5.3\bin\Rscript.exe" (
  set "RSCRIPT=%ProgramFiles%\R\R-4.5.3\bin\Rscript.exe"
)

if not defined RSCRIPT (
  echo Could not find Rscript.exe. Set R_HOME, add R to PATH, or install R 4.5.3.
  exit /b 1
)

"%RSCRIPT%" "%~dp0run_pipeline.R" %*
exit /b %errorlevel%