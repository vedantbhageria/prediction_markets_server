@echo off
rem Deploy from PowerShell or cmd:   .\deploy   or   .\deploy "Title" "What changed"
rem "bash" in PowerShell is WSL's Linux, which has no key for the server: this
rem runs deploy.sh with Git for Windows' bash instead.
set "GITBASH=%ProgramFiles%\Git\bin\bash.exe"
if not exist "%GITBASH%" (
  echo Git Bash not found at "%GITBASH%". Install Git for Windows, or run deploy.sh from Git Bash.
  exit /b 1
)
"%GITBASH%" "%~dp0deploy.sh" %*
