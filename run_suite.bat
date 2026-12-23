@echo off
cd /d "%~dp0"
python harness\run_suite.py --engine-url http://127.0.0.1:9931 --levels medium high xhigh --runs 1 2 3 %*
echo.
pause
