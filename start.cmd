@echo off
cd /d "%~dp0"
if not exist ".venv\Scripts\python.exe" (
 python -m venv .venv || goto fail
 .venv\Scripts\python.exe -m pip install -r requirements.txt || goto fail
)
echo Open http://127.0.0.1:8765/ in your browser. Press Ctrl+C to stop.
.venv\Scripts\python.exe -m uvicorn app:app --host 127.0.0.1 --port 8765
:fail
pause
