@echo off
cd web-gui
echo Starting Web GUI on http://localhost:8090 ...
python -m http.server 8090
pause
