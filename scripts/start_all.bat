@echo off
REM Windows helper: opens one window per component in the correct order (run from the project folder).
cd /d "%~dp0\.."
if not exist config\mosquitto.local.conf python setup_broker.py
python generate_data.py --reset
start "broker" "C:\Program Files\mosquitto\mosquitto.exe" -c config\mosquitto.local.conf -v
timeout /t 2 >nul
start "subscriber" python subscriber.py
timeout /t 2 >nul
start "dashboard" python -m streamlit run dashboard.py
timeout /t 6 >nul
start "simulator" python simulator.py --interval 1
