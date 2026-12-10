#!/usr/bin/env bash
# Arranque del servicio "core" de Railway: WM_Registry y WM_Central (con API_Central dentro).
#
# Van en el mismo contenedor porque comparten la BD SQLite del volumen /data, pero sus caídas
# son independientes, como pide la guía de corrección:
#   - Si cae WM_Registry, solo se pierde el alta/baja de estaciones: CENTRAL sigue sirviendo
#     riegos. Su vigilante lo vuelve a arrancar pasados REGISTRY_REINICIO segundos.
#   - Si cae WM_Central, el contenedor termina y Railway lo reinicia entero (es el proceso
#     principal: con exec ocupa el lugar de este script).
#
# Para simular la caída del Registry (demo R6):  railway ssh  →  kill $(cat /tmp/registry.pid)

ESPERA=${REGISTRY_REINICIO:-20}
PID_REGISTRY=/tmp/registry.pid

vigilar_registry() {
    while true; do
        python -u WM_Registry/registry.py &
        echo $! > "$PID_REGISTRY"
        wait $!
        echo "[CORE] WM_Registry ha caído (código $?). CENTRAL sigue en marcha; se reinicia en ${ESPERA} s"
        sleep "$ESPERA"
        echo "[CORE] Reiniciando WM_Registry"
    done
}

vigilar_registry &
exec python -u WM_Central/WM_Central.py
