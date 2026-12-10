import json
import threading
from common import auditoria


def test_registrar_y_leer_basico(tmp_path, monkeypatch):
    # 1. Preparar
    fichero = tmp_path / "auditoria.jsonl"
    monkeypatch.setattr(auditoria, "AUDITORIA_PATH", str(fichero))

    # 2. Ejecutar
    ev = auditoria.registrar("WS_01", "10.0.0.5", "AUTH_OK", "Autenticación correcta")
    ultimos = auditoria.leer_ultimos(10)

    # 3. Comprobar
    assert ev["actor"] == "WS_01"
    assert ev["ip"] == "10.0.0.5"
    assert ev["accion"] == "AUTH_OK"
    assert "ts" in ev
    assert len(ultimos) == 1
    assert ultimos[0]["descripcion"] == "Autenticación correcta"


def test_campos_extra_y_limite(tmp_path, monkeypatch):
    # 1. Preparar
    fichero = tmp_path / "auditoria.jsonl"
    monkeypatch.setattr(auditoria, "AUDITORIA_PATH", str(fichero))

    # 2. Ejecutar
    for i in range(5):
        auditoria.registrar(
            f"WS_0{i}",
            "127.0.0.1",
            "ALERTA_CLIMA",
            "Lluvia detectada",
            ciudad="Madrid",
            temperatura=12.3,
        )
    ultimos = auditoria.leer_ultimos(2)

    # 3. Comprobar
    assert len(ultimos) == 2
    assert ultimos[0]["actor"] == "WS_03"
    assert ultimos[1]["actor"] == "WS_04"
    assert ultimos[1]["ciudad"] == "Madrid"
    assert ultimos[1]["temperatura"] == 12.3


def test_leer_cuando_no_existe_fichero(tmp_path, monkeypatch):
    # 1. Preparar
    fichero = tmp_path / "no_existe.jsonl"
    monkeypatch.setattr(auditoria, "AUDITORIA_PATH", str(fichero))

    # 2. Ejecutar y Comprobar
    assert auditoria.leer_ultimos(10) == []


def test_concurrencia_hilos(tmp_path, monkeypatch):
    # 1. Preparar
    fichero = tmp_path / "auditoria.jsonl"
    monkeypatch.setattr(auditoria, "AUDITORIA_PATH", str(fichero))

    # 2. Ejecutar
    def escribir(idx):
        auditoria.registrar("CENTRAL", "127.0.0.1", "ESTADO_WS", f"Evento {idx}")

    hilos = [threading.Thread(target=escribir, args=(i,)) for i in range(20)]
    for h in hilos:
        h.start()
    for h in hilos:
        h.join()

    # 3. Comprobar
    lineas = fichero.read_text(encoding="utf-8").splitlines()
    assert len(lineas) == 20
    for linea in lineas:
        parsed = json.loads(linea)
        assert parsed["actor"] == "CENTRAL"


def test_central_audita_riegos_fugas_bloqueos_y_fo_no_registrado(tmp_path, monkeypatch):
    import os
    import sys
    sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "WM_Central"))
    from database import BaseDatos
    from WM_Central import Central
    from common.cripto import generar_clave

    fichero = tmp_path / "auditoria.jsonl"
    monkeypatch.setattr(auditoria, "AUDITORIA_PATH", str(fichero))

    bd = BaseDatos(str(tmp_path / "bd.db"))
    bd.guardar_estacion("WS_01", "Alicante")
    bd.guardar_operario("OP_01", "Ana")
    central = Central(puerto_sockets=0, servidor_kafka="localhost:9092", bd=bd)
    central.productor = None

    ws = central.estaciones["WS_01"]
    ws.conectada = True
    ws.ip = "10.0.0.22"
    ws.clave_sesion = generar_clave()

    # 1. FO no registrado con IP declarada -> AUTH_KO con la IP del FO
    central.procesar_solicitud({"order_id": "ORD-NO", "operator_id": "OP_99", "ws_id": "WS_01", "duracion": 5, "ip": "10.0.0.99"})

    # 2. Riego válido pedido por OP_01 desde 10.0.0.15 -> RIEGO_INICIADO y RIEGO_FINALIZADO
    central.procesar_solicitud({"order_id": "ORD-1", "operator_id": "OP_01", "ws_id": "WS_01", "duracion": 10, "ip": "10.0.0.15"})
    central.procesar_evento({"ws_id": "WS_01", "evento": "RIEGO_INICIADO", "order_id": "ORD-1"})
    central.procesar_evento({
        "ws_id": "WS_01", "evento": "RIEGO_FINALIZADO", "order_id": "ORD-1",
        "operator_id": "OP_01", "motivo": "COMPLETADO", "segundos": 10, "volumen": 2.5,
    })

    # 3. Fuga y recuperación -> FUGA y FUGA_RESUELTA con IP de la WS
    central._actualizar_salud(ws, "KO")
    central._actualizar_salud(ws, "OK")

    eventos = auditoria.leer_ultimos(20)
    acciones = [e["accion"] for e in eventos]
    assert acciones == ["AUTH_KO", "RIEGO_INICIADO", "RIEGO_FINALIZADO", "FUGA", "FUGA_RESUELTA"]
    assert eventos[0]["ip"] == "10.0.0.99"
    assert eventos[1]["ip"] == "10.0.0.15"
    assert eventos[3]["ip"] == "10.0.0.22"
    assert eventos[4]["ip"] == "10.0.0.22"