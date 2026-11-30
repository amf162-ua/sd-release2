import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "WM_Central"))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "WM_WS"))

from common import auditoria  # noqa: E402
from common import kafka_utils as K  # noqa: E402
from common.cripto import ErrorCripto, generar_clave  # noqa: E402
from database import BaseDatos  # noqa: E402
from WM_Central import Central  # noqa: E402
from WM_WS_E import Engine  # noqa: E402


def test_sobre_cifrado_ida_y_vuelta():
    clave = generar_clave()
    original = {"ws_id": "WS_01", "evento": "RIEGO_INICIADO", "order_id": "ORD-1"}

    sobre = K.empaquetar_cifrado("WS_01", clave, original)
    assert sobre["ws_id"] == "WS_01"
    assert "cifrado" in sobre
    assert "RIEGO_INICIADO" not in sobre["cifrado"]

    recuperado = K.desempaquetar_cifrado(clave, sobre)
    assert recuperado == original


def test_sobre_cifrado_clave_erronea_lanza_error():
    clave_buena = generar_clave()
    clave_mala = generar_clave()
    sobre = K.empaquetar_cifrado("WS_01", clave_buena, {"ws_id": "WS_01", "caudal": 14.8})

    with pytest.raises(ErrorCripto):
        K.desempaquetar_cifrado(clave_mala, sobre)


def test_central_y_engine_intercambian_mensajes_cifrados(tmp_path, monkeypatch):
    monkeypatch.setattr(auditoria, "AUDITORIA_PATH", str(tmp_path / "auditoria.jsonl"))
    bd = BaseDatos(str(tmp_path / "test.db"))
    bd.guardar_estacion("WS_01", "Alicante")

    central = Central(puerto_sockets=0, servidor_kafka="localhost:9092", bd=bd)
    ws = central.estaciones["WS_01"]
    ws.conectada = True
    ws.clave_sesion = generar_clave()

    # 1. Central envía ORDEN cifrada por wm-central
    enviados_central = []
    central.publicar = lambda topic, key, msg: enviados_central.append((topic, key, msg))
    central.ordenar("WS_01", "ACTIVAR")

    assert len(enviados_central) == 1
    topic, _, sobre_orden = enviados_central[0]
    assert topic == K.TOPIC_CENTRAL
    assert sobre_orden["ws_id"] == "WS_01"
    assert "cifrado" in sobre_orden

    orden_descifrada = K.desempaquetar_cifrado(ws.clave_sesion, sobre_orden)
    assert orden_descifrada["orden"] == "ACTIVAR"

    # 2. Engine publica telemetría cifrada -> Central la descifra y actualiza WS_01
    ws.riego = {"order_id": "ORD-1", "operator_id": "OP_01", "duracion": 10}
    engine = Engine("localhost:9092", "localhost", 6000)
    engine.ws_id = "WS_01"
    engine.clave_sesion = ws.clave_sesion

    enviados_engine = []
    monkeypatch.setattr(K, "publicar", lambda prod, topic, key, val, log_fn=print: enviados_engine.append((topic, val)))
    engine.publicar(K.TOPIC_TELEMETRIA, {"order_id": "ORD-1", "caudal": 15.2, "volumen": 1.5, "segundos": 6})

    _, sobre_tel = enviados_engine[0]
    assert "cifrado" in sobre_tel
    tel_descifrada = central._descifrar_mensaje_ws(K.TOPIC_TELEMETRIA, sobre_tel)
    assert tel_descifrada is not None
    central.procesar_telemetria(tel_descifrada)
    assert ws.riego["caudal"] == 15.2

    # 3. Si cambia la clave en el Engine -> Central registra error y descarta
    engine.clave_sesion = generar_clave()
    engine.publicar(K.TOPIC_TELEMETRIA, {"order_id": "ORD-1", "caudal": 99.9, "volumen": 9.9, "segundos": 7})
    _, sobre_malo = enviados_engine[1]
    assert central._descifrar_mensaje_ws(K.TOPIC_TELEMETRIA, sobre_malo) is None
    assert "Mensajes no comprensibles" in ws.error_comunicacion

    # 4. Al restaurar la clave -> Central vuelve a descifrar y limpia el error
    engine.clave_sesion = ws.clave_sesion
    engine.publicar(K.TOPIC_TELEMETRIA, {"order_id": "ORD-1", "caudal": 14.9, "volumen": 2.0, "segundos": 8})
    _, sobre_recuperado = enviados_engine[2]
    tel_ok = central._descifrar_mensaje_ws(K.TOPIC_TELEMETRIA, sobre_recuperado)
    assert tel_ok["caudal"] == 14.9
    assert ws.error_comunicacion is None