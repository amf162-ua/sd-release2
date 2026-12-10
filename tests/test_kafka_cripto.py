import os
import socket
import sys
import threading

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "WM_Central"))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "WM_WS"))

from common import auditoria  # noqa: E402
from common import kafka_utils as K  # noqa: E402
from common.cripto import ErrorCripto, generar_clave  # noqa: E402
from common.protocolo import CanalTramas, construir, separar  # noqa: E402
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


def test_sobre_sin_cifrar_o_clave_erronea_lanza_error():
    clave_buena = generar_clave()
    clave_mala = generar_clave()
    sobre = K.empaquetar_cifrado("WS_01", clave_buena, {"ws_id": "WS_01", "caudal": 14.8})

    with pytest.raises(ErrorCripto):
        K.desempaquetar_cifrado(clave_mala, sobre)

    with pytest.raises(ErrorCripto):
        K.desempaquetar_cifrado(clave_buena, {"ws_id": "WS_01", "caudal": 14.8})


def test_sin_clave_no_se_publica_en_topics_cifrados(tmp_path, monkeypatch):
    bd = BaseDatos(str(tmp_path / "test.db"))
    bd.guardar_estacion("WS_01", "Alicante")
    central = Central(puerto_sockets=0, servidor_kafka="localhost:9092", bd=bd)

    enviados_central = []
    central.publicar = lambda topic, key, msg: enviados_central.append((topic, key, msg))
    central.ordenar("WS_01", "ACTIVAR")
    assert enviados_central == []

    engine = Engine("localhost:9092", "localhost", 6000)
    engine.ws_id = "WS_01"
    enviados_engine = []
    monkeypatch.setattr(K, "publicar", lambda prod, topic, key, val, log_fn=print: enviados_engine.append((topic, val)))

    engine.publicar(K.TOPIC_EVENTOS_WS, {"evento": "ENGINE_LISTO"})
    engine.publicar(K.TOPIC_TELEMETRIA, {"order_id": "ORD-1", "caudal": 15.0})
    assert enviados_engine == []


def test_central_ignora_mensajes_en_claro_y_registra_error(tmp_path, monkeypatch):
    ruta_auditoria = tmp_path / "auditoria.jsonl"
    monkeypatch.setattr(auditoria, "AUDITORIA_PATH", str(ruta_auditoria))
    bd = BaseDatos(str(tmp_path / "test.db"))
    bd.guardar_estacion("WS_01", "Alicante")

    central = Central(puerto_sockets=0, servidor_kafka="localhost:9092", bd=bd)
    ws = central.estaciones["WS_01"]
    ws.conectada = True
    ws.clave_sesion = generar_clave()
    ws.ip = "10.1.2.3"
    ws.riego = {"order_id": "ORD-1", "operator_id": "OP_01", "duracion": 10, "caudal": 12.0}

    # Telemetría inyectada en claro -> se descarta, no altera caudal y registra ERROR
    res = central._descifrar_mensaje_ws(K.TOPIC_TELEMETRIA, {"ws_id": "WS_01", "order_id": "ORD-1", "caudal": 99.9})
    assert res is None
    assert ws.riego["caudal"] == 12.0
    assert "Mensajes no comprensibles" in ws.error_comunicacion

    eventos = auditoria.leer_ultimos(10)
    assert len(eventos) == 1
    assert eventos[0]["accion"] == "ERROR"
    assert eventos[0]["ip"] == "10.1.2.3"


def test_engine_ignora_orden_en_claro_o_clave_incorrecta(monkeypatch):
    engine = Engine("localhost:9092", "localhost", 6000)
    engine.ws_id = "WS_01"
    engine.monitor_conectado = True
    engine.clave_sesion = generar_clave()

    mensajes_kafka = [
        (K.TOPIC_CENTRAL, {"tipo": K.TIPO_ORDEN, "ws_id": "WS_01", "orden": "BLOQUEAR"}, False),
        (K.TOPIC_CENTRAL, K.empaquetar_cifrado("WS_01", generar_clave(), {
            "tipo": K.TIPO_ORDEN, "ws_id": "WS_01", "orden": "BLOQUEAR"
        }), False),
    ]

    monkeypatch.setattr(K, "crear_productor", lambda srv, log_fn=print: object())
    monkeypatch.setattr(K, "escuchar", lambda srv, topics, grp, log_fn=print, listo=None: iter(mensajes_kafka))
    monkeypatch.setattr(engine, "_anunciar", lambda listo: None)
    engine.id_asignado.set()

    engine.bucle_kafka()
    assert engine.bloqueada is False


def test_engine_recibe_id_sin_clave_y_actualiza_con_clave():
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.bind(("127.0.0.1", 0))
    srv.listen(1)
    puerto = srv.getsockname()[1]

    clave_nueva = generar_clave()
    resultados = []
    paso_uno = threading.Event()
    listo_uno = threading.Event()
    paso_dos = threading.Event()
    listo_dos = threading.Event()

    def monitor_simulado():
        conn, _ = srv.accept()
        canal = CanalTramas(conn, timeout=3)
        try:
            canal.esperar_saludo()
            assert separar(canal.recibir()) == ["HOLA"]
            # Arranca sin clave: ID#WS_01
            canal.enviar(construir("ID", "WS_01"))
            assert paso_uno.wait(timeout=3)

            # Monitor se autentica y envía CLAVE#<clave_nueva>
            resp1 = separar(canal.peticion(construir("CLAVE", clave_nueva)))
            resultados.append(resp1)
            listo_uno.set()
            assert paso_dos.wait(timeout=3)

            # Reset de claves: Monitor envía CLAVE# vacío
            resp2 = separar(canal.peticion(construir("CLAVE", "")))
            resultados.append(resp2)
            listo_dos.set()
        finally:
            canal.cerrar()
            srv.close()

    threading.Thread(target=monitor_simulado, daemon=True).start()

    engine = Engine("localhost:9092", "127.0.0.1", puerto)
    threading.Thread(target=engine.bucle_monitor, daemon=True).start()

    assert engine.id_asignado.wait(timeout=3)
    assert engine.ws_id == "WS_01"
    assert engine.clave_sesion is None
    paso_uno.set()

    assert listo_uno.wait(timeout=3)
    assert resultados[0] == ["OK"]
    assert engine.clave_sesion == clave_nueva
    paso_dos.set()

    assert listo_dos.wait(timeout=3)
    assert resultados[1] == ["OK"]
    assert engine.clave_sesion is None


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

def test_riego_manual_del_engine_viaja_cifrado_y_central_lo_acepta(tmp_path, monkeypatch):
    monkeypatch.setattr(auditoria, "AUDITORIA_PATH", str(tmp_path / "auditoria.jsonl"))
    bd = BaseDatos(str(tmp_path / "test.db"))
    bd.guardar_estacion("WS_01", "Alicante")
    central = Central(puerto_sockets=0, servidor_kafka="localhost:9092", bd=bd)
    ws = central.estaciones["WS_01"]
    ws.clave_sesion = generar_clave()

    engine = Engine("localhost:9092", "localhost", 6000)
    engine.ws_id = "WS_01"
    enviados = []
    monkeypatch.setattr(K, "publicar", lambda prod, topic, key, val, log_fn=print: enviados.append((topic, val)) or True)

    # Sin clave de sesión la solicitud no sale
    assert engine.publicar(K.TOPIC_SOLICITUDES, {"origen": "ESTACION", "duracion": 10}) is False
    assert enviados == []

    engine.clave_sesion = ws.clave_sesion
    assert engine.publicar(K.TOPIC_SOLICITUDES, {"order_id": "ORD-M", "origen": "ESTACION",
                                                 "operator_id": "WS_01-LOCAL", "duracion": 10})
    topic, sobre = enviados[0]
    assert topic == K.TOPIC_SOLICITUDES
    assert set(sobre) == {"ws_id", "cifrado"}

    sol = central._solicitud_kafka(sobre)
    assert sol["ws_id"] == "WS_01"
    assert sol["origen"] == "ESTACION"
    assert sol["operator_id"] == "WS_01-LOCAL"
    assert sol["duracion"] == 10


def test_central_filtra_solicitudes_en_claro_o_con_clave_ajena(tmp_path, monkeypatch):
    monkeypatch.setattr(auditoria, "AUDITORIA_PATH", str(tmp_path / "auditoria.jsonl"))
    bd = BaseDatos(str(tmp_path / "test.db"))
    bd.guardar_estacion("WS_01", "Alicante")
    bd.guardar_estacion("WS_02", "Elche")
    central = Central(puerto_sockets=0, servidor_kafka="localhost:9092", bd=bd)
    central.estaciones["WS_01"].clave_sesion = generar_clave()
    central.estaciones["WS_02"].clave_sesion = generar_clave()

    # La de un FO va en claro y pasa tal cual (luego se comprueba el operario)
    fo = {"order_id": "ORD-1", "operator_id": "OP_01", "ws_id": "WS_01", "duracion": 5, "origen": "FO"}
    assert central._solicitud_kafka(fo) is fo

    # En claro diciendo venir de una WS: se descarta y queda en auditoría
    falsa = {"order_id": "ORD-2", "operator_id": "WS_01-LOCAL", "ws_id": "WS_01", "duracion": 5,
             "origen": "ESTACION"}
    assert central._solicitud_kafka(falsa) is None
    assert auditoria.leer_ultimos(10)[-1]["accion"] == "ERROR"

    # Cifrada con otra clave: no se descifra
    mala = K.empaquetar_cifrado("WS_01", generar_clave(), {"ws_id": "WS_01", "duracion": 5})
    assert central._solicitud_kafka(mala) is None

    # WS_02 cifra con su clave pero pide regar WS_01: manda el ws_id del sobre
    sobre = K.empaquetar_cifrado("WS_02", central.estaciones["WS_02"].clave_sesion,
                                 {"ws_id": "WS_01", "operator_id": "OP_01", "duracion": 5})
    sol = central._solicitud_kafka(sobre)
    assert sol["ws_id"] == "WS_02"
    assert sol["operator_id"] == "WS_02-LOCAL"
