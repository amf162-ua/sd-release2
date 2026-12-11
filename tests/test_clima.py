import io
import json
import os
import sys
from unittest.mock import patch

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "WM_Central"))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "WM_W"))

from common import auditoria  # noqa: E402
from database import BaseDatos  # noqa: E402
from WM_Central import Central  # noqa: E402
import WM_W  # noqa: E402


class _FakeHTTPResponse(io.BytesIO):
    def __init__(self, payload: dict):
        super().__init__(json.dumps(payload).encode("utf-8"))

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()


def test_consultar_openweather_helada_lluvia_y_ok():
    with patch("urllib.request.urlopen", return_value=_FakeHTTPResponse({
        "name": "Oslo",
        "main": {"temp": -1.5},
        "weather": [{"main": "Clear", "description": "cielo claro"}],
    })):
        res = WM_W.consultar_openweather("Oslo", "fake-key")
    assert res["estado"] == "HELADA"
    assert res["temp"] == -1.5

    with patch("urllib.request.urlopen", return_value=_FakeHTTPResponse({
        "name": "London",
        "main": {"temp": 14.0},
        "weather": [{"main": "Rain", "description": "lluvia ligera"}],
    })):
        res = WM_W.consultar_openweather("London", "fake-key")
    assert res["estado"] == "LLUVIA"

    with patch("urllib.request.urlopen", return_value=_FakeHTTPResponse({
        "name": "Alicante",
        "main": {"temp": 21.3},
        "weather": [{"main": "Clear", "description": "cielo claro"}],
    })):
        res = WM_W.consultar_openweather("Alicante", "fake-key")
    assert res["estado"] == "OK"


def test_oficina_clima_notifica_alerta_y_cancelacion(tmp_path):
    fichero_ciudades = tmp_path / "ciudades.txt"
    fichero_ciudades.write_text("WS_01 Oslo\n", encoding="utf-8")

    # Evitamos que el hilo daemon se dispare en mitad del test
    with patch.object(WM_W.threading.Thread, "start"):
        oficina = WM_W.OficinaClima(
            api_key="fake-key",
            url_central="http://localhost:8080",
            fichero_ciudades=str(fichero_ciudades),
        )

    llamadas_http = []
    oficina._enviar_http = lambda metodo, url, payload=None: llamadas_http.append((metodo, url, payload))

    # 1. Alerta de helada -> PUT /weather/WS_01
    oficina._notificar_central("WS_01", {
        "ciudad": "Oslo",
        "temp": -3.0,
        "estado": "HELADA",
        "descripcion": "nevada ligera",
    })
    assert len(llamadas_http) == 1
    assert llamadas_http[0][0] == "PUT"
    assert llamadas_http[0][1].endswith("/weather/WS_01")
    assert llamadas_http[0][2]["motivo"] == "HELADA"

    # 2. Clima vuelve a ser favorable -> DELETE /weather/WS_01
    oficina._notificar_central("WS_01", {
        "ciudad": "Oslo",
        "temp": 19.0,
        "estado": "OK",
        "descripcion": "despejado",
    })
    assert len(llamadas_http) == 2
    assert llamadas_http[1][0] == "DELETE"
    assert llamadas_http[1][1].endswith("/weather/WS_01")


def test_riego_en_curso_termina_normal_y_luego_pasa_a_fuera_servicio(tmp_path, monkeypatch):
    monkeypatch.setattr(auditoria, "AUDITORIA_PATH", str(tmp_path / "auditoria.jsonl"))
    bd = BaseDatos(str(tmp_path / "test.db"))
    bd.guardar_estacion("WS_01", "Alicante")
    bd.guardar_operario("OP_01", "Laura")

    central = Central(puerto_sockets=0, servidor_kafka="localhost:9092", bd=bd)
    ws = central.estaciones["WS_01"]
    ws.conectada = True
    ws.riego = {
        "order_id": "ORD-1",
        "operator_id": "OP_01",
        "duracion": 15,
        "caudal": 12.5,
        "volumen": 50.0,
        "segundos": 4,
    }
    assert ws.estado == "REGANDO"

    # Llega alerta climática mientras está regando -> sigue REGANDO
    ok, _ = central.registrar_alerta_clima("WS_01", "LLUVIA", temperatura=11.0, ciudad="Alicante")
    assert ok is True
    assert ws.estado == "REGANDO"

    # Finaliza el riego en curso con normalidad -> pasa automáticamente a FUERA_SERVICIO
    central.procesar_evento({
        "ws_id": "WS_01",
        "evento": "RIEGO_FINALIZADO",
        "order_id": "ORD-1",
        "operator_id": "OP_01",
        "motivo": "TIEMPO_COMPLETADO",
        "segundos": 15,
        "volumen": 180.0,
    })
    assert ws.estado == "FUERA_SERVICIO"

    # Si cancelamos la alerta -> vuelve a DISPONIBLE
    central.cancelar_alerta_clima("WS_01")
    assert ws.estado == "DISPONIBLE"


def _central_con_ws(tmp_path, monkeypatch):
    monkeypatch.setattr(auditoria, "AUDITORIA_PATH", str(tmp_path / "auditoria.jsonl"))
    bd = BaseDatos(str(tmp_path / "test.db"))
    bd.guardar_estacion("WS_01", "Alicante")
    central = Central(puerto_sockets=0, servidor_kafka="localhost:9092", bd=bd)
    central.productor = None
    central.estaciones["WS_01"].conectada = True
    return central, central.estaciones["WS_01"]


def test_cancelar_alerta_no_desbloquea_un_bloqueo_manual(tmp_path, monkeypatch):
    central, ws = _central_con_ws(tmp_path, monkeypatch)
    central.orden_central("BLOQUEAR", "WS_01")          # el operario la bloquea
    central.registrar_alerta_clima("WS_01", "LLUVIA")
    central.cancelar_alerta_clima("WS_01")
    assert ws.alerta_clima is None
    assert ws.bloqueada is True                          # sigue bloqueada a mano
    assert ws.estado == "FUERA_SERVICIO"
    assert central.bd.estaciones()[0]["bloqueada"]       # y persistida


def test_cancelar_sin_alerta_no_toca_la_estacion(tmp_path, monkeypatch):
    central, ws = _central_con_ws(tmp_path, monkeypatch)
    central.orden_central("BLOQUEAR", "WS_01")
    ok, _ = central.cancelar_alerta_clima("WS_01")       # DELETE idempotente
    assert ok is True
    assert ws.bloqueada is True


def test_alerta_clima_no_persiste_como_bloqueo_manual_y_bloquea_engine_al_acabar_riego(tmp_path, monkeypatch):
    monkeypatch.setattr(auditoria, "AUDITORIA_PATH", str(tmp_path / "auditoria.jsonl"))
    from common.cripto import generar_clave

    bd = BaseDatos(str(tmp_path / "test.db"))
    bd.guardar_estacion("WS_01", "Alicante")
    bd.guardar_operario("OP_01", "Laura")

    central = Central(puerto_sockets=0, servidor_kafka="localhost:9092", bd=bd)
    ws = central.estaciones["WS_01"]
    ws.conectada = True
    ws.clave_sesion = generar_clave()
    enviados = []
    central.publicar = lambda topic, key, msg: enviados.append((topic, key, msg))

    ws.riego = {"order_id": "ORD-2", "operator_id": "OP_01", "duracion": 10, "caudal": 15.0, "volumen": 1.0, "segundos": 4}
    central.registrar_alerta_clima("WS_01", "LLUVIA", temperatura=12.0, ciudad="Alicante")
    assert enviados == []                                # en curso: no corta ni bloquea todavía
    assert central.bd.estaciones()[0]["bloqueada"] is False

    central.procesar_evento({
        "ws_id": "WS_01", "evento": "RIEGO_FINALIZADO", "order_id": "ORD-2",
        "operator_id": "OP_01", "motivo": "COMPLETADO", "segundos": 10, "volumen": 2.5,
    })
    assert ws.estado == "FUERA_SERVICIO"
    assert len(enviados) >= 1                            # ahora sí envía ORDEN BLOQUEAR al Engine

    # Si Central se reinicia, la alerta no queda grabada como bloqueo manual permanente en BD
    central_reiniciada = Central(puerto_sockets=0, servidor_kafka="localhost:9092", bd=BaseDatos(bd.ruta))
    assert central_reiniciada.estaciones["WS_01"].bloqueada is False


def _oficina(tmp_path):
    fichero = tmp_path / "ciudades.txt"
    fichero.write_text("WS_01 Alicante\n", encoding="utf-8")
    with patch.object(WM_W.threading.Thread, "start"):
        oficina = WM_W.OficinaClima("fake-key", "http://central", str(fichero))
    enviados = []
    oficina._enviar_http = lambda metodo, url, payload=None: enviados.append((metodo, url, payload))
    return oficina, enviados


def test_el_buen_tiempo_se_reenvia_aunque_no_cambie(tmp_path):
    """CENTRAL pierde el clima al reiniciarse: WM_W se lo tiene que volver a mandar."""
    oficina, enviados = _oficina(tmp_path)
    info = {"ciudad": "Alicante", "temp": 20.0, "estado": "OK", "descripcion": "despejado"}
    oficina._notificar_central("WS_01", info)
    oficina._notificar_central("WS_01", info)
    assert [(m, p["motivo"]) for m, _, p in enviados] == [("PUT", "OK"), ("PUT", "OK")]


def test_una_cancelacion_perdida_se_corrige_en_la_siguiente_consulta(tmp_path, monkeypatch):
    monkeypatch.setattr(auditoria, "AUDITORIA_PATH", str(tmp_path / "auditoria.jsonl"))
    bd = BaseDatos(str(tmp_path / "test.db"))
    bd.guardar_estacion("WS_01", "Alicante")
    central = Central(puerto_sockets=0, servidor_kafka="localhost:9092", bd=bd)
    central.registrar_alerta_clima("WS_01", "HELADA", -3.0, "Oslo")
    oficina, enviados = _oficina(tmp_path)
    oficina.alertas_activas["WS_01"] = "HELADA"
    bueno = {"ciudad": "Alicante", "temp": 20.0, "estado": "OK", "descripcion": "despejado"}

    oficina._notificar_central("WS_01", bueno)            # DELETE, que suponemos perdido
    oficina._notificar_central("WS_01", bueno)
    metodo, _, p = enviados[-1]
    assert (metodo, p["motivo"]) == ("PUT", "OK")
    central.actualizar_clima_normal("WS_01", p["temperatura"], p["ciudad"])
    assert central.estaciones["WS_01"].alerta_clima is None
