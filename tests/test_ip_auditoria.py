"""La auditoría recoge la IP que declara cada PC, no la del proxy de Railway."""

import pytest

from common import auditoria, auth, red
from test_auth import _conectar, _registrar, central  # noqa: F401
from WM_WS import registro_ws


def test_mi_ip_usa_IP_PC(monkeypatch):
    monkeypatch.setenv('IP_PC', '10.1.2.3')
    assert red.mi_ip('127.0.0.1', 9) == '10.1.2.3'
    monkeypatch.delenv('IP_PC')
    assert red.mi_ip('127.0.0.1', 9) == '127.0.0.1'


@pytest.mark.parametrize("declarada, esperada", [
    ("10.1.2.3", "10.1.2.3"), ("no-es-ip", "127.0.0.1"), (None, "127.0.0.1")])
def test_central_audita_la_ip_declarada(central, declarada, esperada):  # noqa: F811
    token = _registrar(central)
    canal = _conectar(central)
    auth.autenticar_monitor(canal, "WS_77", token, "OK", ip=declarada)
    auth.enviar_estado(canal, "WS_77", central.estaciones["WS_77"].clave_sesion, "OK")
    assert central.estaciones["WS_77"].ip == esperada
    ok = [e for e in auditoria.leer_ultimos(10) if e["accion"] == "AUTH_OK"]
    assert ok[-1]["ip"] == esperada


def test_el_rechazo_tambien_lleva_la_ip(central):  # noqa: F811
    with pytest.raises(auth.ErrorAuth):
        auth.autenticar_monitor(_conectar(central), "WS_99", "x", "OK", ip="10.1.2.3")
    assert auditoria.leer_ultimos(1)[0]["ip"] == "10.1.2.3"


def test_registry_audita_la_ip_declarada(servidor, tmp_path, monkeypatch):
    url, ca = servidor
    monkeypatch.setenv('IP_PC', '10.1.2.3')
    registro_ws.opcion_registrar(url, ca, tmp_path / "WS_01", "WS_01", "X")
    assert auditoria.leer_ultimos(1)[0]["ip"] == "10.1.2.3"


def test_fin_de_riego_lleva_la_ip_de_la_estacion(central):  # noqa: F811
    token = _registrar(central)
    canal = _conectar(central)
    auth.autenticar_monitor(canal, "WS_77", token, "OK", ip="10.1.2.3")
    ws = central.estaciones["WS_77"]
    ws.riego = {'order_id': 'O1', 'operator_id': 'OP_01', 'ip': '10.9.9.9'}
    central._finalizar_riego(ws, 'COMPLETADO', 5, 1.0)
    fin = [e for e in auditoria.leer_ultimos(10) if e["accion"] == "RIEGO_FINALIZADO"][-1]
    assert (fin["actor"], fin["ip"]) == ("WS_77", "10.1.2.3")
