"""Tokens caducables: CENTRAL y Registry los rechazan y la WS los renueva con su certificado."""

import sqlite3
import time

import pytest

from common import auth, certificados, credenciales, identidad, registry_cliente
from test_auth import _conectar, central  # noqa: F401  (fixture)
from WM_Registry import registry
from WM_WS import registro_ws


def _caducar(ruta, ws_id):
    conn = credenciales.abrir(str(ruta))
    conn.execute("UPDATE credenciales SET token_caduca = ? WHERE ws_id = ?", (int(time.time()) - 1, ws_id))
    conn.commit()
    conn.close()


def test_la_vida_del_token_es_configurable(tmp_path, monkeypatch):
    monkeypatch.setenv('TOKEN_VIDA_MIN', '2')
    conn = credenciales.abrir(str(tmp_path / "bd.db"))
    token = credenciales.crear(conn, "WS_77", "Parque X", "huella")
    assert 110 <= credenciales.obtener(conn, "WS_77")['token_caduca'] - time.time() <= 120
    assert credenciales.verificar_token(conn, "WS_77", token)


def test_central_rechaza_caducado_y_acepta_renovado(central):  # noqa: F811
    conn = credenciales.abrir(central.bd.ruta)
    token = credenciales.crear(conn, "WS_77", "Parque X", "huella")
    _caducar(central.bd.ruta, "WS_77")
    with pytest.raises(auth.ErrorAuth, match="TOKEN_CADUCADO"):
        auth.autenticar_monitor(_conectar(central), "WS_77", token, "OK")

    nuevo = credenciales.renovar_token(conn, "WS_77")
    with pytest.raises(auth.ErrorAuth, match="CREDENCIAL_INVALIDA"):
        auth.autenticar_monitor(_conectar(central), "WS_77", token, "OK")
    canal = _conectar(central)
    assert auth.autenticar_monitor(canal, "WS_77", nuevo, "OK")

    # Caducar con la sesión abierta no la corta
    _caducar(central.bd.ruta, "WS_77")
    auth.enviar_estado(canal, "WS_77", central.estaciones["WS_77"].clave_sesion, "OK")


def test_renovar_desde_el_menu(servidor, tmp_path):
    url, ca = servidor
    carpeta = tmp_path / "WS_01"
    registro_ws.opcion_registrar(url, ca, carpeta, "WS_01", "Parque X")
    viejo = identidad.cargar(carpeta).token
    _caducar(registry.app.config['DB_PATH'], "WS_01")
    assert "401" in registro_ws.opcion_baja(url, ca, carpeta, "WS_01")

    assert "renovado" in registro_ws.opcion_renovar(url, ca, carpeta, "WS_01")
    assert identidad.cargar(carpeta).token != viejo
    assert "dada de baja" in registro_ws.opcion_baja(url, ca, carpeta, "WS_01")


@pytest.mark.parametrize("caso", ["otro_par", "clave_ajena", "firma_vieja", "otra_ws"])
def test_renovacion_falsa_se_rechaza(servidor, tmp_path, caso):
    url, ca = servidor
    carpeta = tmp_path / "WS_01"
    registro_ws.opcion_registrar(url, ca, carpeta, "WS_01", "Parque X")
    ident = identidad.cargar(carpeta)
    clave_falsa, cert_falso = certificados.generar("WS_01", "Parque X")
    cert = cert_falso if caso == "otro_par" else ident.cert_pem
    clave = clave_falsa if caso in ("otro_par", "clave_ajena") else ident.clave_pem
    ts = int(time.time()) - (registry.MARGEN_FIRMA + 60 if caso == "firma_vieja" else 0)
    firmada = "WS_02" if caso == "otra_ws" else "WS_01"
    firma = certificados.firmar(clave, certificados.mensaje_renovacion(firmada, ts))

    with pytest.raises(registry_cliente.ErrorRegistry) as exc:
        registry_cliente._peticion('POST', f"{url}/ws/WS_01/token", ca,
                                   {'certificado_pem': cert, 'ts': ts, 'firma': firma})
    assert exc.value.estado == 401


def test_no_se_renueva_una_ws_de_baja(servidor, tmp_path):
    url, ca = servidor
    carpeta = tmp_path / "WS_01"
    registro_ws.opcion_registrar(url, ca, carpeta, "WS_01", "Parque X")
    ident = identidad.cargar(carpeta)
    registro_ws.opcion_baja(url, ca, carpeta, "WS_01")
    with pytest.raises(registry_cliente.ErrorRegistry) as exc:
        registry_cliente.renovar_token(url, ca, "WS_01", ident.cert_pem, ident.clave_pem)
    assert exc.value.estado == 404


def test_migra_una_bd_anterior(tmp_path):
    ruta = str(tmp_path / "vieja.db")
    conn = sqlite3.connect(ruta)
    conn.execute("CREATE TABLE credenciales (ws_id TEXT PRIMARY KEY, ubicacion TEXT NOT NULL, "
                 "huella_cert TEXT NOT NULL, clave_auth TEXT NOT NULL, clave_sesion TEXT, "
                 "activa INTEGER NOT NULL DEFAULT 1, alta_ts TEXT NOT NULL)")
    conn.execute("INSERT INTO credenciales VALUES ('WS_01','X','h',?,NULL,1,'2026-12-01')",
                 (auth.clave_auth("tok"),))
    conn.commit()
    conn.close()
    credenciales.abrir(ruta).close()
    conn = credenciales.abrir(ruta)      # y abrirla otra vez no vuelve a migrar
    assert credenciales.verificar_token(conn, "WS_01", "tok")
