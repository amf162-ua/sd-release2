import os
import stat

import pytest

from common import certificados, identidad


def test_carpeta_vacia_no_hay_identidad(tmp_path):
    assert identidad.cargar(tmp_path / "WS_01") is None


def test_crear_genera_clave_y_certificado_con_su_ws_id(tmp_path):
    ident = identidad.crear(tmp_path / "WS_01", "WS_01", "Parque X")

    assert certificados.nombre_comun(ident.cert_pem) == "WS_01"
    assert "PRIVATE KEY" in ident.clave_pem
    assert ident.token is None                     # aún no registrada


def test_crear_dos_veces_no_regenera(tmp_path):
    primera = identidad.crear(tmp_path / "WS_01", "WS_01", "Parque X")
    segunda = identidad.crear(tmp_path / "WS_01", "WS_01", "Parque X")

    assert segunda.cert_pem == primera.cert_pem    # misma huella que tiene el Registry


def test_el_token_sobrevive_a_un_reinicio(tmp_path):
    carpeta = tmp_path / "WS_01"
    identidad.crear(carpeta, "WS_01", "Parque X")
    identidad.guardar_token(carpeta, "abc123")

    assert identidad.cargar(carpeta).token == "abc123"   # cargar = lo que hace el Monitor al arrancar


def test_borrar_token_tras_la_baja(tmp_path):
    carpeta = tmp_path / "WS_01"
    identidad.crear(carpeta, "WS_01", "Parque X")
    identidad.guardar_token(carpeta, "abc123")
    identidad.borrar_token(carpeta)

    ident = identidad.cargar(carpeta)
    assert ident.token is None
    assert ident.cert_pem                          # el certificado se conserva


@pytest.mark.skipif(os.name == "nt", reason="chmod no aplica en Windows")
def test_clave_y_token_solo_legibles_por_el_propietario(tmp_path):
    carpeta = tmp_path / "WS_01"
    identidad.crear(carpeta, "WS_01", "Parque X")
    identidad.guardar_token(carpeta, "abc123")

    for nombre in ("clave.pem", "token"):
        assert stat.S_IMODE(os.stat(carpeta / nombre).st_mode) == 0o600