from common import identidad
from WM_WS import registro_ws


def test_registrar_guarda_el_token(servidor, tmp_path):
    url, ca = servidor
    carpeta = tmp_path / "WS_01"

    mensaje = registro_ws.opcion_registrar(url, ca, carpeta, "WS_01", "Parque X")

    assert "registrada correctamente" in mensaje
    assert identidad.cargar(carpeta).token


def test_registrar_dos_veces_no_vuelve_a_llamar_al_registry(servidor, tmp_path):
    url, ca = servidor
    carpeta = tmp_path / "WS_01"
    registro_ws.opcion_registrar(url, ca, carpeta, "WS_01", "Parque X")
    token = identidad.cargar(carpeta).token

    mensaje = registro_ws.opcion_registrar(url, ca, carpeta, "WS_01", "Parque X")

    assert "ya está registrada" in mensaje
    assert identidad.cargar(carpeta).token == token


def test_registry_caido_no_guarda_token(tmp_path, servidor):
    _, ca = servidor
    carpeta = tmp_path / "WS_01"

    mensaje = registro_ws.opcion_registrar("https://127.0.0.1:1", ca, carpeta, "WS_01", "Parque X")

    assert "WM_Registry no responde" in mensaje
    assert identidad.cargar(carpeta).token is None


def test_baja_borra_el_token(servidor, tmp_path):
    url, ca = servidor
    carpeta = tmp_path / "WS_01"
    registro_ws.opcion_registrar(url, ca, carpeta, "WS_01", "Parque X")

    mensaje = registro_ws.opcion_baja(url, ca, carpeta, "WS_01")

    assert "dada de baja" in mensaje
    assert identidad.cargar(carpeta).token is None


def test_baja_sin_registrar(servidor, tmp_path):
    url, ca = servidor

    assert "no está registrada" in registro_ws.opcion_baja(url, ca, tmp_path / "WS_01", "WS_01")


def test_baja_con_token_rechazado_lo_conserva(servidor, tmp_path):
    url, ca = servidor
    carpeta = tmp_path / "WS_01"
    registro_ws.opcion_registrar(url, ca, carpeta, "WS_01", "Parque X")
    identidad.guardar_token(carpeta, "token-falso")

    mensaje = registro_ws.opcion_baja(url, ca, carpeta, "WS_01")

    assert "401" in mensaje
    assert identidad.cargar(carpeta).token == "token-falso"


def test_texto_estado(servidor, tmp_path):
    url, ca = servidor
    carpeta = tmp_path / "WS_01"
    assert "registrada: no" in registro_ws.texto_estado(carpeta, "WS_01", False)

    registro_ws.opcion_registrar(url, ca, carpeta, "WS_01", "Parque X")

    assert "registrada: sí" in registro_ws.texto_estado(carpeta, "WS_01", True)
