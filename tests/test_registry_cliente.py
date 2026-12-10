import pytest

from common import certificados, registry_cliente


def test_registrar_devuelve_token(servidor):
    url, ca = servidor
    _, pem = certificados.generar("WS_01", "Parque X")

    token = registry_cliente.registrar(url, ca, "WS_01", "Parque X", pem)

    assert isinstance(token, str)
    assert len(token) > 0


def test_registrar_dos_veces_da_409(servidor):
    url, ca = servidor
    _, pem = certificados.generar("WS_01", "Parque X")
    registry_cliente.registrar(url, ca, "WS_01", "Parque X", pem)

    with pytest.raises(registry_cliente.ErrorRegistry) as exc:
        registry_cliente.registrar(url, ca, "WS_01", "Parque X", pem)

    assert exc.value.estado == 409


def test_registry_caido_lanza_error_sin_estado(servidor):
    _, ca = servidor
    _, pem = certificados.generar("WS_01", "Parque X")

    with pytest.raises(registry_cliente.ErrorRegistry) as exc:
        registry_cliente.registrar("https://127.0.0.1:1", ca, "WS_01", "Parque X", pem)

    assert exc.value.estado is None


def test_certificado_no_fijado_se_rechaza(servidor, tmp_path, cert_servidor):
    url, _ = servidor
    otra = tmp_path / "otra"
    otra.mkdir()
    ca_falsa, _ = cert_servidor(otra)
    _, pem = certificados.generar("WS_01", "Parque X")

    with pytest.raises(registry_cliente.ErrorRegistry) as exc:
        registry_cliente.registrar(url, ca_falsa, "WS_01", "Parque X", pem)

    assert exc.value.estado is None


def test_una_url_http_se_rechaza_sin_conectar(servidor):
    _, ca = servidor
    _, pem = certificados.generar("WS_01", "Parque X")

    with pytest.raises(registry_cliente.ErrorRegistry, match="https"):
        registry_cliente.registrar("http://127.0.0.1:8443", ca, "WS_01", "Parque X", pem)
