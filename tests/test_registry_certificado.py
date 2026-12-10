import os
import stat

import pytest
from cryptography import x509

from WM_Registry import registry
from WM_Registry.generar_certificado import generar


def test_generar_crea_clave_privada_y_certificado(tmp_path):
    pem, key = tmp_path / "certs" / "registry.pem", tmp_path / "certs" / "registry.key"

    generar(str(pem), str(key))

    cert = x509.load_pem_x509_certificate(pem.read_bytes())
    assert cert.subject.rfc4514_string() == "CN=WM_Registry"
    assert b"PRIVATE KEY" in key.read_bytes()


@pytest.mark.skipif(os.name == "nt", reason="chmod no aplica en Windows")
def test_la_clave_privada_solo_la_lee_el_propietario(tmp_path):
    pem, key = tmp_path / "registry.pem", tmp_path / "registry.key"
    generar(str(pem), str(key))
    assert stat.S_IMODE(os.stat(key).st_mode) == 0o600


def test_en_la_nube_se_genera_el_par_la_primera_vez_y_se_reutiliza(tmp_path):
    pem, key = str(tmp_path / "registry.pem"), str(tmp_path / "registry.key")

    primero = registry.preparar_certificado(pem, key, autogenerar=True)
    segundo = registry.preparar_certificado(pem, key, autogenerar=True)

    assert "BEGIN CERTIFICATE" in primero
    assert segundo == primero          # no se regenera: el PC de las WS ya tiene este certificado


def test_en_local_sin_certificado_no_arranca(tmp_path):
    with pytest.raises(SystemExit):
        registry.preparar_certificado(str(tmp_path / "a.pem"), str(tmp_path / "a.key"), autogenerar=False)
