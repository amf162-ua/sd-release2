"""Fixtures compartidos: un WM_Registry real sirviendo por HTTPS en un hilo."""

import datetime
import ssl
import threading

import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import NameOID
from werkzeug.serving import make_server

from WM_Registry import registry


def _cert_servidor(carpeta):
    clave = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    nombre = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "test")])
    ahora = datetime.datetime.now(datetime.timezone.utc)
    cert = (x509.CertificateBuilder().subject_name(nombre).issuer_name(nombre)
            .public_key(clave.public_key()).serial_number(x509.random_serial_number())
            .not_valid_before(ahora).not_valid_after(ahora + datetime.timedelta(days=1))
            .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
            .sign(clave, hashes.SHA256()))
    ruta_cert, ruta_clave = carpeta / "srv.pem", carpeta / "srv.key"
    ruta_cert.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    ruta_clave.write_bytes(clave.private_bytes(serialization.Encoding.PEM,
                           serialization.PrivateFormat.PKCS8, serialization.NoEncryption()))
    return str(ruta_cert), str(ruta_clave)


@pytest.fixture
def servidor(tmp_path):
    registry.app.config['DB_PATH'] = str(tmp_path / "bd.db")
    cert, clave = _cert_servidor(tmp_path)
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain(cert, clave)
    srv = make_server("127.0.0.1", 0, registry.app, ssl_context=ctx)   # puerto 0 = uno libre
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    yield f"https://127.0.0.1:{srv.server_port}", cert
    srv.shutdown()


@pytest.fixture
def cert_servidor():
    """Permite a un test fabricar otro certificado (p. ej. uno que NO es el fijado)."""
    return _cert_servidor

@pytest.fixture(autouse=True)
def auditoria_temporal(tmp_path, monkeypatch):
    """Ningún test escribe en el auditoria.jsonl real."""
    from common import auditoria
    monkeypatch.setattr(auditoria, "AUDITORIA_PATH", str(tmp_path / "auditoria.jsonl"))
