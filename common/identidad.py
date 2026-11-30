"""Identidad persistente de una estación: clave privada, certificado y token del Registry."""

import os
from dataclasses import dataclass

from common import certificados

CLAVE, CERT, TOKEN = "clave.pem", "cert.pem", "token"


@dataclass
class Identidad:
    clave_pem: str
    cert_pem: str
    token: str | None


def _leer(ruta):
    with open(ruta, encoding="utf-8") as f:
        return f.read()


def _escribir(ruta, texto, privado=False):
    temporal = f"{ruta}.tmp"
    with open(temporal, "w", encoding="utf-8") as f:
        f.write(texto)
    if privado:
        os.chmod(temporal, 0o600)
    os.replace(temporal, ruta)        # atómico: nunca queda un fichero a medias


def cargar(carpeta):
    """Identidad guardada en la carpeta, o None si la estación aún no tiene."""
    ruta_cert = os.path.join(carpeta, CERT)
    if not os.path.exists(ruta_cert):
        return None
    ruta_token = os.path.join(carpeta, TOKEN)
    token = _leer(ruta_token).strip() if os.path.exists(ruta_token) else None
    return Identidad(_leer(os.path.join(carpeta, CLAVE)), _leer(ruta_cert), token or None)


def crear(carpeta, ws_id, ubicacion):
    """Genera clave y certificado la primera vez. Si ya existen, los devuelve tal cual."""
    existente = cargar(carpeta)
    if existente:
        return existente
    os.makedirs(carpeta, exist_ok=True)
    clave_pem, cert_pem = certificados.generar(ws_id, ubicacion)
    _escribir(os.path.join(carpeta, CLAVE), clave_pem, privado=True)
    _escribir(os.path.join(carpeta, CERT), cert_pem)     # el certificado es público
    return Identidad(clave_pem, cert_pem, None)


def guardar_token(carpeta, token):
    _escribir(os.path.join(carpeta, TOKEN), token, privado=True)


def borrar_token(carpeta):
    ruta = os.path.join(carpeta, TOKEN)
    if os.path.exists(ruta):
        os.remove(ruta)