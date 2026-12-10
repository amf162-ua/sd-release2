"""Cliente HTTPS del WM_Registry con el certificado del servidor fijado."""

import json
import ssl
import time
import urllib.error
import urllib.parse
import urllib.request

from common import certificados, red

TIMEOUT = 5


class ErrorRegistry(Exception):
    """Fallo hablando con el Registry. estado = código HTTP, o None si no hubo respuesta."""

    def __init__(self, mensaje, estado=None):
        super().__init__(mensaje)
        self.estado = estado


def _contexto(ca):
    ctx = ssl.create_default_context(cafile=ca)   # confía SOLO en este certificado
    ctx.check_hostname = False                    # la IP de AWS cambia en cada sesión
    return ctx


def _peticion(metodo, url, ca, datos=None, token=None):
    # Nunca en claro: con http:// urllib ignoraría el certificado fijado y el token viajaría legible
    if not url.lower().startswith('https://'):
        raise ErrorRegistry(f"La URL del Registry debe ser https:// (recibido: {url})")
    cuerpo = json.dumps(datos).encode() if datos is not None else None
    cabeceras = {'Content-Type': 'application/json'}
    destino = urllib.parse.urlsplit(url)
    cabeceras['X-IP-Origen'] = red.mi_ip(destino.hostname, destino.port or 443)   # para la auditoría
    if token:
        cabeceras['X-Token'] = token
    req = urllib.request.Request(url, data=cuerpo, headers=cabeceras, method=metodo)
    try:
        with urllib.request.urlopen(req, context=_contexto(ca), timeout=TIMEOUT) as r:
            return json.loads(r.read().decode())
    except urllib.error.HTTPError as e:           # el servidor respondió 4xx/5xx
        try:
            mensaje = json.loads(e.read().decode()).get('error', str(e))
        except ValueError:
            mensaje = str(e)
        raise ErrorRegistry(mensaje, e.code) from e
    except (urllib.error.URLError, TimeoutError) as e:   # sin respuesta: caído, TLS, timeout
        raise ErrorRegistry(f"sin conexión: {e}") from e


def registrar(url, ca, ws_id, ubicacion, certificado_pem):
    """POST /ws. Devuelve el token (solo se entrega esta vez)."""
    datos = {'ws_id': ws_id, 'ubicacion': ubicacion, 'certificado_pem': certificado_pem}
    return _peticion('POST', f"{url}/ws", ca, datos)['token']


def renovar_token(url, ca, ws_id, certificado_pem, clave_pem):
    """POST /ws/<ws_id>/token firmado con la clave privada de la WS. Devuelve el token nuevo."""
    ts = int(time.time())
    firma = certificados.firmar(clave_pem, certificados.mensaje_renovacion(ws_id, ts))
    datos = {'certificado_pem': certificado_pem, 'ts': ts, 'firma': firma}
    return _peticion('POST', f"{url}/ws/{ws_id}/token", ca, datos)['token']


def dar_de_baja(url, ca, ws_id, token):
    """DELETE /ws/<ws_id> con X-Token."""
    _peticion('DELETE', f"{url}/ws/{ws_id}", ca, token=token)
    return True