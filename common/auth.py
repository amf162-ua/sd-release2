"""Autenticación Monitor <-> Central por reto-respuesta HMAC (CONTRATOS.md, sección 3).

El token del Registry nunca viaja: los dos lados conocen clave_auth = SHA-256(token)
(Central la tiene en la tabla credenciales, el Monitor la calcula de su token) y el
Monitor demuestra que la conoce firmando con HMAC un reto aleatorio que elige Central.
"""

import hashlib
import hmac
import secrets

from common import cripto
from common.protocolo import construir, separar


class ErrorAuth(Exception):
    """Central rechazó la autenticación. El mensaje es el motivo (WS_NO_REGISTRADA, ...)."""


def clave_auth(token):
    return hashlib.sha256(token.encode()).hexdigest()


def nuevo_reto():
    return secrets.token_hex(16)            # 128 bits: nunca se repite, no se puede reutilizar una prueba


def calcular_prueba(clave, reto):
    return hmac.new(clave.encode(), reto.encode(), hashlib.sha256).hexdigest()


def prueba_valida(clave, reto, prueba):
    return hmac.compare_digest(calcular_prueba(clave, reto), prueba)


def autenticar_monitor(canal, ws_id, token, salud, ip=None):
    """Lado del Monitor: pasos 1-4 del contrato. Devuelve la clave de sesión o lanza ErrorAuth.
    La IP es opcional y solo sirve para la auditoría de Central."""
    peticion = construir('AUTH', ws_id, ip) if ip else construir('AUTH', ws_id)
    respuesta = separar(canal.peticion(peticion))
    if respuesta[0] != 'RETO' or len(respuesta) < 2:
        raise ErrorAuth(respuesta[1] if len(respuesta) > 1 else respuesta[0])
    clave = clave_auth(token)
    respuesta = separar(canal.peticion(
        construir('PRUEBA', ws_id, calcular_prueba(clave, respuesta[1]), salud)))
    if respuesta[0] != 'OK' or len(respuesta) < 3:
        raise ErrorAuth(respuesta[1] if len(respuesta) > 1 else respuesta[0])
    try:
        return cripto.descifrar(cripto.derivar_clave(clave), respuesta[2])
    except cripto.ErrorCripto:
        raise ErrorAuth('CLAVE_SESION_ILEGIBLE')

def enviar_estado(canal, ws_id, clave_sesion, salud):
    """Lado del Monitor: ESTADO cifrado. Lanza ErrorAuth si Central lo rechaza
    o si la respuesta no está cifrada con nuestra clave."""
    cifrado = cripto.cifrar(clave_sesion, {'salud': salud})
    respuesta = separar(canal.peticion(construir('ESTADO', ws_id, cifrado)))
    if respuesta[0] != 'OK':
        raise ErrorAuth(respuesta[1] if len(respuesta) > 1 else respuesta[0])
    try:
        if len(respuesta) < 2 or cripto.descifrar(clave_sesion, respuesta[1]) != {'resultado': 'OK'}:
            raise ErrorAuth('RESPUESTA_NO_VALIDA')
    except cripto.ErrorCripto:
        raise ErrorAuth('RESPUESTA_NO_VALIDA')

def mensaje_id(ws_id, clave_sesion):
    """Respuesta al HOLA del Engine: ID#<ws_id>#<clave>, o ID#<ws_id> si aún no hay clave."""
    return construir('ID', ws_id, clave_sesion) if clave_sesion else construir('ID', ws_id)


def sincronizar_clave_engine(canal, clave_enviada, clave_actual):
    """Si la clave del Monitor ha cambiado desde la última que tiene el Engine, se la envía
    con CLAVE#<clave> (vacía = reset). Devuelve la clave que tiene ahora el Engine."""
    if clave_actual == clave_enviada:
        return clave_enviada
    respuesta = canal.peticion(construir('CLAVE', clave_actual or ''))
    if respuesta != 'OK':
        raise ErrorAuth(f'ENGINE_RECHAZA_CLAVE ({respuesta})')
    return clave_actual
