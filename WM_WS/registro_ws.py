"""Acciones del menú del Monitor sobre el Registry, separadas del input() para poder probarlas.

Cada función devuelve el mensaje que el menú muestra al operador. No lanzan excepciones:
un fallo del Registry es algo que el operador debe leer, no un motivo para tirar el Monitor.
"""

from common import identidad, registry_cliente
from common.registry_cliente import ErrorRegistry


def _explicar(error):
    if error.estado is None:
        return f"WM_Registry no responde (¿caído, IP o certificado incorrectos?): {error}"
    return f"El Registry respondió {error.estado}: {error}"


def opcion_registrar(url, ca, carpeta, ws_id, ubicacion):
    actual = identidad.cargar(carpeta)
    if actual and actual.token:
        return f"{ws_id} ya está registrada (hay token guardado)."
    ident = identidad.crear(carpeta, ws_id, ubicacion)        # reutiliza clave y certificado si existen
    try:
        token = registry_cliente.registrar(url, ca, ws_id, ubicacion, ident.cert_pem)
    except ErrorRegistry as e:
        return _explicar(e)
    identidad.guardar_token(carpeta, token)                   # solo se entrega una vez
    return f"{ws_id} registrada correctamente en el Registry."


def opcion_renovar(url, ca, carpeta, ws_id):
    ident = identidad.cargar(carpeta)
    if not ident or not ident.token:
        return f"{ws_id} no está registrada: use primero la opción 1."
    try:
        token = registry_cliente.renovar_token(url, ca, ws_id, ident.cert_pem, ident.clave_pem)
    except ErrorRegistry as e:
        return _explicar(e)
    identidad.guardar_token(carpeta, token)
    return f"Token de {ws_id} renovado. Se usará en la próxima autenticación con CENTRAL."


def opcion_baja(url, ca, carpeta, ws_id):
    ident = identidad.cargar(carpeta)
    if not ident or not ident.token:
        return f"{ws_id} no está registrada: no hay nada que dar de baja."
    try:
        registry_cliente.dar_de_baja(url, ca, ws_id, ident.token)
    except ErrorRegistry as e:
        return _explicar(e)                                   # el token se conserva: se puede reintentar
    identidad.borrar_token(carpeta)
    return f"{ws_id} dada de baja en el Registry."


def texto_estado(carpeta, ws_id, autenticada):
    ident = identidad.cargar(carpeta)
    registrada = bool(ident and ident.token)
    return (f"{ws_id} · registrada: {'sí' if registrada else 'no'} · "
            f"autenticada en CENTRAL: {'sí' if autenticada else 'no'}")
