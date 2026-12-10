"""IP con la que una estación o un operario aparece en la auditoría de CENTRAL.

CENTRAL no puede deducirla de la conexión: en Railway solo ve la de su proxy TCP, y dentro de un
contenedor la IP propia es la de la red de Docker. Por eso la declara cada PC con IP_PC (.env).
Es un dato informativo: nunca se usa para autenticar.
"""

import ipaddress
import os
import socket


def mi_ip(host, puerto):
    """IP_PC si está definida; si no, la IP local con la que se sale hacia host:puerto."""
    ip = os.getenv('IP_PC', '').strip()
    if ip:
        return ip
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.connect((host, int(puerto)))      # UDP: no envía nada, solo elige la interfaz
            return s.getsockname()[0]
    except OSError:
        return '127.0.0.1'


def ip_valida(texto, por_defecto):
    """La IP declarada si tiene formato de IP; si falta o no lo tiene, la de la conexión."""
    try:
        return str(ipaddress.ip_address((texto or '').strip()))
    except ValueError:
        return por_defecto
