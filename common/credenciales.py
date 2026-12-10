import hashlib
import hmac
import os
import secrets
import sqlite3
import time

# Columnas que se pueden mostrar: nunca clave_auth ni clave_sesion
COLUMNAS_PUBLICAS = ('ws_id', 'ubicacion', 'huella_cert', 'activa', 'alta_ts')


class YaExiste(Exception):
    pass

def abrir(ruta):
    carpeta = os.path.dirname(ruta)
    if carpeta:
        os.makedirs(carpeta, exist_ok=True)
    conn = sqlite3.connect(ruta)
    # 1. activar WAL y busy_timeout
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=5000")
    # 2. crear la tabla credenciales si no existe
    conn.execute("""
    CREATE TABLE IF NOT EXISTS credenciales (
        ws_id        TEXT PRIMARY KEY,
        ubicacion    TEXT NOT NULL,
        huella_cert  TEXT NOT NULL,
        clave_auth   TEXT NOT NULL,
        clave_sesion TEXT,
        activa       INTEGER NOT NULL DEFAULT 1,
        alta_ts      TEXT NOT NULL
        )
    """)
    conn.commit()
    return conn

def crear(conn, ws_id, ubicacion, huella_cert):
    """Da de alta una estación y devuelve el token. El token solo existe aquí: en la BD se guarda su hash.
    Si la estación existía pero estaba dada de baja (activa=0), permite volver a registrarla con un nuevo token."""
    token = secrets.token_urlsafe(32)
    clave_auth = hashlib.sha256(token.encode()).hexdigest()
    alta_ts = time.strftime('%Y-%m-%d %H:%M:%S')
    fila = conn.execute("SELECT activa FROM credenciales WHERE ws_id = ?", (ws_id,)).fetchone()
    if fila is not None:
        if fila[0] == 1:
            raise YaExiste(ws_id)
        conn.execute(
            "UPDATE credenciales SET ubicacion = ?, huella_cert = ?, clave_auth = ?, "
            "clave_sesion = NULL, activa = 1, alta_ts = ? WHERE ws_id = ?",
            (ubicacion, huella_cert, clave_auth, alta_ts, ws_id),
        )
        conn.commit()
        return token

    conn.execute(
        "INSERT INTO credenciales (ws_id, ubicacion, huella_cert, clave_auth, alta_ts) "
        "VALUES (?, ?, ?, ?, ?)",
        (ws_id, ubicacion, huella_cert, clave_auth, alta_ts),
    )
    conn.commit()
    return token


def obtener(conn, ws_id):
    """Datos públicos de una estación (nunca los secretos) o None si no existe."""
    fila = conn.execute(
        f"SELECT {', '.join(COLUMNAS_PUBLICAS)} FROM credenciales WHERE ws_id = ?",
        (ws_id,),
    ).fetchone()
    if fila is None:
        return None
    return dict(zip(COLUMNAS_PUBLICAS, fila))


def listar(conn):
    """Todas las estaciones, solo con datos públicos, ordenadas por ws_id."""
    filas = conn.execute(
        f"SELECT {', '.join(COLUMNAS_PUBLICAS)} FROM credenciales ORDER BY ws_id"
    ).fetchall()
    return [dict(zip(COLUMNAS_PUBLICAS, f)) for f in filas]


def dar_de_baja(conn, ws_id):
    """Marca la estación como no activa. True si existía, False si no."""
    cursor = conn.execute("UPDATE credenciales SET activa = 0 WHERE ws_id = ?", (ws_id,))
    conn.commit()
    return cursor.rowcount > 0


def actualizar_ubicacion(conn, ws_id, ubicacion):
    """Cambia la ubicación de una estación. True si existía, False si no."""
    cursor = conn.execute(
        "UPDATE credenciales SET ubicacion = ? WHERE ws_id = ?", (ubicacion, ws_id)
    )
    conn.commit()
    return cursor.rowcount > 0


def verificar_token(conn, ws_id, token):
    """True si el token corresponde a esa estación y la estación está activa."""
    hash_recibido = hashlib.sha256(token.encode()).hexdigest()
    fila = conn.execute(
        "SELECT clave_auth, activa FROM credenciales WHERE ws_id = ?", (ws_id,)
    ).fetchone()
    if fila is None:
        return False
    clave_auth, activa = fila
    # compare_digest tarda lo mismo acierte o falle: evita adivinar el secreto midiendo tiempos
    return hmac.compare_digest(hash_recibido, clave_auth) and activa == 1


def datos_auth(conn, ws_id):
    """(clave_auth, ubicacion) de una estación activa, o None si no existe o está de baja."""
    fila = conn.execute(
        "SELECT clave_auth, ubicacion FROM credenciales WHERE ws_id = ? AND activa = 1", (ws_id,)
    ).fetchone()
    return tuple(fila) if fila else None


def guardar_clave_sesion(conn, ws_id, clave_sesion):
    """Guarda (o borra, con None) la clave de sesión. True si la estación existe."""
    cur = conn.execute("UPDATE credenciales SET clave_sesion = ? WHERE ws_id = ?", (clave_sesion, ws_id))
    conn.commit()
    return cur.rowcount > 0


def obtener_clave_sesion(conn, ws_id):
    fila = conn.execute("SELECT clave_sesion FROM credenciales WHERE ws_id = ?", (ws_id,)).fetchone()
    return fila[0] if fila else None
