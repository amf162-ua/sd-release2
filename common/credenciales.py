import hashlib
import hmac
import os
import secrets
import sqlite3
import time

# Columnas que se pueden mostrar: nunca clave_auth ni clave_sesion
COLUMNAS_PUBLICAS = ('ws_id', 'ubicacion', 'huella_cert', 'activa', 'alta_ts', 'token_caduca')


class YaExiste(Exception):
    pass


def _nueva_caducidad():
    """Instante (segundos epoch) en que caduca un token emitido ahora. Por defecto, 7 días."""
    return int(time.time()) + 60 * int(os.environ.get('TOKEN_VIDA_MIN') or 7 * 24 * 60)


def _nuevo_token():
    """(token, clave_auth): el token se entrega a la estación y en la BD queda solo su SHA-256."""
    token = secrets.token_urlsafe(32)
    return token, hashlib.sha256(token.encode()).hexdigest()


def _migrar(conn):
    """BD anterior a los tokens caducables: añade la columna y da a los tokens ya emitidos
    una vida completa desde ahora."""
    columnas = [c[1] for c in conn.execute("PRAGMA table_info(credenciales)")]
    if 'token_caduca' in columnas:
        return
    try:
        conn.execute("ALTER TABLE credenciales ADD COLUMN token_caduca INTEGER NOT NULL DEFAULT 0")
        conn.execute("UPDATE credenciales SET token_caduca = ?", (_nueva_caducidad(),))
    except sqlite3.OperationalError as e:
        # Registry y CENTRAL arrancan a la vez: si el otro proceso ya la ha añadido, nada que hacer
        if 'duplicate column' not in str(e):
            raise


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
        alta_ts      TEXT NOT NULL,
        token_caduca INTEGER NOT NULL DEFAULT 0
        )
    """)
    _migrar(conn)
    conn.commit()
    return conn

def crear(conn, ws_id, ubicacion, huella_cert):
    """Da de alta una estación y devuelve el token. El token solo existe aquí: en la BD se guarda su hash.
    Si la estación existía pero estaba dada de baja (activa=0), permite volver a registrarla con un nuevo token."""
    token, clave_auth = _nuevo_token()
    caduca = _nueva_caducidad()
    alta_ts = time.strftime('%Y-%m-%d %H:%M:%S')
    fila = conn.execute("SELECT activa FROM credenciales WHERE ws_id = ?", (ws_id,)).fetchone()
    if fila is not None:
        if fila[0] == 1:
            raise YaExiste(ws_id)
        conn.execute(
            "UPDATE credenciales SET ubicacion = ?, huella_cert = ?, clave_auth = ?, "
            "clave_sesion = NULL, activa = 1, alta_ts = ?, token_caduca = ? WHERE ws_id = ?",
            (ubicacion, huella_cert, clave_auth, alta_ts, caduca, ws_id),
        )
        conn.commit()
        return token

    conn.execute(
        "INSERT INTO credenciales (ws_id, ubicacion, huella_cert, clave_auth, alta_ts, token_caduca) "
        "VALUES (?, ?, ?, ?, ?, ?)",
        (ws_id, ubicacion, huella_cert, clave_auth, alta_ts, caduca),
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
    """True si el token corresponde a esa estación, no ha caducado y la estación está activa."""
    hash_recibido = hashlib.sha256(token.encode()).hexdigest()
    fila = conn.execute(
        "SELECT clave_auth, activa, token_caduca FROM credenciales WHERE ws_id = ?", (ws_id,)
    ).fetchone()
    if fila is None:
        return False
    clave_auth, activa, caduca = fila
    # compare_digest tarda lo mismo acierte o falle: evita adivinar el secreto midiendo tiempos
    return hmac.compare_digest(hash_recibido, clave_auth) and activa == 1 and time.time() < caduca


def token_caducado(conn, ws_id):
    fila = conn.execute("SELECT token_caduca FROM credenciales WHERE ws_id = ?", (ws_id,)).fetchone()
    return fila is None or time.time() >= fila[0]


def renovar_token(conn, ws_id):
    """Sustituye el token de una estación activa por uno nuevo y lo devuelve (None si no existe
    o está de baja). El anterior deja de valer. No toca clave_sesion: la sesión abierta sigue."""
    token, clave_auth = _nuevo_token()
    cur = conn.execute(
        "UPDATE credenciales SET clave_auth = ?, token_caduca = ? WHERE ws_id = ? AND activa = 1",
        (clave_auth, _nueva_caducidad(), ws_id),
    )
    conn.commit()
    return token if cur.rowcount else None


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
