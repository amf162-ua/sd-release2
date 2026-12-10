import os
import socket
import sys
import threading
import time

import pytest

from common import auth, credenciales, cripto
from common.protocolo import CanalTramas

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "WM_Central"))
from database import BaseDatos  # noqa: E402
from WM_Central import Central  # noqa: E402


# --- Funciones puras ---------------------------------------------------------

def test_prueba_correcta_se_acepta():
    clave = auth.clave_auth("mi-token")
    reto = auth.nuevo_reto()
    assert auth.prueba_valida(clave, reto, auth.calcular_prueba(clave, reto))


def test_prueba_con_otro_token_se_rechaza():
    reto = auth.nuevo_reto()
    prueba = auth.calcular_prueba(auth.clave_auth("token-falso"), reto)
    assert not auth.prueba_valida(auth.clave_auth("mi-token"), reto, prueba)


def test_una_prueba_no_sirve_para_otro_reto():
    clave = auth.clave_auth("mi-token")
    prueba_vieja = auth.calcular_prueba(clave, auth.nuevo_reto())
    assert not auth.prueba_valida(clave, auth.nuevo_reto(), prueba_vieja)   # repetición capturada


def test_la_clave_auth_coincide_con_la_del_registry(tmp_path):
    conn = credenciales.abrir(str(tmp_path / "bd.db"))
    token = credenciales.crear(conn, "WS_77", "Parque X", "huella")
    assert credenciales.datos_auth(conn, "WS_77")[0] == auth.clave_auth(token)


# --- Central de punta a punta por sockets ------------------------------------
# WS_77 y no WS_01: la BD de Central trae WS_01 y WS_02 de ejemplo.

@pytest.fixture
def central(tmp_path, monkeypatch):
    from common import auditoria
    monkeypatch.setattr(auditoria, "AUDITORIA_PATH", str(tmp_path / "auditoria.jsonl"))
    bd = BaseDatos(str(tmp_path / "bd.db"))
    c = Central(puerto_sockets=0, servidor_kafka="localhost:9092", bd=bd)
    c.productor = None
    return c


def _registrar(central, ws_id="WS_77"):
    conn = credenciales.abrir(central.bd.ruta)
    token = credenciales.crear(conn, ws_id, "Parque X", "huella")
    conn.close()
    return token


def _conectar(central):
    """Un Monitor falso unido a Central por un par de sockets locales."""
    lado_central, lado_monitor = socket.socketpair()
    threading.Thread(target=central.atender_monitor, args=(lado_central, ("127.0.0.1", 0)),
                     daemon=True).start()
    canal = CanalTramas(lado_monitor, timeout=3)
    canal.saludar()
    return canal


def test_ws_registrada_se_autentica_y_recibe_la_clave_de_sesion(central):
    token = _registrar(central)
    canal = _conectar(central)

    clave_sesion = auth.autenticar_monitor(canal, "WS_77", token, "OK")

    ws = central.estaciones["WS_77"]           # Central la crea al autenticarse
    assert clave_sesion == ws.clave_sesion
    assert cripto.descifrar(clave_sesion, cripto.cifrar(clave_sesion, "hola")) == "hola"  # es Fernet
    assert ws.conectada and ws.registrada
    assert ws.a_dict()["token_activo"] is True
    conn = credenciales.abrir(central.bd.ruta)
    assert credenciales.obtener_clave_sesion(conn, "WS_77") == clave_sesion
    conn.close()


def test_ws_no_registrada_se_rechaza(central):
    canal = _conectar(central)
    with pytest.raises(auth.ErrorAuth, match="WS_NO_REGISTRADA"):
        auth.autenticar_monitor(canal, "WS_77", "cualquiera", "OK")
    assert "WS_77" not in central.estaciones


def test_token_incorrecto_se_rechaza(central):
    _registrar(central)
    canal = _conectar(central)
    with pytest.raises(auth.ErrorAuth, match="CREDENCIAL_INVALIDA"):
        auth.autenticar_monitor(canal, "WS_77", "token-falso", "OK")
    assert "WS_77" not in central.estaciones


def test_ws_dada_de_baja_se_rechaza(central):
    token = _registrar(central)
    conn = credenciales.abrir(central.bd.ruta)
    credenciales.dar_de_baja(conn, "WS_77")
    conn.close()
    canal = _conectar(central)
    with pytest.raises(auth.ErrorAuth, match="WS_NO_REGISTRADA"):
        auth.autenticar_monitor(canal, "WS_77", token, "OK")


def test_segunda_conexion_con_el_mismo_id_se_rechaza(central):
    token = _registrar(central)
    primera = _conectar(central)                 # se guarda: si se libera, el socket se cierra
    auth.autenticar_monitor(primera, "WS_77", token, "OK")
    with pytest.raises(auth.ErrorAuth, match="ID_YA_CONECTADO"):
        auth.autenticar_monitor(_conectar(central), "WS_77", token, "OK")


def test_prueba_sin_reto_previo_se_rechaza(central):
    _registrar(central)
    canal = _conectar(central)
    assert canal.peticion("PRUEBA#WS_77#abcdef#OK").startswith("KO#AUTH_NO_VALIDO")

# --- ESTADO cifrado ------------------------------------------------------------

def test_estado_cifrado_con_la_clave_de_sesion_se_acepta(central):
    token = _registrar(central)
    canal = _conectar(central)
    clave = auth.autenticar_monitor(canal, "WS_77", token, "OK")

    respuesta = canal.peticion(f"ESTADO#WS_77#{cripto.cifrar(clave, {'salud': 'KO'})}")

    codigo, sobre = respuesta.split("#", 1)
    assert codigo == "OK"
    assert cripto.descifrar(clave, sobre) == {"resultado": "OK"}   # respuesta cifrada
    assert central.estaciones["WS_77"].salud == "KO"               # Central entendió el contenido


def test_estado_en_claro_se_rechaza(central):
    token = _registrar(central)
    canal = _conectar(central)
    auth.autenticar_monitor(canal, "WS_77", token, "OK")

    respuesta = canal.peticion("ESTADO#WS_77#KO")                  # formato antiguo de la R1

    assert respuesta == "KO#MENSAJE_NO_VALIDO"
    assert central.estaciones["WS_77"].salud == "OK"               # no se ha tocado nada


def test_estado_cifrado_con_otra_clave_se_rechaza(central):
    token = _registrar(central)
    canal = _conectar(central)
    auth.autenticar_monitor(canal, "WS_77", token, "OK")

    falso = cripto.cifrar(cripto.generar_clave(), {'salud': 'KO'})
    assert canal.peticion(f"ESTADO#WS_77#{falso}") == "KO#MENSAJE_NO_VALIDO"
    assert central.estaciones["WS_77"].salud == "OK"


def test_sin_clave_de_sesion_pide_reautenticar(central):
    token = _registrar(central)
    canal = _conectar(central)
    clave = auth.autenticar_monitor(canal, "WS_77", token, "OK")
    central.estaciones["WS_77"].clave_sesion = None                # simula un reset de claves

    respuesta = canal.peticion(f"ESTADO#WS_77#{cripto.cifrar(clave, {'salud': 'OK'})}")

    assert respuesta == "KO#REAUTENTICAR"

    # --- ESTADO desde el lado del Monitor --------------------------------------------

class _CanalFalso:
    """Hace de Central: responde siempre lo mismo y guarda lo que se le envía."""
    def __init__(self, respuesta):
        self.respuesta = respuesta
        self.enviado = None

    def peticion(self, mensaje):
        self.enviado = mensaje
        return self.respuesta


def test_enviar_estado_contra_central_real(central):
    token = _registrar(central)
    canal = _conectar(central)
    clave = auth.autenticar_monitor(canal, "WS_77", token, "OK")

    auth.enviar_estado(canal, "WS_77", clave, "KO")         # no lanza nada

    assert central.estaciones["WS_77"].salud == "KO"


def test_enviar_estado_no_manda_la_salud_en_claro():
    clave = cripto.generar_clave()
    canal = _CanalFalso("OK#" + cripto.cifrar(clave, {"resultado": "OK"}))

    auth.enviar_estado(canal, "WS_77", clave, "KO")

    codigo, ws_id, cifrado = canal.enviado.split("#", 2)
    assert (codigo, ws_id) == ("ESTADO", "WS_77")
    assert cripto.descifrar(clave, cifrado) == {"salud": "KO"}


def test_respuesta_de_un_impostor_se_detecta():
    clave = cripto.generar_clave()
    otra = cripto.generar_clave()
    canal = _CanalFalso("OK#" + cripto.cifrar(otra, {"resultado": "OK"}))

    with pytest.raises(auth.ErrorAuth, match="RESPUESTA_NO_VALIDA"):
        auth.enviar_estado(canal, "WS_77", clave, "OK")


def test_central_pide_reautenticar():
    canal = _CanalFalso("KO#REAUTENTICAR")

    with pytest.raises(auth.ErrorAuth, match="REAUTENTICAR"):
        auth.enviar_estado(canal, "WS_77", cripto.generar_clave(), "OK")

# --- Clave para el Engine ---------------------------------------------------------

def test_id_con_y_sin_clave():
    assert auth.mensaje_id("WS_77", "k") == "ID#WS_77#k"
    assert auth.mensaje_id("WS_77", None) == "ID#WS_77"


def test_misma_clave_no_se_reenvia():
    canal = _CanalFalso("OK")
    assert auth.sincronizar_clave_engine(canal, "k1", "k1") == "k1"
    assert canal.enviado is None                         # no ha habido tráfico


def test_clave_nueva_se_envia():
    canal = _CanalFalso("OK")
    assert auth.sincronizar_clave_engine(canal, None, "k2") == "k2"
    assert canal.enviado == "CLAVE#k2"


def test_reset_envia_clave_vacia():
    canal = _CanalFalso("OK")
    assert auth.sincronizar_clave_engine(canal, "k1", None) is None
    assert canal.enviado == "CLAVE#"


def test_engine_que_no_acepta_la_clave():
    with pytest.raises(auth.ErrorAuth, match="ENGINE_RECHAZA_CLAVE"):
        auth.sincronizar_clave_engine(_CanalFalso("KO"), None, "k2")

# --- Reset de claves -----------------------------------------------------------

def test_reset_borra_la_clave_en_memoria_y_en_bd(central):
    token = _registrar(central)
    canal = _conectar(central)
    auth.autenticar_monitor(canal, "WS_77", token, "OK")

    ok, _ = central.revocar_claves("WS_77", "127.0.0.1")

    assert ok is True
    assert central.estaciones["WS_77"].clave_sesion is None
    assert central.estaciones["WS_77"].a_dict()["token_activo"] is False
    conn = credenciales.abrir(central.bd.ruta)
    assert credenciales.obtener_clave_sesion(conn, "WS_77") is None
    conn.close()


def test_tras_el_reset_el_monitor_debe_reautenticarse(central):
    token = _registrar(central)
    canal = _conectar(central)
    clave = auth.autenticar_monitor(canal, "WS_77", token, "OK")

    central.revocar_claves("WS_77", "127.0.0.1")

    with pytest.raises(auth.ErrorAuth, match="REAUTENTICAR"):
        auth.enviar_estado(canal, "WS_77", clave, "OK")


def test_reautenticarse_da_una_clave_nueva(central):
    token = _registrar(central)
    canal = _conectar(central)
    vieja = auth.autenticar_monitor(canal, "WS_77", token, "OK")
    central.revocar_claves("WS_77", "127.0.0.1")
    canal.cerrar()                                   # el Monitor corta, como hará de verdad
    time.sleep(0.1)                                  # Central procesa la desconexión

    nueva = auth.autenticar_monitor(_conectar(central), "WS_77", token, "OK")

    assert nueva != vieja                            # la clave antigua ya no sirve


def test_tras_el_reset_queda_fuera_de_servicio_hasta_reautenticarse(central):
    token = _registrar(central)
    canal = _conectar(central)
    auth.autenticar_monitor(canal, "WS_77", token, "OK")
    ws = central.estaciones["WS_77"]

    central.revocar_claves("WS_77", "127.0.0.1")
    assert ws.estado == "FUERA_SERVICIO"
    canal.cerrar()                                   # el Monitor se desconecta: sigue igual
    time.sleep(0.1)
    assert not ws.conectada and ws.estado == "FUERA_SERVICIO"

    auth.autenticar_monitor(_conectar(central), "WS_77", token, "OK")
    assert ws.estado == "DISPONIBLE"


def test_reset_de_una_estacion_que_no_existe(central):
    ok, _ = central.revocar_claves("WS_99", "127.0.0.1")
    assert ok is False


def test_reset_queda_en_auditoria(central):
    from common import auditoria
    token = _registrar(central)
    auth.autenticar_monitor(_conectar(central), "WS_77", token, "OK")

    central.revocar_claves("WS_77", "10.0.0.5")

    ultimo = auditoria.leer_ultimos(1)[0]
    assert ultimo["accion"] == "CLAVES_RESET"
    assert ultimo["ip"] == "10.0.0.5"

def test_la_baja_en_el_registry_se_refleja_en_central(central):
    token = _registrar(central)
    auth.autenticar_monitor(_conectar(central), "WS_77", token, "OK")
    ws = central.estaciones["WS_77"]
    assert ws.registrada

    conn = credenciales.abrir(central.bd.ruta)
    credenciales.dar_de_baja(conn, "WS_77")
    conn.close()
    central._sincronizar_registro()

    assert ws.a_dict()["registrada"] is False
