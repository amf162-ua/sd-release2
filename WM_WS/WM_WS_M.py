"""
WM_WS_M - Monitor de la estación de riego.

Uso:  python WM_WS_M.py <puerto_engine> <ip_central> <puerto_central> <ws_id> [<ubicación>]
                         [--registry URL] [--ca RUTA] [--identidad CARPETA]

  - Release 2: la estación se da de alta en WM_Registry (HTTPS, certificado fijado) desde
    el menú del Monitor. La clave, el certificado y el token se guardan en --identidad.
    Sin token no intenta autenticarse en CENTRAL.
  - Se autentica en CENTRAL por reto-respuesta HMAC (AUTH / RETO / PRUEBA) sin enviar el token
    y recibe cifrada la clave de sesión.
  - Ofrece un servidor de sockets al Engine; al conectarse le asigna el ID con ID#<ws_id>
    y después le envía SALUD cada segundo. Si el Engine responde KO o no responde,
    la estación tiene una avería (fuga) y se notifica a CENTRAL con ESTADO#<ws_id>#KO.
  - A CENTRAL le envía ESTADO#<ws_id>#<OK|KO> en cuanto cambia la salud y, además,
    cada 2 segundos como latido para que CENTRAL sepa que la estación sigue viva.
"""

import argparse
import os
import socket
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from common import estados as E                                         # noqa: E402
from common import auth, identidad, red                                 # noqa: E402
from common.protocolo import CanalTramas, ErrorProtocolo, construir, separar  # noqa: E402
from WM_WS import registro_ws                                           # noqa: E402

INTERVALO_SALUD = 1      # s entre comprobaciones al Engine
TIMEOUT_ENGINE = 3       # s sin respuesta del Engine -> avería
INTERVALO_LATIDO = 2     # s entre latidos a CENTRAL


def log(texto):
    print(f"{time.strftime('%H:%M:%S')} {texto}", flush=True)


class Monitor:
    def __init__(self, puerto_engine, ip_central, puerto_central, ws_id, ubicacion,
                 url_registry, ca_registry, carpeta_identidad):
        self.puerto_engine = puerto_engine
        self.central = (ip_central, puerto_central)
        self.ws_id = ws_id
        self.ubicacion = ubicacion
        self.url_registry = url_registry
        self.ca_registry = ca_registry
        self.carpeta = carpeta_identidad
        self.autenticada = False
        self.clave_sesion = None      # la entrega Central al autenticarse
        self.esperar_reautenticar = False   # tras un reset: no autenticarse hasta que lo pida el operador
        # Mientras no haya un Engine conectado y respondiendo OK la estación no es segura
        self.salud = E.SALUD_KO
        self.cambio_salud = threading.Event()

    def _set_salud(self, salud, motivo):
        if salud != self.salud:
            self.salud = salud
            log(f"[MONITOR {self.ws_id}] Salud -> {salud} ({motivo})")
            self.cambio_salud.set()

    # -- Conexión con CENTRAL ---------------------------------------------------
    def bucle_central(self):
        while True:
            canal = None
            if self.esperar_reautenticar:
                time.sleep(1)
                continue
            ident = identidad.cargar(self.carpeta)
            if not ident or not ident.token:
                if not getattr(self, '_aviso_sin_token', False):
                    log(f"[MONITOR {self.ws_id}] No registrada en el Registry: use la opción 1 del menú")
                    self._aviso_sin_token = True
                time.sleep(3)
                continue
            self._aviso_sin_token = False
            try:
                log(f"[MONITOR {self.ws_id}] Conectando a CENTRAL {self.central[0]}:{self.central[1]}...")
                canal = CanalTramas(socket.create_connection(self.central, timeout=5), timeout=5)
                canal.saludar()

                try:
                    self.clave_sesion = auth.autenticar_monitor(canal, self.ws_id, ident.token, self.salud,
                                                                ip=red.mi_ip(*self.central))
                except auth.ErrorAuth as e:
                    log(f"[MONITOR {self.ws_id}] CENTRAL rechazó la autenticación: {e}")
                    if str(e) == 'TOKEN_CADUCADO':
                        log(f"[MONITOR {self.ws_id}] El token ha caducado: use la opción 5 del menú")
                    canal.despedir()
                    time.sleep(5)
                    continue
                log(f"[MONITOR {self.ws_id}] Autenticado en CENTRAL")
                self.autenticada = True

                while True:
                    self.cambio_salud.wait(INTERVALO_LATIDO)
                    self.cambio_salud.clear()
                    auth.enviar_estado(canal, self.ws_id, self.clave_sesion, self.salud)
            except (ErrorProtocolo, OSError, auth.ErrorAuth) as e:
                self.autenticada = False
                if isinstance(e, auth.ErrorAuth) and str(e) == 'REAUTENTICAR':
                    self.clave_sesion = None
                    self.esperar_reautenticar = True
                    log(f"[MONITOR {self.ws_id}] CENTRAL ha revocado las claves. Use la opción 4 del menú")
                else:
                    log(f"[MONITOR {self.ws_id}] Imposible conectar con WM_Central ({e}). Reintento en 3s...")
                if canal:
                    canal.cerrar()
                time.sleep(3)

    # -- Servidor para el Engine ------------------------------------------------
    def bucle_engine(self):
        servidor = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        servidor.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        servidor.bind(('0.0.0.0', self.puerto_engine))
        servidor.listen(1)
        log(f"[MONITOR {self.ws_id}] Esperando al Engine en el puerto {self.puerto_engine}...")
        while True:
            conn, addr = servidor.accept()
            log(f"[MONITOR {self.ws_id}] Engine conectado desde {addr[0]}")
            canal = CanalTramas(conn, timeout=TIMEOUT_ENGINE)
            try:
                canal.esperar_saludo()
                # El Engine no conoce su ID: se lo asignamos nosotros
                canal.recibir()                       # HOLA del Engine
                clave_engine = self.clave_sesion
                canal.enviar(auth.mensaje_id(self.ws_id, clave_engine))
                while True:
                    clave_engine = auth.sincronizar_clave_engine(canal, clave_engine, self.clave_sesion)
                    self._set_salud(self._comprobar(canal), 'respuesta del Engine')
                    time.sleep(INTERVALO_SALUD)
            except socket.timeout:
                log(f"[MONITOR {self.ws_id}] El Engine no responde")
            except (ErrorProtocolo, OSError, auth.ErrorAuth) as e:
                log(f"[MONITOR {self.ws_id}] Conexión con el Engine perdida ({e})")
            finally:
                canal.cerrar()
                self._set_salud(E.SALUD_KO, 'Engine sin respuesta')

    @staticmethod
    def _comprobar(canal):
        """Envía SALUD y devuelve la respuesta del Engine (OK / KO)."""
        respuesta = canal.peticion('SALUD')
        return respuesta if respuesta in (E.SALUD_OK, E.SALUD_KO) else E.SALUD_KO

    # -- Menú del operador --------------------------------------------------------
    MENU = ("\n=== MENÚ {ws} ===\n"
            "  1) Registrar en el Registry\n"
            "  2) Dar de baja en el Registry\n"
            "  3) Ver estado\n"
            "  4) Reautenticar en CENTRAL \n"
            "  5) Renovar el token del Registry\n"
            "Opción: ")

    def bucle_menu(self):
        if not self.url_registry or not self.ca_registry:
            log(f"[MONITOR {self.ws_id}] Sin --registry/--ca: menú del Registry desactivado")
            return
        while True:
            try:
                opcion = input(self.MENU.format(ws=self.ws_id)).strip()
            except EOFError:        # sin terminal (docker sin -it): el Monitor sigue sin menú
                log(f"[MONITOR {self.ws_id}] Sin entrada estándar: menú desactivado")
                return
            if opcion == '1':
                print(registro_ws.opcion_registrar(self.url_registry, self.ca_registry,
                                                   self.carpeta, self.ws_id, self.ubicacion))
            elif opcion == '2':
                print(registro_ws.opcion_baja(self.url_registry, self.ca_registry,
                                              self.carpeta, self.ws_id))
            elif opcion == '3':
                print(registro_ws.texto_estado(self.carpeta, self.ws_id, self.autenticada))
            elif opcion == '4':
                if self.esperar_reautenticar:
                    self.esperar_reautenticar = False
                    print("Reautenticando en CENTRAL...")
                else:
                    print("No hace falta: CENTRAL no ha revocado las claves")
            elif opcion == '5':
                print(registro_ws.opcion_renovar(self.url_registry, self.ca_registry,
                                                 self.carpeta, self.ws_id))
            elif opcion:
                print("Opción no válida")

    def iniciar(self):
        log(f"[MONITOR {self.ws_id}] Estación '{self.ubicacion}'")
        threading.Thread(target=self.bucle_central, daemon=True).start()
        threading.Thread(target=self.bucle_engine, daemon=True).start()
        self.bucle_menu()
        threading.Event().wait()    # sin menú (o al salir de él) el Monitor sigue vivo


def main():
    p = argparse.ArgumentParser(prog='WM_WS_M', description='Monitor de la estación de riego')
    p.add_argument('puerto_engine', type=int)
    p.add_argument('ip_central')
    p.add_argument('puerto_central', type=int)
    p.add_argument('ws_id')
    p.add_argument('ubicacion', nargs='*', help='Ubicación (puede llevar espacios)')
    p.add_argument('--registry', default=os.environ.get('REGISTRY_URL'),
                   help='URL del WM_Registry, p. ej. https://IP:8443 (o REGISTRY_URL)')
    p.add_argument('--ca', default=os.environ.get('CA_REGISTRY'),
                   help='Certificado fijado del Registry (o CA_REGISTRY)')
    p.add_argument('--identidad', help='Carpeta de clave, certificado y token (def.: identidad/<ws_id>)')
    a = p.parse_args()
    carpeta = a.identidad or os.path.join('identidad', a.ws_id)
    ubicacion = ' '.join(a.ubicacion) or 'Sin ubicación'
    Monitor(a.puerto_engine, a.ip_central, a.puerto_central, a.ws_id, ubicacion,
            a.registry, a.ca, carpeta).iniciar()


if __name__ == '__main__':
    try:
        main()
    except KeyboardInterrupt:
        print('\n[MONITOR] Apagado.')
