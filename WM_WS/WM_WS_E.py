"""
WM_WS_E - Engine de la estación de riego (caudalímetro + electroválvula).

Uso:  python WM_WS_E.py <ip_broker> <puerto_broker> <ip_monitor> <puerto_monitor>

  - Se conecta a su Monitor por sockets. El Monitor le asigna el ID de la estación
    y le pregunta su salud cada segundo (responde OK o KO).
  - Por Kafka recibe las órdenes de CENTRAL (REGAR, PARAR, BLOQUEAR, ACTIVAR) y
    publica eventos de riego y la telemetría (caudal y volumen) cada segundo.
  - Menú en consola para regar manualmente, parar el riego y simular una fuga (KO).
  - Si el Monitor se cae, la estación pasa a AVERIADA y no admite más riegos ni manualmente.
"""

import json
import os
import random
import socket
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from common import estados as E                                         # noqa: E402
from common import kafka_utils as K                                     # noqa: E402
from common.protocolo import CanalTramas, ErrorProtocolo, STX, construir, separar  # noqa: E402
from common.cripto import ErrorCripto, generar_clave

CAUDAL_NOMINAL = 15.0    # L/min
# Carpeta donde se guarda el riego en curso, para no perderlo si el Engine se cae
DIR_DATOS = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'datos')

MENU = """
  r <seg>  Solicitar riego manual en esta estación (p.ej. 'r 10')
  p        Parar el riego en curso
  k        Simular avería / fuga (el Engine responde KO al Monitor)
  o        Avería resuelta (vuelve a responder OK)
  c        Simular cambio de clave simétrica / restaurar clave original
  e        Ver estado de la estación
  (Enter)  Mostrar este menú
"""


def log(texto):
    print(f"{time.strftime('%H:%M:%S')} {texto}", flush=True)


class Engine:
    def __init__(self, servidor_kafka, ip_monitor, puerto_monitor):
        self.servidor_kafka = servidor_kafka
        self.monitor = (ip_monitor, puerto_monitor)
        self.ws_id = None
        self.lock = threading.Lock()
        self.salud = E.SALUD_OK
        self.bloqueada = False
        self.monitor_conectado = False
        self.riego = None            # dict del riego en curso
        self.motivo_parada = None    # si no es None, el bucle de riego debe parar
        self.productor = None
        self.id_asignado = threading.Event()
        self.clave_sesion = None
        self._clave_respaldo = None

    def estado(self):
        if not self.monitor_conectado:
            return "AVERIADA (Sin conexión con el Monitor)"
        if self.salud == E.SALUD_KO:
            return E.FUGA
        if self.bloqueada:
            return E.FUERA_SERVICIO
        return E.REGANDO if self.riego else E.DISPONIBLE

    def publicar(self, topic, mensaje):
        """Publica en Kafka; devuelve True si el mensaje salió."""
        if not self.ws_id:
            return False
        payload = {'ws_id': self.ws_id, **mensaje}
        # Todo lo que la WS publica va cifrado, también su solicitud de riego manual
        if topic in (K.TOPIC_EVENTOS_WS, K.TOPIC_TELEMETRIA, K.TOPIC_SOLICITUDES):
            if not self.clave_sesion:
                log(f"[CRIPTO] Mensaje en {topic} no enviado: estación sin clave de sesión activa")
                return False
            payload = K.empaquetar_cifrado(self.ws_id, self.clave_sesion, payload)
        return K.publicar(self.productor, topic, self.ws_id, payload, log)
        
    # -- Conexión con el Monitor (sockets) --------------------------------------
    def bucle_monitor(self):
        while True:
            canal = None
            try:
                canal = CanalTramas(socket.create_connection(self.monitor, timeout=5), timeout=None)
                canal.saludar()
                campos = separar(canal.peticion('HOLA'))
                if campos[0] != 'ID':
                    raise ErrorProtocolo(f"Respuesta inesperada del Monitor: {campos}")
                if self.ws_id not in (None, campos[1]):
                    log(f"[ENGINE] Aviso: el Monitor cambia el ID {self.ws_id} -> {campos[1]}")
                self.ws_id = campos[1]
                self.clave_sesion = campos[2] if len(campos) >= 3 and campos[2] else None
                self._clave_respaldo = None
                self.monitor_conectado = True
                log(f"[ENGINE] Conectado al Monitor. ID asignado: {self.ws_id}")
                self.id_asignado.set()

                # A partir de aquí el Monitor pregunta salud o actualiza clave de sesión
                while True:
                    byte = canal.leer_control()
                    if byte != STX:
                        continue
                    peticion = separar(canal.recibir(byte))
                    if peticion[0] == 'SALUD':
                        canal.enviar(self.salud)
                    elif peticion[0] == 'CLAVE':
                        nueva = peticion[1] if len(peticion) >= 2 and peticion[1] else None
                        self.clave_sesion = nueva
                        self._clave_respaldo = None
                        log(f"[CRIPTO] Clave de sesión {'actualizada' if nueva else 'revocada (sin clave)'}")
                        canal.enviar(construir('OK'))
            except (ErrorProtocolo, OSError) as e:
                self.monitor_conectado = False
                log(f"[ENGINE] Conexión con el Monitor perdida ({e}). Estación AVERIADA. Reintento en 3s...")
                self.parar_riego(E.FIN_DESCONEXION)
                if canal:
                    canal.cerrar()
                time.sleep(3)

    # -- Órdenes de CENTRAL (Kafka) ---------------------------------------------
    def bucle_kafka(self):
        self.id_asignado.wait()
        self.productor = K.crear_productor(self.servidor_kafka, log)
        listo = threading.Event()
        # Grupo NUEVO en cada arranque, a propósito: un Engine que se reinicia no debe
        # ejecutar órdenes viejas (un REGAR antiguo empezaría un riego que nadie espera)
        mensajes = K.escuchar(self.servidor_kafka, [K.TOPIC_CENTRAL],
                              K.nuevo_id(f'engine-{self.ws_id}'), log, listo)
        threading.Thread(target=self._anunciar, args=(listo,), daemon=True).start()
        for _, raw_msg, _ in mensajes:
            # Solo nos interesan las órdenes y notificaciones de esta estación (no ESTADO_RED)
            if raw_msg.get('ws_id') != self.ws_id:
                continue
            if 'cifrado' not in raw_msg and raw_msg.get('tipo') == K.TIPO_NOTIFICACION:
                log(f"[CENTRAL] {raw_msg['subtipo']}: {raw_msg['texto']}")
                continue
            try:
                msg = K.desempaquetar_cifrado(self.clave_sesion, raw_msg)
            except ErrorCripto:
                log("[ENGINE] Mensajes con WM_Central no comprensibles.")
                continue

            if msg.get('tipo') == K.TIPO_ORDEN:
                self.atender_orden(msg)

    def _anunciar(self, listo):
        listo.wait()
        self.publicar(K.TOPIC_EVENTOS_WS, {'evento': 'ENGINE_LISTO'})
        self._enviar_riego_interrumpido()

    # -- Riego interrumpido por una caída del Engine -----------------------------
    def _fichero_riego(self):
        return os.path.join(DIR_DATOS, f'riego_en_curso_{self.ws_id}.json')

    def _guardar_progreso(self, riego, segundos, volumen):
        """Guarda en disco cómo va el riego (cada segundo). Si el Engine muere, queda ahí."""
        os.makedirs(DIR_DATOS, exist_ok=True)
        temporal = self._fichero_riego() + '.tmp'
        with open(temporal, 'w', encoding='utf-8') as f:
            json.dump({**riego, 'segundos': segundos, 'volumen': volumen}, f)
        os.replace(temporal, self._fichero_riego())   # cambio atómico: nunca queda a medias

    def _borrar_progreso(self):
        try:
            os.remove(self._fichero_riego())
        except FileNotFoundError:
            pass

    def _enviar_riego_interrumpido(self):
        """Al arrancar: si hay un riego guardado, el Engine se cayó en medio. Se envía su estado final."""
        try:
            with open(self._fichero_riego(), encoding='utf-8') as f:
                riego = json.load(f)
        except (FileNotFoundError, ValueError):
            return
        log(f"[ENGINE] Riego interrumpido por una caída del Engine: {riego['volumen']} L en "
            f"{riego['segundos']} s. Enviando su estado final a CENTRAL")
        self.publicar(K.TOPIC_EVENTOS_WS, {'evento': 'RIEGO_FINALIZADO', 'order_id': riego['order_id'],
                                            'operator_id': riego['operator_id'], 'motivo': E.FIN_AVERIA,
                                            'segundos': riego['segundos'], 'volumen': riego['volumen'],
                                            'recuperado': True})
        self._borrar_progreso()

    def atender_orden(self, orden):
        tipo = orden.get('orden')
        if tipo == 'REGAR':
            self.iniciar_riego(orden)
        elif tipo == 'PARAR':
            self.parar_riego(orden.get('motivo', E.FIN_PARADA_CENTRAL))
        elif tipo == 'BLOQUEAR':
            if not self.bloqueada:
                log("[ENGINE] *** FUERA DE SERVICIO por orden de CENTRAL ***")
            self.bloqueada = True
            self.parar_riego(E.FIN_BLOQUEO)
        elif tipo == 'ACTIVAR':
            if self.bloqueada:
                log("[ENGINE] Estación ACTIVADA por CENTRAL")
            self.bloqueada = False

    # -- Riego ------------------------------------------------------------------
    def iniciar_riego(self, orden):
        with self.lock:
            if not self.monitor_conectado:
                motivo = 'estación averiada (sin conexión con el monitor)'
            elif self.riego:
                motivo = 'ya hay un riego en curso'
            elif self.salud == E.SALUD_KO:
                motivo = 'fuga detectada'
            elif self.bloqueada:
                motivo = 'estación fuera de servicio'
            else:
                motivo = None
                riego = {'order_id': orden['order_id'], 'operator_id': orden['operator_id'],
                         'duracion': int(orden['duracion'])}
                self.riego, self.motivo_parada = riego, None
        if motivo:
            log(f"[ENGINE] Riego rechazado: {motivo}")
            self.publicar(K.TOPIC_EVENTOS_WS, {'evento': 'RIEGO_RECHAZADO',
                                               'order_id': orden['order_id'], 'motivo': motivo})
            return
        self.publicar(K.TOPIC_EVENTOS_WS, {'evento': 'RIEGO_INICIADO', 'order_id': orden['order_id']})
        threading.Thread(target=self._regar, args=(riego,), daemon=True).start()

    def parar_riego(self, motivo):
        with self.lock:
            if self.riego and not self.motivo_parada:
                self.motivo_parada = motivo

    def _regar(self, riego):
        log(f"[ENGINE] >>> ELECTROVÁLVULA ABIERTA ({riego['duracion']} s, operario {riego['operator_id']})")
        volumen, segundos = 0.0, 0
        while segundos < riego['duracion'] and not self.motivo_parada:
            time.sleep(1)
            if self.motivo_parada:
                break
            segundos += 1
            caudal = round(CAUDAL_NOMINAL + random.uniform(-0.5, 0.5), 2)   # lectura del caudalímetro
            volumen = round(volumen + caudal / 60, 2)
            # operario y duración: así CENTRAL puede recuperar el riego si se reinicia en medio
            self.publicar(K.TOPIC_TELEMETRIA, {'order_id': riego['order_id'], 'caudal': caudal,
                                                'volumen': volumen, 'segundos': segundos,
                                                'operator_id': riego['operator_id'],
                                                'duracion': riego['duracion']})
            log(f"[ENGINE] Regando {segundos}/{riego['duracion']} s | {caudal} L/min | {volumen} L")
            self._guardar_progreso(riego, segundos, volumen)

        with self.lock:
            motivo = self.motivo_parada or E.FIN_COMPLETADO
            self.riego, self.motivo_parada = None, None
        log(f"[ENGINE] <<< ELECTROVÁLVULA CERRADA ({motivo}): {volumen} L en {segundos} s")
        # operator_id: si CENTRAL estaba caída, lo necesita para registrar el riego y avisar al operario
        self.publicar(K.TOPIC_EVENTOS_WS, {'evento': 'RIEGO_FINALIZADO', 'order_id': riego['order_id'],
                                            'operator_id': riego['operator_id'],
                                            'motivo': motivo, 'segundos': segundos, 'volumen': volumen})
        self._borrar_progreso()   # el riego terminó con normalidad: ya no hay nada que recuperar

# -- Menú de la estación ----------------------------------------------------
    def bucle_menu(self):
        print(MENU, flush=True)
        while True:
            try:
                partes = input().strip().lower().split()
            except EOFError:     # sin consola (p.ej. docker sin -it): sin menú
                return
            cmd = partes[0] if partes else ''
            if cmd == 'k':
                self.salud = E.SALUD_KO
                log("[ENGINE] !!! FUGA simulada: se responde KO al Monitor")
                self.parar_riego(E.FIN_FUGA)
            elif cmd == 'o':
                self.salud = E.SALUD_OK
                log("[ENGINE] Avería resuelta: se responde OK al Monitor")
            elif cmd == 'p':
                if self.riego:
                    self.parar_riego(E.FIN_PARADA_MANUAL)
                else:
                    log("[ENGINE] No hay ningún riego en curso")
            elif cmd == 'c':
                if not self.clave_sesion:
                    log("[ENGINE] Esta estación aún no tiene clave de sesión activa")
                elif self._clave_respaldo is None:
                    self._clave_respaldo = self.clave_sesion
                    self.clave_sesion = generar_clave()
                    log("[ENGINE] Clave simétrica alterada localmente (simulación de error de clave)")
                else:
                    self.clave_sesion = self._clave_respaldo
                    self._clave_respaldo = None
                    log("[ENGINE] Clave simétrica original restaurada")
                    if self.productor:
                        self.publicar(K.TOPIC_EVENTOS_WS, {
                            'evento': 'ESTADO_ACTUAL',
                            'regando': bool(self.riego),
                        })
            elif cmd == 'r' and len(partes) == 2 and partes[1].isdigit() and self.productor:
                if not self.monitor_conectado:
                    log("[ENGINE] Solicitud denegada: La estación está AVERIADA (sin conexión con el Monitor)")
                elif self.bloqueada:
                    log("[ENGINE] Solicitud denegada: La estación está FUERA DE SERVICIO por orden de CENTRAL")
                elif self.salud == E.SALUD_KO:
                    log("[ENGINE] Solicitud denegada: La estación presenta una AVERÍA/FUGA")
                else:
                    if self.publicar(K.TOPIC_SOLICITUDES, {'order_id': K.nuevo_id('ORD'), 'origen': 'ESTACION',
                                                           'operator_id': f'{self.ws_id}-LOCAL',
                                                           'duracion': int(partes[1])}):
                        log(f"[ENGINE] Solicitud de riego manual ({partes[1]} s) enviada a CENTRAL")
            elif cmd == 'e':
                log(f"[ENGINE] {self.ws_id}: {self.estado()} | salud {self.salud}")
            else:   # Enter vacío o comando desconocido
                print(MENU, flush=True)
                log(f"[ENGINE] {self.ws_id}: {self.estado()} | salud {self.salud}")

    def iniciar(self):
        threading.Thread(target=self.bucle_monitor, daemon=True).start()
        threading.Thread(target=self.bucle_kafka, daemon=True).start()
        self.bucle_menu()
        threading.Event().wait()   # sin menú, seguimos funcionando


if __name__ == '__main__':
    if len(sys.argv) != 5:
        print('Uso: python WM_WS_E.py <ip_broker> <puerto_broker> <ip_monitor> <puerto_monitor>')
        sys.exit(1)
    try:
        Engine(K.bootstrap(sys.argv[1], sys.argv[2]), sys.argv[3], int(sys.argv[4])).iniciar()
    except KeyboardInterrupt:
        print('\n[ENGINE] Apagado.')
