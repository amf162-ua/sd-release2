"""
WM_Central - Central de control de la red de riego.

Uso:  python WM_Central.py <puerto_sockets> <ip_broker> [<puerto_broker>] [--panel 8080] [--db ruta]

Hilos que se ejecutan en paralelo:
  - Servidor de sockets: un hilo por cada Monitor (WM_WS_M) conectado.
  - Consumidor Kafka: solicitudes de riego, eventos y telemetría de los Engines.
  - Publicador del estado de la red (cada 2 s) para las apps de operario.
  - Panel web (HTTP) con el cuadro de mandos y las órdenes del punto 11.
"""

import argparse
import os
import socket
import sqlite3
import sys
import threading
import time
from collections import deque

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from common import auditoria                                        # noqa: E402
from common import auth, credenciales, cripto, red                 # noqa: E402
from common import estados as E                                     # noqa: E402
from common import kafka_utils as K                                 # noqa: E402
from common.protocolo import CanalTramas, ErrorProtocolo, STX, EOT, construir, separar  # noqa: E402
from database import BaseDatos                                      # noqa: E402
from api_central import iniciar_api                               # noqa: E402
from common.cripto import ErrorCripto

TIMEOUT_MONITOR = 6          # s sin noticias del Monitor -> WS DESCONECTADA
TIMEOUT_AUTORIZACION = 5     # s que esperamos a que el Engine abra la electroválvula
DURACION_MAXIMA = 3600
GRUPO_KAFKA = 'wm-central'   # fijo: Kafka recuerda por dónde iba CENTRAL entre reinicios


class Estacion:
    """Estado en memoria de una WS. El estado visible se deduce de estos campos."""

    def __init__(self, ws_id, ubicacion, bloqueada=False):
        self.id = ws_id
        self.ubicacion = ubicacion
        self.bloqueada = bloqueada
        self.conectada = False
        self.salud = E.SALUD_OK
        self.riego = None       # dict con order_id, operator_id, caudal, volumen, segundos
        self.pendiente = None   # solicitud autorizada por CENTRAL esperando al Engine
        self.ciudad = ubicacion
        self.temperatura = None
        self.alerta_clima = None  # None | 'LLUVIA' | 'HELADA'
        self.ip = "desconocida"
        self.registrada = False       # tiene credenciales activas en el Registry
        self.clave_sesion = None      # clave Fernet de la sesión actual (None = sin token activo)
        self.claves_revocadas = False   # reset de claves: fuera de servicio hasta reautenticarse
        self.error_comunicacion = None  # aviso si llegan mensajes de Kafka que no se pueden descifrar

    @property
    def estado(self):
        # Antes que la conexión: tras un reset el Monitor se desconecta a la espera del operador
        if self.claves_revocadas:
            return E.FUERA_SERVICIO
        if not self.conectada:
            return E.DESCONECTADA
        if self.salud == E.SALUD_KO:
            return E.FUGA
        if self.bloqueada or (self.alerta_clima and not self.riego):
            return E.FUERA_SERVICIO
        if self.riego:
            return E.REGANDO
        return E.DISPONIBLE

    def a_dict(self):
        riego = self.riego or {}
        return {
            'id': self.id,
            'ubicacion': self.ubicacion,
            'estado': self.estado,
            'registrada': self.registrada,
            'token_activo': bool(self.clave_sesion),
            'claves_revocadas': self.claves_revocadas,
            'caudal': riego.get('caudal', 0.0),
            'volumen': riego.get('volumen', 0.0),
            'segundos': riego.get('segundos', 0),
            'duracion': riego.get('duracion', 0),
            'operario': riego.get('operator_id', ''),
            'ciudad': self.ciudad,
            'temperatura': self.temperatura,
            'alerta_clima': self.alerta_clima,
            'error_comunicacion': self.error_comunicacion
        }


class _Cerrar:
    """Cierra la conexión SQLite al salir del 'with' (sqlite3 solo hace commit/rollback)."""

    def __init__(self, conn):
        self.conn = conn

    def __enter__(self):
        return self.conn

    def __exit__(self, *exc):
        self.conn.close()


class Central:
    def __init__(self, puerto_sockets: int, servidor_kafka: str, bd: BaseDatos):
        self.puerto_sockets = puerto_sockets
        self.servidor_kafka = servidor_kafka
        self.bd = bd
        self.lock = threading.RLock()
        self.registro = deque(maxlen=300)
        self.mensajes_clima = deque(maxlen=30)
        self.error_clima = None
        self.productor = None

        # Punto 1 de la mecánica: al arrancar se cargan las WS de la BD como DESCONECTADAS
        self.estaciones = {e['id']: Estacion(e['id'], e['ubicacion'], e['bloqueada'])
                           for e in bd.estaciones()}
        self._sincronizar_registro()

    def _sincronizar_registro(self):
        """Pone al día qué WS están registradas. Las altas y bajas las hace WM_Registry, otro
        proceso: CENTRAL solo se entera releyendo la tabla credenciales que comparten."""
        with self._credenciales() as conn:
            activas = {f['ws_id'] for f in credenciales.listar(conn) if f['activa']}
        with self.lock:
            for ws in self.estaciones.values():
                ws.registrada = ws.id in activas

    def _credenciales(self):
        """Conexión nueva a la tabla credenciales (compartida con WM_Registry). Úsese con 'with'."""
        return _Cerrar(credenciales.abrir(self.bd.ruta))

    def log(self, texto: str):
        linea = f"{time.strftime('%H:%M:%S')} {texto}"
        print(linea, flush=True)
        self.registro.append(linea)

    # =========================================================================
    # Envío de mensajes por Kafka
    # =========================================================================
    def publicar(self, topic, ws_id, mensaje):
        K.publicar(self.productor, topic, ws_id, mensaje, self.log)

    def notificar(self, solicitud, subtipo, texto, **extra):
        """Informa al operario (y a la WS) de cada paso de su solicitud.
        subtipo: INFO, AUTORIZADA, DENEGADA o RESUMEN."""
        self.log(f"[{solicitud['operator_id']} -> {solicitud['ws_id']}] {subtipo}: {texto}")
        self.publicar(K.TOPIC_CENTRAL, solicitud['ws_id'], {
            'tipo': K.TIPO_NOTIFICACION, 'subtipo': subtipo, 'texto': texto,
            'order_id': solicitud['order_id'], 'operator_id': solicitud['operator_id'],
            'ws_id': solicitud['ws_id'], **extra})

    def ordenar(self, ws_id, orden, **datos):
      ws = self.estaciones.get(ws_id)
      if not ws or not ws.clave_sesion:
          self.log(f"[CRIPTO] Orden {orden} a {ws_id} no enviada: estación sin clave de sesión activa")
          return
      payload = {'tipo': K.TIPO_ORDEN, 'ws_id': ws_id, 'orden': orden, **datos}
      payload = K.empaquetar_cifrado(ws_id, ws.clave_sesion, payload)
      self.publicar(K.TOPIC_CENTRAL, ws_id, payload)
    
    # =========================================================================
    # Solicitudes de riego (mecánica, puntos 3-6)
    # =========================================================================
    def procesar_solicitud(self, sol):
        sol.setdefault('order_id', K.nuevo_id('ORD'))
        sol.setdefault('origen', 'FO')
        ws_id = sol.get('ws_id')
        self.notificar(sol, 'INFO', 'Solicitud recibida por CENTRAL. Comprobando estación...')

        with self.lock:
            ws = self.estaciones.get(ws_id)
            motivo = None
            op_invalido = sol['origen'] == 'FO' and not self.bd.existe_operario(sol['operator_id'])
            if op_invalido:
                motivo = f"El operario {sol['operator_id']} no está dado de alta en CENTRAL"
            elif ws is None:
                motivo = f"La estación {ws_id} no existe"
            elif ws.estado != E.DISPONIBLE:
                motivo = f"La estación no está disponible (estado: {ws.estado})"
            elif ws.pendiente:
                motivo = 'La estación ya tiene otra activación en curso'
            elif not 0 < int(sol.get('duracion', 0)) <= DURACION_MAXIMA:
                motivo = f'Duración no válida (1-{DURACION_MAXIMA} s)'

            if motivo:
                if op_invalido:
                    auditoria.registrar(
                        sol.get('operator_id', 'FO'),
                        sol.get('ip', 'kafka'),
                        "AUTH_KO",
                        motivo,
                        ws_id=ws_id,
                    )
                self.notificar(sol, 'DENEGADA', motivo)
                return

            # La WS está disponible: la reservamos y pedimos al Engine que abra la válvula
            sol['duracion'] = int(sol['duracion'])
            ws.pendiente = sol
            self.notificar(sol, 'INFO', f'Estación disponible. Solicitando apertura a {ws_id}...')
            self.ordenar(ws_id, 'REGAR', order_id=sol['order_id'],
                         operator_id=sol['operator_id'], duracion=sol['duracion'])
            threading.Timer(TIMEOUT_AUTORIZACION, self._caducar_pendiente,
                            args=(ws_id, sol['order_id'])).start()

    def _caducar_pendiente(self, ws_id, order_id):
        with self.lock:
            ws = self.estaciones.get(ws_id)
            if ws and ws.pendiente and ws.pendiente['order_id'] == order_id:
                sol, ws.pendiente = ws.pendiente, None
                self.notificar(sol, 'DENEGADA', 'La estación no ha respondido a tiempo')

    # =========================================================================
    # Eventos y telemetría que publican los Engines
    # =========================================================================
    def procesar_evento(self, ev):
        ws_id, tipo = ev.get('ws_id'), ev.get('evento')
        with self.lock:
            ws = self.estaciones.get(ws_id)
            if ws is None:
                return

            if tipo == 'ENGINE_LISTO':
                # El Engine acaba de (re)arrancar: le recordamos si está bloqueado o en alerta
                self.log(f"[{ws_id}] Engine conectado a Kafka")
                if ws.riego:
                    self._finalizar_riego(ws, E.FIN_DESCONEXION, ws.riego['segundos'], ws.riego['volumen'])
                self.ordenar(ws_id, 'BLOQUEAR' if (ws.bloqueada or ws.alerta_clima) else 'ACTIVAR')

            elif tipo == 'RIEGO_INICIADO':
                sol = ws.pendiente
                if not sol or sol['order_id'] != ev.get('order_id'):
                    return
                ws.pendiente = None
                ip_riego = sol.get('ip') or ws.ip
                ws.riego = {'order_id': sol['order_id'], 'operator_id': sol['operator_id'],
                            'duracion': sol['duracion'], 'caudal': 0.0, 'volumen': 0.0,
                            'segundos': 0, 'ip': ip_riego, 'inicio_ts': time.monotonic()}
                self.notificar(sol, 'AUTORIZADA', f'Electroválvula de {ws_id} abierta. Riego en curso.')
                auditoria.registrar(
                    sol['operator_id'],
                    ip_riego,
                    "RIEGO_INICIADO",
                    f"Riego {sol['order_id']} iniciado en {ws_id} ({sol['duracion']} s)",
                    ws_id=ws_id,
                    order_id=sol['order_id'],
                    duracion=sol['duracion'],
                )

            elif tipo == 'RIEGO_RECHAZADO':
                sol = ws.pendiente
                if sol and sol['order_id'] == ev.get('order_id'):
                    ws.pendiente = None
                    self.notificar(sol, 'DENEGADA', f"La estación rechazó el riego: {ev.get('motivo')}")

            elif tipo == 'RIEGO_FINALIZADO':
                segundos, volumen = ev.get('segundos', 0), ev.get('volumen', 0.0)
                if ev.get('recuperado'):
                    # El Engine se cayó en mitad del riego y, al volver, envía su estado final
                    self._riego_recuperado(ws.id, ev, segundos, volumen)
                elif ws.riego and ws.riego['order_id'] == ev.get('order_id'):
                    self._finalizar_riego(ws, ev.get('motivo'), segundos, volumen)
                elif ev.get('operator_id'):
                    # Riego que CENTRAL no tiene en memoria: terminó mientras estaba caída o se
                    # reinició en medio. Se registra igual (si ya estaba en la BD, no se duplica)
                    self._registrar_riego(ws.id, ev['order_id'], ev['operator_id'],
                                          ev.get('motivo'), segundos, volumen)

            elif tipo == 'ESTADO_ACTUAL':
                ws.error_comunicacion = None
                if not ev.get('regando') and ws.riego:
                    self._finalizar_riego(ws, E.FIN_DESCONEXION, ws.riego['segundos'], ws.riego['volumen'])

    def procesar_telemetria(self, t, atrasado=False):
        with self.lock:
            ws = self.estaciones.get(t.get('ws_id'))
            if ws is None:
                return
            if (ws.riego is None and not ws.pendiente and not atrasado and t.get('operator_id')
                    and not self.bd.existe_riego(t['order_id'])):
                # CENTRAL se ha reiniciado en mitad de este riego: lo "adopta" para mostrarlo en
                # el panel y para no autorizar otro riego en esta estación mientras tanto
                ws.riego = {'order_id': t['order_id'], 'operator_id': t['operator_id'],
                            'duracion': t.get('duracion', 0)}
                self.log(f"[{ws.id}] Riego en curso recuperado tras el reinicio de CENTRAL "
                         f"(operario {t['operator_id']})")
            if ws.riego and ws.riego['order_id'] == t.get('order_id'):
                ws.riego.update(caudal=t['caudal'], volumen=t['volumen'], segundos=t['segundos'])

    def _finalizar_riego(self, ws, motivo, segundos, volumen):
        """Cierra el riego en curso de la WS y lo registra."""
        riego, ws.riego = ws.riego, None
        self._registrar_riego(ws.id, riego['order_id'], riego['operator_id'], motivo,
                              segundos, volumen, ip_origen=ws.ip)
        if ws.bloqueada or ws.alerta_clima:
            self.ordenar(ws.id, 'BLOQUEAR')

    def _riego_recuperado(self, ws_id, ev, segundos, volumen):
        """
        Estado final que envía un Engine al recuperarse de una caída a mitad de riego.
        Normalmente CENTRAL ya cerró ese riego con la última telemetría (al detectar la avería):
        se corrige con los datos reales de la estación. Si no lo tenía, se registra sin más.
        """
        order_id, operator_id = ev['order_id'], ev['operator_id']
        ws = self.estaciones.get(ws_id)
        ip_ws = ws.ip if ws else "kafka"
        if not self.bd.actualizar_riego(order_id, segundos, volumen, E.FIN_AVERIA):
            self._registrar_riego(ws_id, order_id, operator_id, E.FIN_AVERIA, segundos, volumen, ip_origen=ip_ws)
            return
        sol = {'order_id': order_id, 'operator_id': operator_id, 'ws_id': ws_id}
        self.notificar(sol, 'RESUMEN', f'Estado final enviado por la estación tras recuperarse de la '
                                       f'avería: {volumen} L en {segundos} s',
                       motivo=E.FIN_AVERIA, segundos=segundos, volumen=volumen)
        auditoria.registrar(
            ws_id, ip_ws, "RIEGO_FINALIZADO",
            f"Riego {order_id} actualizado tras avería: {volumen} L en {segundos} s",
            ws_id=ws_id, order_id=order_id, operator_id=operator_id,
            motivo=E.FIN_AVERIA, segundos=segundos, volumen=volumen,
        )

    def _registrar_riego(self, ws_id, order_id, operator_id, motivo, segundos, volumen, ip_origen=None):
        """Guarda el riego en la BD y envía el resumen al operario (solo la primera vez)."""
        if not self.bd.guardar_riego(order_id, ws_id, operator_id, segundos, volumen, motivo):
            self.log(f"[{ws_id}] Fin de riego {order_id} repetido: ya estaba registrado")
            return
        sol = {'order_id': order_id, 'operator_id': operator_id, 'ws_id': ws_id}
        self.notificar(sol, 'RESUMEN', f'Riego finalizado ({motivo}): {volumen} L en {segundos} s',
                       motivo=motivo, segundos=segundos, volumen=volumen)
        ws = self.estaciones.get(ws_id)
        ip_evento = ip_origen or (ws.ip if ws else "kafka")
        auditoria.registrar(
            ws_id, ip_evento, "RIEGO_FINALIZADO",
            f"Riego {order_id} finalizado ({motivo}): {volumen} L en {segundos} s",
            ws_id=ws_id, order_id=order_id, operator_id=operator_id,
            motivo=motivo, segundos=segundos, volumen=volumen,
        )

    def _descifrar_mensaje_ws(self, topic, raw_msg):
        ws_id = raw_msg.get('ws_id')
        ws = self.estaciones.get(ws_id)
        if ws is None:
            return None
        try:
            msg = K.desempaquetar_cifrado(ws.clave_sesion, raw_msg)
            if ws.error_comunicacion:
                ws.error_comunicacion = None
                self.log(f"[CRIPTO] Comunicación cifrada con {ws_id} recuperada")
            return msg
        except ErrorCripto:
            aviso = f"Imposible conectar con WS {ws_id}. Mensajes no comprensibles."
            if ws.error_comunicacion != aviso:
                ws.error_comunicacion = aviso
                self.log(f"[CRIPTO] {aviso}")
                auditoria.registrar(ws_id, ws.ip, "ERROR", aviso, ws_id=ws_id, topic=topic)
            return None

    def _solicitud_kafka(self, msg):
        """
        wm-solicitudes es un topic mixto: los FO publican en claro (el enunciado no les pide
        cifrar) y las WS publican su riego manual en el sobre cifrado.
        Devuelve la solicitud lista para procesar, o None si hay que descartarla.
        """
        if 'cifrado' in msg:
            sol = self._descifrar_mensaje_ws(K.TOPIC_SOLICITUDES, msg)
            if sol is None:
                return None
            # Lo que vale es la WS cuya clave ha descifrado el sobre, no lo que diga dentro
            sol['ws_id'] = msg['ws_id']
            sol['origen'] = 'ESTACION'
            sol['operator_id'] = f"{msg['ws_id']}-LOCAL"
            return sol
        if msg.get('origen', 'FO') != 'FO':
            # Una solicitud en claro que dice venir de una WS (o de CENTRAL) se saltaría la
            # comprobación del operario: se descarta como mensaje no válido
            aviso = f"Solicitud en claro con origen {msg.get('origen')} descartada"
            self.log(f"[CRIPTO] {aviso}: {msg}")
            auditoria.registrar(msg.get('ws_id') or "DESCONOCIDO", msg.get('ip', 'kafka'), "ERROR",
                                aviso, topic=K.TOPIC_SOLICITUDES)
            return None
        return msg

    def bucle_kafka(self):
        self.productor = K.crear_productor(self.servidor_kafka, self.log)
        topics = [K.TOPIC_SOLICITUDES, K.TOPIC_EVENTOS_WS, K.TOPIC_TELEMETRIA]
        # Grupo FIJO: al reiniciarse, Kafka le entrega lo que se publicó mientras estaba caída
        for topic, msg, atrasado in K.escuchar(self.servidor_kafka, topics, GRUPO_KAFKA, self.log):
            try:
                if topic == K.TOPIC_SOLICITUDES:
                    if atrasado:
                        # Se pidió con CENTRAL caída: quien la pidió ya dejó de esperar
                        self.log(f"[KAFKA] Solicitud descartada ({msg.get('operator_id')} -> "
                                 f"{msg.get('ws_id')}): se hizo mientras CENTRAL estaba caída")
                    else:
                        sol = self._solicitud_kafka(msg)
                        if sol:
                            self.procesar_solicitud(sol)
                elif topic == K.TOPIC_EVENTOS_WS:
                    descifrado = self._descifrar_mensaje_ws(topic, msg)
                    if descifrado:
                        self.procesar_evento(descifrado)
                elif topic == K.TOPIC_TELEMETRIA:
                    descifrado = self._descifrar_mensaje_ws(topic, msg)
                    if descifrado:
                        self.procesar_telemetria(descifrado, atrasado)
            except Exception as e:  # un mensaje mal formado no debe tumbar CENTRAL
                self.log(f"[KAFKA] Mensaje ignorado en {topic} ({e}): {msg}")

    def bucle_estado_red(self):
        """Publica cada 2 s el estado de todas las WS y los últimos riegos para los operarios."""
        while True:
            time.sleep(2)
            try:
                self._sincronizar_registro()
            except sqlite3.Error as e:      # BD ocupada: se reintenta en la siguiente vuelta
                self.log(f"[BD] No se ha podido leer el registro de estaciones: {e}")
            with self.lock:
                ahora = time.monotonic()
                for ws in self.estaciones.values():
                    if ws.riego and 'inicio_ts' in ws.riego:
                        if (ahora - ws.riego['inicio_ts']) > (ws.riego['duracion'] + 4):
                            self.log(f"[TIMEOUT] Riego en {ws.id} superó {ws.riego['duracion']}s sin cierre; liberando estación")
                            self._finalizar_riego(ws, E.FIN_DESCONEXION, ws.riego['segundos'], ws.riego['volumen'])
            self.publicar(K.TOPIC_CENTRAL, 'CENTRAL', {
                'tipo': K.TIPO_ESTADO_RED,
                'estaciones': self.foto_estaciones(),
                'ultimos_riegos': self.bd.ultimos_riegos(5)
            })

    # =========================================================================
    # Sockets con los Monitores (WM_WS_M)
    # =========================================================================
    def bucle_sockets(self):
        servidor = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        servidor.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        servidor.bind(('0.0.0.0', self.puerto_sockets))
        servidor.listen()
        self.log(f"[SOCKETS] Escuchando Monitores en el puerto {self.puerto_sockets}")
        while True:
            conn, addr = servidor.accept()
            threading.Thread(target=self.atender_monitor, args=(conn, addr), daemon=True).start()

    def atender_monitor(self, conn, addr):
        canal = CanalTramas(conn, timeout=TIMEOUT_MONITOR)
        ws = None
        pendiente = None     # (ws_id, reto, clave_auth, ubicacion) entre AUTH y PRUEBA
        try:
            canal.esperar_saludo()
            while True:
                byte = canal.leer_control()
                if byte == EOT:
                    break
                if byte != STX:
                    continue
                campos = separar(canal.recibir(byte))
                if campos[0] == 'AUTH':
                    if len(campos) > 2 and ws is None:
                        # Tras el proxy de Railway, addr es la del proxy: se audita la que
                        # declara la estación (solo informativa, no interviene en el AUTH)
                        addr = (red.ip_valida(campos[2], addr[0]), addr[1])
                    respuesta, pendiente = self._iniciar_auth(campos, addr, ws)
                elif campos[0] == 'PRUEBA':
                    respuesta, ws = self._verificar_prueba(campos, addr, pendiente, ws)
                    pendiente = None          # un reto sirve para un único intento
                elif campos[0] == 'ESTADO' and ws and campos[1] == ws.id and len(campos) >= 3:
                    respuesta = self._recibir_estado(ws, campos[2], addr)
                else:
                    respuesta = construir('KO', 'MENSAJE_NO_VALIDO')
                canal.enviar(respuesta)
        except (ErrorProtocolo, OSError) as e:
            if ws:
                self.log(f"[SOCKETS] {ws.id}: conexión perdida ({e})")
        finally:
            canal.cerrar()
            if ws:
                self._desconectar(ws)

    def _rechazar_auth(self, ws_id, addr, motivo):
        self.log(f"[AUTH] Rechazada {ws_id} desde {addr[0]}: {motivo}")
        auditoria.registrar(ws_id, addr[0], "AUTH_KO", f"Autenticación rechazada: {motivo}", ws_id=ws_id)
        return construir('KO', motivo)

    def _iniciar_auth(self, campos, addr, ws_actual):
        """Paso 1-2: AUTH#<ws_id> -> RETO#<nonce>, si la WS tiene credenciales activas."""
        if ws_actual or len(campos) < 2:
            return construir('KO', 'AUTH_NO_VALIDO'), None
        ws_id = campos[1]
        with self._credenciales() as conn:
            datos = credenciales.datos_auth(conn, ws_id)
        if datos is None:
            return self._rechazar_auth(ws_id, addr, 'WS_NO_REGISTRADA'), None
        reto = auth.nuevo_reto()
        return construir('RETO', reto), (ws_id, reto, datos[0], datos[1])

    def _verificar_prueba(self, campos, addr, pendiente, ws_actual):
        """Paso 3-4: PRUEBA#<ws_id>#<hmac>#<salud> -> OK#<ws_id>#<clave_sesion cifrada>."""
        if ws_actual or pendiente is None or len(campos) < 4 or campos[1] != pendiente[0]:
            return construir('KO', 'AUTH_NO_VALIDO'), ws_actual
        ws_id, reto, clave, ubicacion = pendiente
        if not auth.prueba_valida(clave, reto, campos[2]):
            return self._rechazar_auth(ws_id, addr, 'CREDENCIAL_INVALIDA'), None
        # Se mira después del HMAC: solo quien conoce el token se entera de que ha caducado.
        # Una sesión ya abierta no se corta; la caducidad se exige en la siguiente autenticación.
        with self._credenciales() as conn:
            if credenciales.token_caducado(conn, ws_id):
                return self._rechazar_auth(ws_id, addr, 'TOKEN_CADUCADO'), None
        with self.lock:
            ws = self.estaciones.get(ws_id)
            if ws and ws.conectada:
                return self._rechazar_auth(ws_id, addr, 'ID_YA_CONECTADO'), None
            if ws is None:                    # primera vez que una WS registrada se autentica
                ws = self.estaciones[ws_id] = Estacion(ws_id, ubicacion)
            ws.ubicacion = ubicacion
            self.bd.guardar_estacion(ws_id, ubicacion)
            ws.clave_sesion = cripto.generar_clave()
            with self._credenciales() as conn:
                credenciales.guardar_clave_sesion(conn, ws_id, ws.clave_sesion)
            ws.registrada = True
            ws.conectada = True
            ws.claves_revocadas = False
            ws.error_comunicacion = None
            ws.ip = addr[0]
            ws.salud = campos[3]
            self.log(f"[AUTH] {ws_id} autenticada desde {addr[0]} -> {ws.estado}")
        auditoria.registrar(ws_id, addr[0], "AUTH_OK", f"{ws_id} autenticada", ws_id=ws_id)
        # La clave de sesión viaja cifrada con una clave que solo conocen Central y esa WS
        sobre = cripto.cifrar(cripto.derivar_clave(clave), ws.clave_sesion)
        return construir('OK', ws_id, sobre), ws

    def _recibir_estado(self, ws, cifrado, addr):
        """ESTADO#<ws_id>#<Fernet({"salud": ...})> -> OK#<Fernet({"resultado": "OK"})>."""
        if not ws.clave_sesion:                       # reset de claves: hay que volver a autenticarse
            return construir('KO', 'REAUTENTICAR')
        try:
            datos = cripto.descifrar(ws.clave_sesion, cifrado)
        except cripto.ErrorCripto:
            self.log(f"[CRIPTO] {ws.id}: ESTADO no descifrable desde {addr[0]}")
            auditoria.registrar(ws.id, addr[0], "ERROR",
                                "ESTADO no descifrable: posible suplantación", ws_id=ws.id)
            return construir('KO', 'MENSAJE_NO_VALIDO')
        if not isinstance(datos, dict) or datos.get('salud') not in (E.SALUD_OK, E.SALUD_KO):
            return construir('KO', 'MENSAJE_NO_VALIDO')
        self._actualizar_salud(ws, datos['salud'])
        # La respuesta también va cifrada: así el Monitor sabe que le contesta su Central
        return construir('OK', cripto.cifrar(ws.clave_sesion, {'resultado': 'OK'}))

    def revocar_claves(self, ws_id, ip_origen):
        """Reset de claves (PUT /ws/{id} RESET_CLAVES): la WS queda sin clave de sesión
        y no podrá comunicarse hasta que el operador la reautentique desde su Monitor."""
        with self.lock:
            ws = self.estaciones.get(ws_id)
            if ws is None:
                return False, f"La estación {ws_id} no existe"
            self._abortar(ws, E.FIN_BLOQUEO)          # con la clave aún viva: PARAR va cifrado
            if ws.clave_sesion:                       # sin clave no había nada que revocar
                ws.claves_revocadas = True
            ws.clave_sesion = None
            with self._credenciales() as conn:
                credenciales.guardar_clave_sesion(conn, ws_id, None)
        desc = f"Claves de {ws_id} revocadas: debe reautenticarse desde su Monitor"
        self.log(f"[CRIPTO] {desc}")
        auditoria.registrar("API_CENTRAL", ip_origen, "CLAVES_RESET", desc, ws_id=ws_id)
        return True, desc

    def _actualizar_salud(self, ws, salud):
        with self.lock:
            if salud != ws.salud:
                ws.salud = salud
                if salud == E.SALUD_KO:
                    self.log(f"[FUGA] {ws.id}: avería detectada por el Monitor")
                    auditoria.registrar(ws.id, ws.ip, "FUGA", f"Avería/fuga detectada en {ws.id}", ws_id=ws.id)
                    self._abortar(ws, E.FIN_FUGA)
                else:
                    self.log(f"[FUGA] {ws.id}: avería resuelta -> {ws.estado}")
                    auditoria.registrar(ws.id, ws.ip, "FUGA_RESUELTA",
                                        f"Avería/fuga resuelta en {ws.id} -> {ws.estado}", ws_id=ws.id)
        return construir('OK')

    def _desconectar(self, ws):
        with self.lock:
            ws.conectada = False
            self.log(f"[SOCKETS] {ws.id} DESCONECTADA")
            self._abortar(ws, E.FIN_DESCONEXION)

    def _abortar(self, ws, motivo):
        """Detiene cualquier riego o activación pendiente de la WS (fuga, bloqueo, desconexión)."""
        if ws.pendiente:
            sol, ws.pendiente = ws.pendiente, None
            self.notificar(sol, 'DENEGADA', f'Activación cancelada: {motivo}')
        if ws.riego:
            self.ordenar(ws.id, 'PARAR', motivo=motivo)
            # Si el Engine no puede contestar (fuga/caída), cerramos el riego nosotros
            if motivo in (E.FIN_FUGA, E.FIN_DESCONEXION):
                self._finalizar_riego(ws, motivo, ws.riego['segundos'], ws.riego['volumen'])

    # =========================================================================
    # Órdenes arbitrarias de CENTRAL (mecánica, punto 11). ws_id='*' = todas
    # =========================================================================
    def _destinos(self, ws_id):
        return list(self.estaciones.values()) if ws_id == '*' else [self.estaciones[ws_id]]

    def orden_central(self, orden, ws_id, duracion=10, ip_origen="CENTRAL"):
        with self.lock:
            if ws_id != '*' and ws_id not in self.estaciones:
                return f"La estación {ws_id} no existe"
            for ws in self._destinos(ws_id):
                if orden == 'REGAR':
                    self.procesar_solicitud({'operator_id': 'CENTRAL', 'ws_id': ws.id,
                                             'duracion': duracion, 'origen': 'CENTRAL', 'ip': ip_origen})
                elif orden == 'BLOQUEAR':
                    ws.bloqueada = True
                    self.bd.marcar_bloqueada(ws.id, True)
                    self._abortar(ws, E.FIN_BLOQUEO)
                    self.ordenar(ws.id, 'BLOQUEAR')
                    self.log(f"[CENTRAL] {ws.id} -> FUERA DE SERVICIO")
                elif orden == 'ACTIVAR':
                    ws.bloqueada = False
                    self.bd.marcar_bloqueada(ws.id, False)
                    if not ws.alerta_clima:
                        self.ordenar(ws.id, 'ACTIVAR')
                        self.log(f"[CENTRAL] {ws.id} -> ACTIVADA ({ws.estado})")
                    else:
                        self.log(f"[CENTRAL] {ws.id} desbloqueada manualmente; sigue FUERA DE SERVICIO por alerta {ws.alerta_clima}")
                else:
                    return f"Orden desconocida: {orden}"
        return f"Orden {orden} enviada a {'todas las estaciones' if ws_id == '*' else ws_id}"

    def alta_estacion(self, ws_id, ubicacion):
        with self.lock:
            self.bd.guardar_estacion(ws_id, ubicacion)
            if ws_id in self.estaciones:
                self.estaciones[ws_id].ubicacion = ubicacion
            else:
                self.estaciones[ws_id] = Estacion(ws_id, ubicacion)
        self.log(f"[ALTA] Estación {ws_id} ({ubicacion}) registrada desde el panel")

    def alta_operario(self, operator_id, nombre):
        self.bd.guardar_operario(operator_id, nombre)
        self.log(f"[ALTA] Operario {operator_id} ({nombre}) registrado")

    def foto_estaciones(self):
        with self.lock:
            return [ws.a_dict() for ws in sorted(self.estaciones.values(), key=lambda w: w.id)]

    # =========================================================================
    def iniciar(self, puerto_panel):
        self.log(f"[CENTRAL] {len(self.estaciones)} estaciones cargadas de la BD (DESCONECTADAS)")
        threading.Thread(target=self.bucle_sockets, daemon=True).start()
        threading.Thread(target=self.bucle_kafka, daemon=True).start()
        threading.Thread(target=self.bucle_estado_red, daemon=True).start()
        iniciar_api(self, puerto_panel)   # bloquea el hilo principal

    def _registrar_mensaje_clima(self, tipo, texto, ws_id=None):
        self.mensajes_clima.append({
            "ts": time.strftime("%H:%M:%S"),
            "tipo": tipo,
            "ws_id": ws_id,
            "texto": texto,
        })

    def reportar_estado_clima(self, disponible, error=None, ip_origen="WM_W"):
        with self.lock:
            if disponible:
                if self.error_clima is not None:
                    self.error_clima = None
                    msg = "Conexión con OpenWeather restablecida"
                    self.log(f"[CLIMA] {msg}")
                    self._registrar_mensaje_clima("INFO", msg)
                    auditoria.registrar("WM_W", ip_origen, "ESTADO_WS", msg)
                return True, "Clima disponible"
            texto = error or "Imposible acceder al clima. Conexión con OpenWeather no disponible."
            cambio = self.error_clima != texto
            self.error_clima = texto
        if cambio:
            self.log(f"[CLIMA] {texto}")
            self._registrar_mensaje_clima("ERROR", texto)
            auditoria.registrar("WM_W", ip_origen, "ERROR", texto)
        return True, texto

    def actualizar_clima_normal(self, ws_id, temperatura=None, ciudad=None, ip_origen="WM_W"):
        with self.lock:
            ws = self.estaciones.get(ws_id)
            if ws is None:
                return False, f"La estación {ws_id} no existe"
            self.error_clima = None
            if ciudad:
                ws.ciudad = ciudad
            if temperatura is not None:
                ws.temperatura = temperatura
            tenia_alerta = ws.alerta_clima is not None
        if tenia_alerta:
            return self.cancelar_alerta_clima(ws_id, ip_origen=ip_origen)
        return True, f"Clima favorable en {ws_id} ({ws.ciudad}, {ws.temperatura} °C)"

    def registrar_alerta_clima(self, ws_id, motivo, temperatura=None, ciudad=None, ip_origen="WM_W"):
        with self.lock:
            ws = self.estaciones.get(ws_id)
            if ws is None:
                return False, f"La estación {ws_id} no existe"
            self.error_clima = None
            previa = ws.alerta_clima
            if ciudad:
                ws.ciudad = ciudad
            if temperatura is not None:
                ws.temperatura = temperatura
            ws.alerta_clima = motivo
            if ws.pendiente:
                sol, ws.pendiente = ws.pendiente, None
                self.notificar(sol, 'DENEGADA', f'Activación cancelada por alerta climática ({motivo})')
            if not ws.riego:
                self.ordenar(ws.id, 'BLOQUEAR')

        desc = f"Alerta {motivo} en {ws_id} ({ws.ciudad}, {temperatura} °C)"
        if previa != motivo:
            self.log(f"[CLIMA] {desc} -> FUERA DE SERVICIO")
            self._registrar_mensaje_clima("ALERTA", desc, ws_id=ws_id)
            auditoria.registrar("WM_W", ip_origen, "ALERTA_CLIMA", desc,
                                ws_id=ws_id, motivo=motivo, temperatura=temperatura, ciudad=ws.ciudad)
        return True, desc

    def cancelar_alerta_clima(self, ws_id, temperatura=None, ciudad=None, ip_origen="WM_W"):
        with self.lock:
            ws = self.estaciones.get(ws_id)
            if ws is None:
                return False, f"La estación {ws_id} no existe"
            self.error_clima = None
            if ciudad:
                ws.ciudad = ciudad
            if temperatura is not None:
                ws.temperatura = temperatura
            if ws.alerta_clima is None:          # nada que cancelar (DELETE idempotente)
                return True, f"{ws_id} no tenía alerta climática activa"
            ws.alerta_clima = None
            if not ws.bloqueada:                 # solo se desbloquea si no hay bloqueo manual
                self.ordenar(ws.id, 'ACTIVAR')

        desc = f"Alerta climática cancelada en {ws_id} ({ws.ciudad}) -> {ws.estado}"
        self.log(f"[CLIMA] {desc}")
        self._registrar_mensaje_clima("OK", desc, ws_id=ws_id)
        auditoria.registrar("WM_W", ip_origen, "ALERTA_CANCELADA", desc,
                            ws_id=ws_id, ciudad=ws.ciudad, temperatura=ws.temperatura)
        return True, desc


def main():
    env = os.environ.get
    p = argparse.ArgumentParser(prog='WM_Central', description='Central de la red de riego')
    p.add_argument('puerto_sockets', type=int, nargs='?', default=int(env('PUERTO_SOCKETS', '5000')),
                   help='Puerto que se ofrece a los WM_WS_M (o variable PUERTO_SOCKETS)')
    p.add_argument('ip_broker', nargs='?', default=env('KAFKA_BROKER'),
                   help='IP del broker Kafka, o ip:puerto (o variable KAFKA_BROKER)')
    p.add_argument('puerto_broker', nargs='?', default=env('KAFKA_PORT', '9092'))
    p.add_argument('--panel', type=int, default=int(env('PORT') or env('PUERTO_PANEL') or 8080),
                   help='Puerto del panel/API web (PORT en Railway)')
    p.add_argument('--db', default=env('DB_PATH') or os.path.join(
        os.path.dirname(os.path.abspath(__file__)), 'data', 'water_management.db'))
    args = p.parse_args()
    if not args.ip_broker:
        p.error('Falta el broker Kafka: pásalo como argumento o en la variable KAFKA_BROKER')

    central = Central(args.puerto_sockets, K.bootstrap(args.ip_broker, args.puerto_broker), BaseDatos(args.db))
    try:
        central.iniciar(args.panel)
    except KeyboardInterrupt:
        print('\n[CENTRAL] Apagado.')


if __name__ == '__main__':
    main()
