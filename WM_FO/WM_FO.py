"""
WM_FO - Aplicación del operario de campo.

Uso:  python WM_FO.py <ip_broker> <puerto_broker> <id_operador> [<fichero_servicios>]

  - Solicita riegos a CENTRAL por Kafka y muestra cada paso (recibida, autorizada,
    denegada), la telemetría de la estación mientras riega y el resumen final.
  - Muestra el estado de todas las estaciones y el histórico de riegos (CENTRAL lo publica cada 2 s).
  - Con un fichero de servicios los solicita en orden, esperando 4 s entre uno y otro.
    Formato de cada línea: <WS_ID> <duración_en_segundos>   (# para comentarios)
"""

import os
import socket
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from common import kafka_utils as K   # noqa: E402

TIMEOUT_AUTORIZACION = 15   # s esperando a que CENTRAL autorice o deniegue
MARGEN_FIN = 15             # s extra sobre la duración esperando el resumen final
PAUSA_ENTRE_SERVICIOS = 4
# CENTRAL publica el estado de la red cada 2 s: si en 6 s (3 latidos) no llega nada, está caída
TIMEOUT_CENTRAL = 6

MENU = """
=== OPERARIO {id} ===
  1  Solicitar riego
  2  Ver estaciones y últimos riegos
  3  Ejecutar fichero de servicios
  0  Salir"""


def log(texto):
    print(f"{time.strftime('%H:%M:%S')} {texto}", flush=True)


def _mi_ip(servidor_kafka):
    """Obtiene la IP local usada para alcanzar el broker (o FO_IP si se define)."""
    ip_env = os.getenv("FO_IP", "").strip()
    if ip_env:
        return ip_env
    host, _, puerto = servidor_kafka.partition(":")
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.connect((host, int(puerto or 9092)))
            return s.getsockname()[0]
    except OSError:
        try:
            return socket.gethostbyname(socket.gethostname())
        except OSError:
            return "127.0.0.1"


class Operario:
    def __init__(self, servidor_kafka, operator_id):
        self.servidor_kafka = servidor_kafka
        self.id = operator_id
        self.ip = _mi_ip(servidor_kafka)
        self.estaciones = []          # última foto publicada por CENTRAL
        self.ultimos_riegos = []      # últimos riegos registrados en CENTRAL
        self.orden = None             # solicitud en curso: {'order_id', 'ws_id'}
        self.decidida = threading.Event()    # CENTRAL ha autorizado o denegado
        self.terminada = threading.Event()
        # Vigilancia de CENTRAL: se empieza suponiendo que está activa (si no, en 6 s se avisa)
        self.central_activa = True
        self.ultima_noticia_central = time.time()

        self.productor = K.crear_productor(servidor_kafka, log)
        listo = threading.Event()
        threading.Thread(target=self.bucle_kafka, args=(listo,), daemon=True).start()
        listo.wait()
        threading.Thread(target=self.vigilar_central, daemon=True).start()

    # -- ¿Sigue viva CENTRAL? ---------------------------------------------------
    def _noticia_de_central(self):
        """Llamado con cada mensaje nuevo de CENTRAL (su estado de la red llega cada 2 s)."""
        self.ultima_noticia_central = time.time()
        if not self.central_activa:
            self.central_activa = True
            log("[FO] Conexión con WM_Central restablecida. Ya se pueden pedir riegos.")

    def vigilar_central(self):
        """Hilo que avisa (una sola vez) cuando CENTRAL deja de dar señales de vida."""
        while True:
            time.sleep(1)
            sin_noticias = time.time() - self.ultima_noticia_central
            if self.central_activa and sin_noticias > TIMEOUT_CENTRAL:
                self.central_activa = False
                log(f"[FO] Imposible conectar con WM_Central: no da señales de vida desde hace "
                    f"{sin_noticias:.0f} s. No se pueden pedir riegos hasta que vuelva.")

    def bucle_kafka(self, listo):
        topics = [K.TOPIC_CENTRAL, K.TOPIC_TELEMETRIA]
        # Grupo FIJO por operario y máquina: si la app se cierra, al volver a abrirla Kafka le
        # entrega lo que se perdió. La máquina va en el nombre porque, con una sola partición,
        # dos apps en el mismo grupo se repartirían los mensajes y una no recibiría nada.
        # En Docker el nombre de máquina es el ID del contenedor (no cambia con stop/start).
        grupo = f'fo-{self.id}-{socket.gethostname()}'
        for topic, msg, atrasado in K.escuchar(self.servidor_kafka, topics, grupo, log, listo):
            orden = self.orden
            de_mi_orden = orden is not None and msg.get('order_id') == orden['order_id']
            if topic == K.TOPIC_CENTRAL:
                # Un mensaje atrasado (publicado con la app cerrada) no demuestra que CENTRAL
                # siga viva ahora: solo cuentan los nuevos
                if not atrasado:
                    self._noticia_de_central()
                # Las ORDEN van dirigidas a los Engines: el operario las ignora
                if msg.get('tipo') == K.TIPO_ESTADO_RED:
                    self.estaciones = msg.get('estaciones', [])
                    self.ultimos_riegos = msg.get('ultimos_riegos', [])
                elif msg.get('tipo') == K.TIPO_NOTIFICACION and de_mi_orden:
                    self._notificacion(msg)
                elif (msg.get('tipo') == K.TIPO_NOTIFICACION and msg.get('subtipo') == 'RESUMEN'
                      and msg.get('operator_id') == self.id):
                    # Resumen de un servicio mío que no es el que espero ahora: terminó
                    # mientras la app estaba cerrada (o antes de reabrirla)
                    self._resumen_anterior(msg)
            elif topic == K.TOPIC_TELEMETRIA and de_mi_orden:
                log(f"  [{msg['ws_id']}] {msg['segundos']} s | caudal {msg['caudal']} L/min | "
                    f"acumulado {msg['volumen']} L")

    def _notificacion(self, msg):
        tipo = msg['subtipo']
        if tipo == 'RESUMEN':
            print(f"\n  ======== RESUMEN DE RIEGO {msg['ws_id']} ========\n"
                  f"  Motivo de fin : {msg['motivo']}\n"
                  f"  Duración      : {msg['segundos']} s\n"
                  f"  Volumen total : {msg['volumen']} L\n"
                  f"  ============================================\n", flush=True)
            self.decidida.set()
            self.terminada.set()
        else:
            log(f"[CENTRAL] {tipo}: {msg['texto']}")
            if tipo in ('AUTORIZADA', 'DENEGADA'):
                self.decidida.set()
            if tipo == 'DENEGADA':
                self.terminada.set()

    @staticmethod
    def _resumen_anterior(msg):
        print(f"\n  ==== RESULTADO DE UN SERVICIO ANTERIOR ({msg['ws_id']}) ====\n"
              f"  Motivo de fin : {msg['motivo']}\n"
              f"  Duración      : {msg['segundos']} s\n"
              f"  Volumen total : {msg['volumen']} L\n"
              f"  ==================================================\n", flush=True)

    def solicitar(self, ws_id, duracion):
        """Envía una solicitud y espera a que termine (denegada o resumen final)."""
        if not self.central_activa:
            # Con CENTRAL caída no se admiten peticiones (guía de corrección): ni se envía
            log(f"[FO] Solicitud no enviada ({ws_id}): imposible conectar con WM_Central. "
                f"Inténtalo cuando vuelva.")
            return
        self.orden = {'order_id': K.nuevo_id('ORD'), 'ws_id': ws_id}
        self.decidida.clear()
        self.terminada.clear()
        log(f"[FO] Solicitando riego en {ws_id} durante {duracion} s...")
        enviada = K.publicar(self.productor, K.TOPIC_SOLICITUDES, ws_id, {
            'order_id': self.orden['order_id'], 'operator_id': self.id,
            'ws_id': ws_id, 'duracion': duracion, 'origen': 'FO', 'ip': self.ip}, log)
        if not enviada:
            log("[FO] Solicitud no enviada: imposible conectar con Kafka. Inténtalo más tarde.")
            self.orden = None
            return
        try:
            self.productor.flush(timeout=5)
        except Exception:
            pass   # si no se confirma, el timeout de abajo avisará de que CENTRAL no responde

        # Primero esperamos a que CENTRAL decida y luego a que termine el riego
        if not self.decidida.wait(TIMEOUT_AUTORIZACION):
            log("[FO] Imposible conectar con WM_Central (CENTRAL no ha respondido a la solicitud)")
        elif not self.terminada.wait(duracion + MARGEN_FIN):
            log("[FO] No se ha recibido el resumen final del riego")
        self.orden = None

    def ver_estaciones(self):
        if not self.central_activa:
            print(f"  ¡ATENCIÓN! Imposible conectar con WM_Central: estos datos son de hace "
                  f"{time.time() - self.ultima_noticia_central:.0f} s")
        if not self.estaciones:
            print("  (aún no se ha recibido el estado de la red desde CENTRAL)")
        else:
            print("\n  --- Estado de las Estaciones ---")
            for ws in self.estaciones:
                extra = f" | {ws['caudal']} L/min, {ws['volumen']} L, {ws['operario']}" if ws['estado'] == 'REGANDO' else ''
                print(f"  {ws['id']:<8} {ws['estado']:<15} {ws['ubicacion']}{extra}")

        if self.ultimos_riegos:
            print("\n  --- Últimos Riegos Realizados (BD) ---")
            for r in self.ultimos_riegos:
                fin = r.get('fin', '')
                hora = fin[11:] if len(fin) >= 19 else fin
                print(f"  [{hora}] {r.get('ws_id')} | Operario: {r.get('operator_id')} | "
                      f"{r.get('segundos')}s | {r.get('volumen_l')}L | Motivo: {r.get('motivo')}")
        print()

    def ejecutar_fichero(self, ruta):
        try:
            with open(ruta, encoding='utf-8') as f:
                servicios = [l.split() for l in f if l.strip() and not l.lstrip().startswith('#')]
        except OSError as e:
            log(f"[FO] No se puede leer {ruta}: {e}")
            return
        for i, servicio in enumerate(servicios, 1):
            if len(servicio) != 2 or not servicio[1].isdigit():
                log(f"[FO] Línea ignorada (formato <WS_ID> <segundos>): {' '.join(servicio)}")
                continue
            print(f"\n--- Servicio {i}/{len(servicios)} ---", flush=True)
            self.solicitar(servicio[0], int(servicio[1]))
            if i < len(servicios):
                log(f"[FO] Esperando {PAUSA_ENTRE_SERVICIOS} s antes del siguiente servicio...")
                time.sleep(PAUSA_ENTRE_SERVICIOS)
        log("[FO] Fichero de servicios completado")

    def menu(self):
        while True:
            print(MENU.format(id=self.id), flush=True)
            try:
                opcion = input('> ').strip()
                if opcion == '1':
                    ws_id = input('  ID de la estación: ').strip()
                    duracion = input('  Duración (s): ').strip()
                    if ws_id and duracion.isdigit():
                        self.solicitar(ws_id, int(duracion))
                    else:
                        print('  Datos no válidos')
                elif opcion == '2':
                    self.ver_estaciones()
                elif opcion == '3':
                    self.ejecutar_fichero(input('  Ruta del fichero: ').strip())
                elif opcion == '0':
                    return
            except EOFError:
                return


if __name__ == '__main__':
    if len(sys.argv) not in (4, 5):
        print('Uso: python WM_FO.py <ip_broker> <puerto_broker> <id_operador> [<fichero_servicios>]')
        sys.exit(1)
    try:
        operario = Operario(K.bootstrap(sys.argv[1], sys.argv[2]), sys.argv[3])
        if len(sys.argv) == 5:
            operario.ejecutar_fichero(sys.argv[4])
        operario.menu()
    except KeyboardInterrupt:
        print('\n[FO] Apagado.')
