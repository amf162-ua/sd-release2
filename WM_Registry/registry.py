import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from flask import Flask, jsonify, request

from common import auditoria, certificados, credenciales, red

app = Flask(__name__)
app.config['DB_PATH'] = os.environ.get('DB_PATH', 'data/water_management.db')

MARGEN_FIRMA = 300     # s de diferencia admitida entre el reloj de la WS y el del Registry


def bd():
    return credenciales.abrir(app.config['DB_PATH'])

def auditar(accion, descripcion, ws_id):
    # Tras el proxy de Railway, remote_addr es la del proxy: vale la que declara la estación
    ip = red.ip_valida(request.headers.get('X-IP-Origen'), request.remote_addr)
    auditoria.registrar("WM_Registry", ip, accion, descripcion, ws_id=ws_id)


@app.post('/ws')
def alta():
    datos = request.get_json(silent=True) or {}
    ws_id = datos.get('ws_id')
    ubicacion = datos.get('ubicacion')
    cert = datos.get('certificado_pem')

    # 1. Faltan campos -> 400
    if not (ws_id and ubicacion and cert):
        return jsonify({'error': 'Faltan campos: ws_id, ubicacion, certificado_pem'}), 400

    # 2. Certificado inválido o con CN distinto de ws_id -> 400
    try:
        if certificados.nombre_comun(cert) != ws_id:
            return jsonify({'error': 'El certificado no pertenece a ese ws_id'}), 400
        huella = certificados.huella(cert)
    except certificados.ErrorCertificado:
        return jsonify({'error': 'Certificado no válido'}), 400

    # 3. Crear; si ya existe -> 409
    conn = bd()
    try:
        token = credenciales.crear(conn, ws_id, ubicacion, huella)
    except credenciales.YaExiste:
        return jsonify({'error': f'La estación {ws_id} ya está registrada'}), 409
    finally:
        conn.close()

    # 4. Todo bien -> 201 con el token
    auditar("REGISTRO", f"Alta de {ws_id} ({ubicacion}) en el Registry", ws_id)
    return jsonify({'ws_id': ws_id, 'token': token}), 201

@app.get('/ws')
def listar():
    conn = bd()
    try:
        estaciones = credenciales.listar(conn)
    finally:
        conn.close()
    return jsonify(estaciones)


@app.get('/ws/<ws_id>')
def consultar(ws_id):
    conn = bd()
    try:
        estacion = credenciales.obtener(conn, ws_id)
    finally:
        conn.close()
    if estacion is None:
        return jsonify({'error': f'La estación {ws_id} no existe'}), 404
    return jsonify(estacion)

def _token_valido(conn, ws_id):
    """True si la petición lleva en X-Token el token de esa estación (y está activa)."""
    token = request.headers.get('X-Token')
    return bool(token) and credenciales.verificar_token(conn, ws_id, token)


@app.put('/ws/<ws_id>')
def modificar(ws_id):
    conn = bd()
    try:
        # Primero la autenticación (401) y después los datos (400)
        if not _token_valido(conn, ws_id):
            auditar("AUTH_KO", f"Token no válido para {ws_id} en el Registry", ws_id)
            return jsonify({'error': 'Token ausente, no válido o caducado'}), 401
        datos = request.get_json(silent=True) or {}
        ubicacion = datos.get('ubicacion')
        if not ubicacion:
            return jsonify({'error': 'Falta el campo ubicacion'}), 400
        credenciales.actualizar_ubicacion(conn, ws_id, ubicacion)
    finally:
        conn.close()
    return jsonify({'ws_id': ws_id, 'ubicacion': ubicacion})


@app.delete('/ws/<ws_id>')
def baja(ws_id):
    conn = bd()
    try:
        if not _token_valido(conn, ws_id):
            auditar("AUTH_KO", f"Token no válido para {ws_id} en el Registry", ws_id)
            return jsonify({'error': 'Token ausente, no válido o caducado'}), 401
        auditar("BAJA", f"Baja de {ws_id} en el Registry", ws_id)
        credenciales.dar_de_baja(conn, ws_id)
    finally:
        conn.close()
    return jsonify({'ws_id': ws_id, 'activa': False})


@app.post('/ws/<ws_id>/token')
def renovar(ws_id):
    """Token nuevo para una WS ya registrada (p. ej. si le ha caducado). No vale presentar el
    token viejo: la WS demuestra quién es firmando con la clave privada de su certificado."""
    datos = request.get_json(silent=True) or {}
    cert, ts, firma = datos.get('certificado_pem'), datos.get('ts'), datos.get('firma')
    if not (isinstance(cert, str) and isinstance(ts, int) and isinstance(firma, str)):
        return jsonify({'error': 'Faltan campos: certificado_pem, ts, firma'}), 400
    conn = bd()
    try:
        estacion = credenciales.obtener(conn, ws_id)
        if estacion is None or not estacion['activa']:
            return jsonify({'error': f'La estación {ws_id} no está registrada'}), 404
        try:
            es_su_certificado = certificados.huella(cert) == estacion['huella_cert']
        except certificados.ErrorCertificado:
            es_su_certificado = False
        # 1. es el certificado del alta, 2. la petición es reciente, 3. tiene su clave privada
        if not (es_su_certificado and abs(time.time() - ts) <= MARGEN_FIRMA
                and certificados.firma_valida(cert, certificados.mensaje_renovacion(ws_id, ts), firma)):
            auditar("AUTH_KO", f"Renovación de token rechazada para {ws_id}", ws_id)
            return jsonify({'error': 'Certificado o firma no válidos'}), 401
        token = credenciales.renovar_token(conn, ws_id)
    finally:
        conn.close()
    auditar("TOKEN_RENOVADO", f"Token nuevo para {ws_id}", ws_id)
    return jsonify({'ws_id': ws_id, 'token': token})


@app.get('/system')
def salud():
    return jsonify({'ok': True})

def preparar_certificado(cert, clave, autogenerar):
    """Comprueba que existe el par TLS del servidor. Si falta y autogenerar es True (nube),
    lo crea: la clave privada nace en el servidor y no sale de él. Devuelve el certificado
    (público) para mostrarlo en el log, que es de donde lo copian los PCs de las estaciones."""
    if not (os.path.exists(cert) and os.path.exists(clave)):
        if not autogenerar:
            sys.exit(f"[REGISTRY] Falta el certificado TLS ({cert} / {clave}). "
                     f"Genéralo con: python WM_Registry/generar_certificado.py")
        from WM_Registry import generar_certificado
        generar_certificado.generar(cert, clave)
        print(f"[REGISTRY] Par TLS nuevo generado en {os.path.dirname(cert)}", flush=True)
    with open(cert, encoding='utf-8') as f:
        return f.read()


if __name__ == '__main__':
    raiz = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    host = os.environ.get('REGISTRY_HOST', '0.0.0.0')   # '::' en Railway (red IPv6/IPv4)
    puerto = int(os.environ.get('REGISTRY_PORT') or os.environ.get('PORT') or 8443)
    cert = os.environ.get('CERT_PATH', os.path.join(raiz, 'certs', 'registry.pem'))
    clave = os.environ.get('KEY_PATH', os.path.join(raiz, 'certs', 'registry.key'))

    # El HTTPS lo hace SIEMPRE el propio Registry. En Railway se publica con un TCP Proxy, que
    # reenvía los bytes sin cifrar ni descifrar nada: el TLS va de extremo a extremo entre el
    # Monitor y el Registry, y el Monitor fija este certificado.
    pem = preparar_certificado(cert, clave, os.environ.get('REGISTRY_AUTOCERT') == '1')
    print("[REGISTRY] Certificado del servidor (cópialo en certs/registry.pem de los PCs de las WS):",
          flush=True)
    print(pem, flush=True)
    app.run(host=host, port=puerto, ssl_context=(cert, clave))
