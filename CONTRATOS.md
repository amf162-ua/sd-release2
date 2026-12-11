# CONTRATOS · Release 2

Acuerdos entre las dos personas para poder trabajar en paralelo. **Si algo de aquí cambia, se avisa y se edita este fichero en el mismo commit.**

Decisiones tomadas: cifrado **Fernet** · credenciales en **tabla de la misma BD SQLite** · identificación de la WS con **certificado autofirmado** · auditoría en **JSON Lines**.

---

## 1. Cifrado (`common/cripto.py`) — se escribe entre los dos

Fernet (AES-128-CBC + HMAC-SHA256 + marca de tiempo). Se justifica en la memoria: cifra y autentica a la vez (un mensaje manipulado no se descifra), gestiona el IV y evita errores típicos como reutilizar un nonce.

| Función | Qué hace |
|---|---|
| `generar_clave() -> str` | Clave Fernet nueva (texto base64) |
| `cifrar(clave: str, datos: dict \| str) -> str` | Devuelve el token Fernet como texto |
| `descifrar(clave: str, token: str) -> dict \| str` | Lanza `ErrorCripto` si la clave o el mensaje no son válidos |
| `derivar_clave(secreto: str) -> str` | SHA-256 del secreto convertido en clave Fernet (para proteger la entrega de la clave de sesión) |

**Clave de sesión:** única por WS, la genera Central al autenticar. Se guarda en memoria y en la BD (columna `clave_sesion`). Revocar = ponerla a NULL.

### Qué va cifrado y cómo

- **Sockets Monitor → Central** (después del AUTH): `ESTADO#<ws_id>#<token_fernet de "OK"|"KO">`. El `ws_id` va en claro para que Central sepa qué clave usar. La respuesta de Central también va cifrada.
- **Kafka**: sobre `{"ws_id": "WS_01", "cifrado": "<token_fernet del JSON original>"}`.
  - Cifrados: `wm-eventos-ws`, `wm-telemetria` (WS → Central), las solicitudes de **riego manual** que el Engine publica en `wm-solicitudes` y los mensajes `tipo=ORDEN` de `wm-central` (Central → Engine).
  - En claro (los leen los FO): `NOTIFICACION` y `ESTADO_RED`.
  - `wm-solicitudes` es mixto (añadido 10/12): las de los FO van en claro; las de una WS van en el sobre. Central toma el `ws_id` del sobre (el de la clave que lo descifra) y fija `origen=ESTACION` y `operator_id=<ws_id>-LOCAL`. Una solicitud **en claro** con `origen` distinto de `FO` se descarta y se registra `ERROR` en auditoría (si no, se saltaría la comprobación del operario).
  - Regla para el consumidor (corregida 30/11): en los topics cifrados, un mensaje **sin** `cifrado`, o que no se puede descifrar, se descarta, se marca `error_comunicacion` y se registra `ERROR` en auditoría. Nunca se procesa en claro.
  - Regla para el productor: sin `clave_sesion` (WS no autenticada o tras un reset) no se publica en los topics cifrados; se registra en el log.
- **Engine**: recibe la clave del Monitor en la respuesta al `HOLA`: `ID#<ws_id>#<clave_sesion>`, o `ID#<ws_id>` si el Monitor aún no está autenticado. Es una conexión local entre contenedores del mismo PC.
  - Cuando la clave cambia (primera autenticación o reautenticación tras un reset), el Monitor envía por ese mismo socket `CLAVE#<clave_sesion>` y el Engine responde `OK`. Tras un reset, `CLAVE#` vacío deja al Engine sin clave.

## 2. Registry (WM_Registry) — API REST sobre HTTPS, puerto 8443

> **Convención (23/11, indicada por el profesor):** una ruta por entidad, sin prefijo `/api/v1`. El Registry usa `/ws` y `/system` igual que la API de Central (son servidores distintos, puertos 8443 y 8080).

Certificado del servidor: autofirmado, lo genera el Registry (en Railway, al arrancar por primera vez, en el volumen `/data/certs`, y lo muestra en el log). El Monitor lo verifica **fijándolo** (`certs/registry.pem`, montado en su contenedor), con `verify_mode=CERT_REQUIRED` y sin comprobar el nombre del host. El HTTPS es siempre del propio Registry: en Railway se publica con un TCP Proxy, que no cifra, así que el TLS va de extremo a extremo. El cliente rechaza cualquier URL que no sea `https://`. El `.pem` no está en Git: cada despliegue tiene el suyo.

Certificado de la WS: el Monitor genera un par RSA y un certificado autofirmado (`CN=<ws_id>`, `O=<ubicación>`). La clave privada nunca sale de la estación.

| Método | Ruta | Cuerpo / cabecera | Respuesta |
|---|---|---|---|
| POST | `/ws` | `{ws_id, ubicacion, certificado_pem}` | `201 {ws_id, token}` (el token solo se muestra ahora) · `409` si ya existe |
| GET | `/ws` | — | Lista (sin secretos) |
| GET | `/ws/{ws_id}` | — | `{ws_id, ubicacion, huella_cert, activa}` o `404` |
| PUT | `/ws/{ws_id}` | `X-Token`, `{ubicacion}` | `200` |
| DELETE | `/ws/{ws_id}` | `X-Token` | `200` (baja: `activa=0`) |
| POST | `/ws/{ws_id}/token` | `{certificado_pem, ts, firma}` | `200 {ws_id, token}` · `401` si el certificado no es el del alta o la firma no vale · `404` si no está registrada |

Tabla en la BD compartida:
`credenciales(ws_id PK, ubicacion, huella_cert, clave_auth, clave_sesion, activa, alta_ts, token_caduca)`
donde `clave_auth = SHA-256(token)`. El token en claro no se guarda.

**Caducidad (añadido 10/12):** el token vale `TOKEN_VIDA_MIN` minutos (variable de `core`; 7 días por defecto). Caducado, CENTRAL responde `KO#TOKEN_CADUCADO` a la `PRUEBA` y el Registry `401`; una sesión ya abierta no se corta. La WS lo renueva con la opción 5 del Monitor: firma `RENOVAR#<ws_id>#<ts>` (RSA-PSS, SHA-256) con la clave privada de su certificado, con un margen de reloj de 5 minutos. El token anterior deja de valer.

Central crea la `Estacion` en memoria la primera vez que una WS registrada se autentica (no hace falta reiniciarla).

## 3. Autenticación Monitor ↔ Central (sockets)

El token no viaja nunca en claro: reto-respuesta con HMAC.

1. Monitor → Central: `AUTH#<ws_id>[#<ip>]`
2. Central → Monitor: `RETO#<nonce aleatorio>` (o `KO#WS_NO_REGISTRADA`)
3. Monitor → Central: `PRUEBA#<ws_id>#<hex(HMAC-SHA256(clave_auth, nonce))>#<salud>`
4. Central → Monitor: `OK#<ws_id>#<clave_sesion cifrada con derivar_clave(clave_auth)>` o `KO#CREDENCIAL_INVALIDA` / `KO#TOKEN_CADUCADO` / `KO#ID_YA_CONECTADO`

Reset de claves (opción en Central): `clave_sesion = NULL`. En el siguiente `ESTADO`, Central responde `KO#REAUTENTICAR`; la WS queda fuera de servicio hasta que el operador use la opción **Reautenticar** del menú del Monitor, que repite los pasos 1-4.

## 4. API_Central (HTTP, puerto 8080, sustituye a `panel_web.py`)

Referencia vigente: el docstring de `WM_Central/api_central.py`. Una ruta por entidad, sin prefijo. CORS abierto para el Front. WM_W envía la cabecera `X-API-Key` (variable de entorno `API_KEY`).

| Método | Ruta | Uso |
|---|---|---|
| GET | `/ws`, `/ws/{id}` | Listado y detalle de estaciones |
| POST | `/ws` | Alta de estación |
| PUT | `/ws/{id}` | `{accion: BLOQUEAR\|ACTIVAR\|RESET_CLAVES}` |
| GET / POST | `/operators`, `/operators/{id}` | Operarios |
| GET / POST | `/irrigations` | Riegos en curso e histórico / iniciar riego desde Central |
| GET | `/weather`, `/weather/{ws_id}` | Clima y alertas |
| PUT | `/weather/{ws_id}` | WM_W: activa alerta `{motivo: "LLUVIA"\|"HELADA", temperatura, ciudad}` |
| DELETE | `/weather/{ws_id}` | WM_W: cancela la alerta |
| GET | `/audit?limite=100`, `/audit/{fecha}` | Auditoría |
| GET | `/system` | Estado técnico y últimos logs |

### Campos nuevos en `Estacion.a_dict()`

| Campo | Tipo | Lo rellena |
|---|---|---|
| `registrada` | bool | Persona 1 |
| `token_activo` | bool (hay `clave_sesion`) | Persona 1 |
| `ciudad` | str \| null | Persona 2 |
| `temperatura` | float \| null | Persona 2 |
| `alerta_clima` | null \| `"LLUVIA"` \| `"HELADA"` | Persona 2 |

### Regla del estado con alerta climática

Banderas independientes: `bloqueada` (orden manual) y `alerta_clima` (WM_W). Al activar una alerta no se corta el riego en curso. Estado visible = FUERA DE SERVICIO si `bloqueada` o (`alerta_clima` y no está regando). Al cancelar la alerta se restaura sin tocar `bloqueada`.

## 5. Auditoría (`common/auditoria.py`)

`registrar(actor, ip, accion, descripcion, **extra)` añade una línea JSON a `/data/auditoria.jsonl`:

```json
{"ts": "2026-11-09T09:40:12+01:00", "actor": "WS_01", "ip": "10.0.0.5", "accion": "AUTH_OK", "descripcion": "Autenticación correcta"}
```

Acciones: `AUTH_OK`, `AUTH_KO`, `REGISTRO`, `TOKEN_RENOVADO`, `BAJA`, `CLAVES_RESET`, `FUGA`, `FUGA_RESUELTA`, `ESTADO_WS`, `BLOQUEO`, `RIEGO_INICIADO`, `RIEGO_FINALIZADO`, `ALERTA_CLIMA`, `ALERTA_CANCELADA`, `ERROR`.
La IP la declara cada PC con `IP_PC` (en su `.env`), porque CENTRAL solo ve la del proxy de Railway: la WS en `AUTH#<ws_id>#<ip>` y en la cabecera `X-IP-Origen` del Registry, y el FO en el campo `ip` de su solicitud en Kafka. Es informativa, nunca interviene en la autenticación. Si falta o no es una IP, se usa la de la conexión.

## 6. Puertos y variables

| Servicio | Puerto interno | En Railway |
|---|---|---|
| Central (sockets) | 5000 | TCP Proxy (host:puerto propio) |
| API_Central | 8080 | Dominio público HTTPS de `core`; red privada `core.railway.internal:8080` |
| Registry (HTTPS) | 8443 | TCP Proxy (el TLS lo hace el propio Registry) |
| Front (Node) | 3000 en local, `PORT` (8080) en Railway | Dominio público HTTPS de `front` |
| Kafka | 9092 interno, 9094 externo | Red privada `kafka.railway.internal:9092`; TCP Proxy del 9094 para los labs |

En los labs, los hosts y puertos públicos de Railway van en `deploy/lab/.env` (ver `DESPLIEGUE.md`).

Variables: `API_KEY`, `OPENWEATHER_KEY`, `API_CENTRAL_URL`, `REGISTRY_URL` (siempre `https://`), `CA_REGISTRY` (ruta del `.pem`), `KAFKA_BROKER`.

## 7. Reparto de tareas

Dos funcionalidades de punta a punta. Cada una toca Registry/Central/Monitor/Front/despliegue, así los dos trabajáis en todo el sistema.

| Iker · registro y acceso seguro | Àlex · clima y alertas |
|---|---|
| Registry, certificados y HTTPS | WM_W y OpenWeather |
| Menú del Monitor (registro, baja, reautenticar) | API_Central (`api_central.py`) y endpoints de alertas |
| `AUTH` con reto-respuesta y claves de sesión | Parada diferida por clima en Central |
| Sockets Monitor ↔ Central cifrados | Kafka Engine ↔ Central cifrado |
| Reset de claves | Auditoría (`auditoria.py` y endpoint) |
| Front: sección de WS (registro, activación, token, operarios) | Front: sección de clima, alertas, mensajes de WM_W y errores |
| Despliegue: Registry (cloud) y composes de WS (lab 2) | Despliegue: Front y API (cloud) y WM_W (lab 1) |

### Reglas de trabajo

- Rama por persona (`iker-registro`, `alex-clima`) y PR pequeños a `main` al menos una vez por semana.
- **Cada PR lo revisa el otro** antes de mezclarse.
- **Cada viernes**, 20 minutos: cada uno explica al otro lo que ha hecho esa semana. Se defiende todo el código, no solo el propio.
- Cada tarea se da por hecha cuando funciona **en Docker**, no solo en local.
- Los prompts de IA que uséis se guardan en `prompts/` según vayáis trabajando, no al final.

### Plan semanal

Entrega: semana del 13/12. Quedan cinco semanas de trabajo.

#### Semana 1 · 9 – 15 nov · Base común

**Juntos (lunes–martes)**
- [X] Etiquetar la R1 (`git tag release1`) y crear las dos ramas
- [X] Escribir `common/cripto.py` con su test (ida y vuelta, clave incorrecta, mensaje manipulado)
- [X] Pedir la API key de OpenWeather (tarda en activarse)
- [X] Comprobar que podéis lanzar el Learner Lab de AWS y reabrir los puertos 5000, 8080, 8443, 9092, 3000 (al final se desplegó en Railway)

**Iker**
- [X] Tabla `credenciales` y su acceso en `common/credenciales.py` (`abrir`, `crear`, `obtener`, `listar`, `dar_de_baja`, `verificar_token`, `actualizar_ubicacion`)
- [X] Esqueleto de WM_Registry y certificado autofirmado del servidor, sirviendo por HTTPS
- [X] `POST` y `GET /ws`, probados con `curl` y con el certificado fijado
- [X] `common/certificados.py` (generar, huella, nombre_comun) y `WM_Registry/generar_certificado.py` (certificado del servidor en `certs/`, la clave fuera de Git)

**Àlex**
- [X] `common/auditoria.py`
- [X] WM_W: consultar OpenWeather para una ciudad y decidir LLUVIA / HELADA / OK
- [X] Ciudades editables en caliente (fichero que se relee y/o menú), consulta cada 4 s

**Hito:** `cripto.py` mezclado en `main`, Registry responde por HTTPS, WM_W imprime el clima de varias ciudades.

#### Semana 2 · 16 – 22 nov · Registro y API

**Iker**
- [X] `PUT` y `DELETE` del Registry con `X-Token`; baja = `activa=0`
- [X] Monitor: generar par RSA + certificado, menú (registrar / baja), llamada HTTPS con certificado fijado
- [X] Dockerfile del Registry; volumen de la BD compartida con Central

**Àlex**
- [X] `api_central.py`: API por recursos (`/ws`, `/operators`, `/irrigations`, `/weather`, `/audit`, `/system`), CORS y `X-API-Key`
- [X] `PUT` y `DELETE /weather/{ws_id}`, `GET /weather` (sustituyen a `/alertas`)
- [X] WM_W notifica la alerta y su cancelación a la API; Dockerfile de WM_W

**Hito:** una WS se registra desde su menú y aparece en la BD. WM_W activa y cancela alertas visibles en `/weather`.

#### Semana 3 · 23 – 29 nov · Seguridad y lógica de clima

**Iker**
- [X] Central: `AUTH` con reto-HMAC; crear la `Estacion` al autenticarse; generar y guardar `clave_sesion`
- [X] Campos `registrada` y `token_activo` en `a_dict()`
- [X] Monitor ↔ Central cifrado (`ESTADO#...`); el Monitor entrega la clave al Engine en `ID#...` y `CLAVE#...`

**Àlex**
- [X] Central: banderas `alerta_clima` y `bloqueada`, regla del estado, denegar riegos nuevos con alerta
- [X] Riego en curso termina con normalidad y luego pasa a fuera de servicio; al cancelar se restaura
- [X] Sobre cifrado en Kafka (`wm-eventos-ws`, `wm-telemetria`, `ORDEN`); Engine cifra y descifra
- [X] Campos `ciudad`, `temperatura`, `alerta_clima` en `a_dict()`

**Hito:** una WS registrada se autentica y todo su tráfico va cifrado. Una alerta de clima deja la WS fuera de servicio sin cortar el riego.

#### Semana 4 · 30 nov – 6 dic · Reset, Front, auditoría y despliegue

**Iker**
- [X] Reset de claves: conectar con `PUT /ws/{id}` (`RESET_CLAVES`) de la API de Central y botón; opción **Reautenticar** del Monitor
- [X] Llamadas a `auditoria.registrar` en registro, autenticación y reset
  - `REGISTRO`, `BAJA` y `AUTH_KO` en el Registry; `AUTH_OK`/`AUTH_KO`, `ERROR` (ESTADO no descifrable) y `CLAVES_RESET` en Central.
- [X] Front (Node): estructura y sección de WS
  - `WM_Front/`: Express sirve `public/` y hace de intermediario con API_Central (añade la `X-API-Key`; solo deja pasar los GET y `PUT /ws/{id}`). Estaciones con estado, registrada, token activo y botones Bloquear/Activar/Reset claves; operarios. Dockerfile y servicio `front` en `deploy/cloud/compose.yml` (puerto 3000).
  - Hecho después por Àlex (10/12): orden a **todas** las WS, **iniciar riego** desde Central y **altas** (estaban en el panel de la R1), con `POST` en la lista blanca de `server.js`.
- [X] Despliegue: Registry en cloud, `compose.ws.yml` actualizado (lab 2)
  - Monitor con menú (`stdin_open`/`tty`), volumen de identidad por WS y `registry.pem` montado. Probado en local. El cloud pasó de AWS a **Railway** (10/12): el Registry va en el servicio `core` y se publica con un TCP Proxy; genera su certificado en el volumen y sirve HTTPS propio. Guía en `DESPLIEGUE.md`.

**Àlex**
- [X] Front (Node): sección de clima, alertas, mensajes de WM_W y errores
- [X] Llamadas a `auditoria.registrar` en alertas, riegos y fugas; `GET /audit`
- [X] Despliegue: Front y API en cloud, `compose.fo.yml` y WM_W en lab 1
  - Cloud en **Railway**: servicios `core` (`Dockerfile.railway`: Registry + CENTRAL + API, volumen `/data`), `kafka` (`apache/kafka:4.3.1`) y `front`. El Front llama a la API por la red privada (`core.railway.internal`).
- [ ] Si sobra tiempo: SSL/TLS en Kafka (opcional del enunciado)

**Hito:** todo funciona por separado desplegado en su sitio.

#### Semana 5 · 7 – 13 dic · Integración y memoria (juntos)

**Reparto final (acordado el 10/12)**

**Iker**
- [X] Prueba de punta a punta contra Railway, parte de seguridad: S1–S7 de `DESPLIEGUE.md` (10/12)
- [X] Capturas de S1–S4 y del panel, en la memoria (11/12)
- [X] Memoria: Registry y certificados, HTTPS (también por el TCP Proxy), AUTH con HMAC, cifrado de sockets y clave del Engine, reset de claves, Front (intermediario con la API Key), Docker de las WS y CI/CD
- [X] Memoria: justificación del cifrado (Fernet, HMAC, certificado fijado)
- [X] Memoria: portada e índice (actualizar el índice cuando esté la parte de Àlex)
- [X] Arreglos salidos de las pruebas: WM_W reenvía el clima en cada consulta (CENTRAL lo perdía al reiniciarse) y rejilla del panel en pantallas anchas

**Àlex**
- [ ] Prueba de punta a punta: B1–B10, W1–W2 y R1–R5 de `DESPLIEGUE.md`
  - Hechas por Iker (10 y 11/12): B1–B3, B5–B9, W1–W2 y R1–R5. Faltan B4, B10, S8 y R6.
- [ ] Capturas de B1–B10, W1–W2 y R1–R5 (las de R1 las tiene Iker)
- [ ] Memoria: WM_W y OpenWeather, API_Central, lógica del clima, Kafka cifrado, auditoría, su parte del Front y despliegue en Railway
- [ ] Sus prompts en `prompts/prompts.txt` (sección propia)
- [ ] Repasar el código de Iker (Registry, AUTH, cifrado de sockets, Monitor, Front)

**Juntos**
- [ ] Montaje de la memoria: guía de despliegue a partir de `DESPLIEGUE.md` (la portada ya está)
- [ ] Decidir si se borran `WM_Central/panel_web.py` y `panel.html` (panel de la R1 sin uso)
- [ ] Comprobar en un PC del laboratorio que hay salida a los puertos de Railway (47230, 11814 y 51413): `eduroam` los bloquea
- [ ] Ensayo completo de la demo en el laboratorio
- [ ] Repaso cruzado: cada uno explica al otro su parte

Si la prueba encuentra un fallo, quien lo encuentre lo arregla en su rama con su PR.

**Seguimiento de la semana**

- [ ] Despliegue completo: cloud (Railway), lab 1 y lab 2, y ensayo del guion de la demo
  - Cloud desplegado y verificado en Railway (10/12). Probado desde el PC de Iker (11/12); falta la prueba completa desde los labs.
- [X] CI en GitHub Actions (tests y build de las imágenes) y CD de Railway, que espera a que pase el CI
- [X] Volver a registrar una WS tras darla de baja (`credenciales.crear` reactiva la fila con un token nuevo)
- [X] Probar los escenarios: registro, auth fallida, reset de claves, alerta de clima con riego en curso, cambio de ciudad en caliente
- [ ] Capturas del sistema integrado
- [ ] Memoria: portada, componentes, código, guía de despliegue, justificación del cifrado, capturas y prompts (cada uno redacta su funcionalidad desde la semana 4)
- [ ] Repasar entre los dos todos los módulos; cada uno debe poder explicar cualquier línea

**Plan B si se retrasa algo:** lo que se puede recortar sin perder puntos esenciales es SSL en Kafka y la prueba de posesión de la clave privada. Lo que no se puede recortar es cifrado, reset de claves, auditoría, Registry por HTTPS y el despliegue completo.
