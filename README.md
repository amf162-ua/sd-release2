# Water Management Network · Sistemas Distribuidos 26/27 · Release 2

Simulación de una red de estaciones de riego gestionada desde una central. Usa **sockets TCP**
con protocolo propio `<STX><DATA><ETX><LRC>`, **Kafka** para el streaming de eventos, **SQLite**
para la persistencia, **API REST** (API_Central y WM_Registry), un **panel web** en Node.js y
**Docker** para desplegar todos los módulos.

La Release 2 añade sobre la R1:
- **WM_W**, la oficina meteorológica: consulta OpenWeather y deja fuera de servicio las estaciones con lluvia o helada.
- **WM_Registry**: alta y baja de estaciones por **HTTPS** con certificado fijado.
- **Seguridad**: autenticación por reto-respuesta HMAC, **cifrado simétrico** (Fernet) de todo el tráfico entre CENTRAL y las estaciones, reset de claves y **auditoría** estructurada.
- **API_Central** y un **Front** web que la consume.

Despliegue: **Railway** (CENTRAL + API + Registry + BD, Kafka y Front) y PCs del laboratorio
para las estaciones (WS), los operarios (FO) y WM_W.

> 📘 **[GUIA.md](GUIA.md)**: cómo funciona el sistema y por qué está hecho así.
> 🚀 **[DESPLIEGUE.md](DESPLIEGUE.md)**: pasos del despliegue y guion de la demostración.
> 🤝 **[CONTRATOS.md](CONTRATOS.md)**: contratos entre módulos (cifrado, Registry, AUTH, API, auditoría) y reparto del trabajo.

---

## Estructura

```text
sd-release2/
├── common/                  Código compartido
│   ├── protocolo.py         Tramas <STX><DATA><ETX><LRC>, ACK/NACK, ENQ/EOT
│   ├── kafka_utils.py       Tópicos, productor/consumidor con reconexión y sobre cifrado
│   ├── estados.py           Estados de una WS y motivos de fin de riego
│   ├── cripto.py            Cifrado simétrico Fernet (cifrar, descifrar, derivar_clave)
│   ├── auth.py              Reto-respuesta HMAC, ESTADO cifrado y entrega de la clave al Engine
│   ├── credenciales.py      Tabla credenciales (token guardado como SHA-256, clave de sesión)
│   ├── certificados.py      Par RSA y certificado autofirmado de cada WS
│   ├── identidad.py         Identidad persistente de la WS (clave, certificado y token)
│   ├── registry_cliente.py  Cliente HTTPS del Registry con el certificado fijado
│   └── auditoria.py         Log de auditoría en JSON Lines
├── WM_Central/              CENTRAL (cloud)
│   ├── WM_Central.py        Sockets con los Monitores, Kafka, AUTH, reset de claves, clima
│   ├── api_central.py       API_Central: REST por entidades (/ws, /operators, /irrigations, /weather, /audit, /system)
│   ├── database.py          SQLite: estaciones, operarios e histórico de riegos
│   ├── panel_web.py, panel.html   Panel de la R1 (sustituido por API_Central y WM_Front)
│   └── Dockerfile           Para el ensayo local
├── WM_Registry/             Registry (cloud)
│   ├── registry.py          API REST /ws por HTTPS (alta, consulta, cambio y baja)
│   ├── generar_certificado.py  Par TLS del servidor
│   └── Dockerfile           Para el ensayo local
├── WM_Front/                Panel web (cloud): Express + página estática
│   ├── server.js            Sirve la página e intermedia con API_Central (añade la X-API-Key)
│   ├── public/              index.html, app.js, estilos.css
│   └── Dockerfile
├── WM_W/                    Oficina meteorológica (PC LAB 1)
│   ├── WM_W.py, ciudades.txt
│   └── Dockerfile
├── WM_WS/                   Estación de riego (PC LAB 2)
│   ├── WM_WS_M.py           Monitor: menú del Registry, AUTH con CENTRAL, salud del Engine
│   ├── registro_ws.py       Acciones del menú (registrar, baja, estado)
│   ├── WM_WS_E.py           Engine: electroválvula, caudalímetro y menú de la estación
│   └── Dockerfile           Una imagen para Monitor y Engine
├── WM_FO/                   Operario de campo (PC LAB 1)
│   ├── WM_FO.py, servicios.txt
│   └── Dockerfile
├── Dockerfile.railway       Servicio core de Railway: Registry + CENTRAL + API en un contenedor
├── deploy/
│   ├── cloud/compose.yml    Ensayo local de la parte cloud (Kafka, CENTRAL, Registry, Front)
│   └── lab/                 compose.ws.yml (estaciones), compose.fo.yml (operarios), compose.w.yml (WM_W)
├── tests/                   Tests con pytest
├── .github/workflows/ci.yml CI: tests y construcción de las imágenes en cada push
├── requirements.txt
├── README.md · GUIA.md · DESPLIEGUE.md · CONTRATOS.md · Nombres.txt
└── prompts/                 Prompts de IA utilizados
```

---

## Arquitectura

```text
                ┌────────────────────────── Railway ───────────────────────────┐
                │  core  (un contenedor, volumen /data)                           │
   PC LAB 2     │  ┌──────────────┐  ┌─────────────┐  ┌────────────┐            │
 ┌───────────┐  │  │ WM_Registry  │  │ WM_Central  │  │ API_Central│◄─────┐     │
 │ WM_WS_M   │──HTTPS (TCP Proxy)─►│  │ sockets     │  │ :8080      │      │     │
 │           │──sockets cifrados──────►│ :5000       │  └─────▲──────┘      │     │
 │  ▲ sockets│  │  └──────┬───────┘  └──────┬──────┘        │  red      ┌──┴───┐ │
 │  ▼        │  │         └── SQLite /data ─┘               │  privada  │Front │ │
 │ WM_WS_E   │──Kafka (sobre cifrado)───► kafka              │           │:8080 │ │
 └───────────┘  │                         ▲                 │           └──▲───┘ │
                └─────────────────────────┼─────────────────┼──────────────┼─────┘
   PC LAB 1                               │ Kafka           │ HTTPS        │ HTTPS
 ┌───────────┐                            │                 │              │
 │ WM_FO     │────────────────────────────┘                 │         navegador
 │ WM_W      │──────────── PUT/DELETE /weather (X-API-Key) ─┘
 └───────────┘
```

| Enlace | Tecnología | Seguridad | Para qué |
|---|---|---|---|
| WS_M → Registry | HTTPS (REST) | TLS de extremo a extremo con certificado **fijado** | Alta y baja de la WS; recibe su token |
| WS_M ↔ CENTRAL | Sockets | Reto-respuesta HMAC; después todo cifrado con la clave de sesión | Autenticación y estado de salud (latido cada 2 s) |
| WS_E ↔ WS_M | Sockets (local) | — | ID del Engine, su clave de sesión y su salud cada segundo |
| WS_E ↔ CENTRAL | Kafka | Sobre cifrado `{"ws_id", "cifrado"}` | Órdenes, solicitudes de riego manual, eventos de riego y telemetría |
| FO ↔ CENTRAL | Kafka | En claro (no lo exige el enunciado) | Solicitudes y notificaciones |
| WM_W → API_Central | HTTPS (REST) | Cabecera `X-API-Key` | Alertas de clima y su cancelación |
| Front → API_Central | HTTP por la red privada de Railway | El Front añade la `X-API-Key`; el navegador nunca la ve | Panel de monitorización |

### Seguridad

- **Registro:** el Monitor genera su par RSA y un certificado autofirmado (`CN=<ws_id>`); la clave privada no sale de la estación. El Registry devuelve un **token** que solo se entrega una vez y guarda solo su **SHA-256**. El token **caduca** a los `TOKEN_VIDA_MIN` minutos (7 días por defecto) y se renueva desde el Monitor firmando con la clave privada de la estación.
- **Autenticación (sockets):** `AUTH#<ws_id>` → `RETO#<nonce>` → `PRUEBA#<ws_id>#<HMAC(SHA-256(token), nonce)>#<salud>` → `OK#<ws_id>#<clave_sesion cifrada>`. El token nunca viaja.
- **Cifrado:** clave **Fernet** única por WS y por sesión. Cifra el `ESTADO` de los sockets (y su respuesta) y el sobre de Kafka. Un mensaje en claro o con otra clave se descarta y queda en auditoría.
- **Reset de claves:** desde el panel; la WS queda sin clave (y su Engine también, con `CLAVE#` vacío) hasta que el operador elige **Reautenticar** en el Monitor.
- **Auditoría:** `/data/auditoria.jsonl`, un evento JSON por línea con fecha, actor, IP, acción y descripción.

Detalle completo en [CONTRATOS.md](CONTRATOS.md).

### Protocolo de sockets

Cada mensaje viaja como `<STX>CODIGO#campo1#...<ETX><LRC>` (LRC = XOR de los bytes de DATA). Quien
recibe responde `ACK` si el LRC es correcto o `NACK` para que se reenvíe (hasta 3 veces). La conexión
empieza con `ENQ`/`ACK` y termina con `EOT`.

| Origen → destino | Petición | Respuesta |
|---|---|---|
| Monitor → CENTRAL | `AUTH#<ws_id>[#<ip>]` | `RETO#<nonce>` o `KO#WS_NO_REGISTRADA` |
| Monitor → CENTRAL | `PRUEBA#<ws_id>#<hmac>#<OK\|KO>` | `OK#<ws_id>#<clave cifrada>`, `KO#CREDENCIAL_INVALIDA`, `KO#TOKEN_CADUCADO` o `KO#ID_YA_CONECTADO` |
| Monitor → CENTRAL | `ESTADO#<ws_id>#<Fernet({"salud"})>` (al cambiar y cada 2 s) | `OK#<Fernet({"resultado":"OK"})>`, `KO#REAUTENTICAR` o `KO#MENSAJE_NO_VALIDO` |
| Engine → Monitor | `HOLA` | `ID#<ws_id>[#<clave_sesion>]` |
| Monitor → Engine | `CLAVE#<clave_sesion>` (cuando cambia; vacía = reset) | `OK` |
| Monitor → Engine | `SALUD` (cada segundo) | `OK` o `KO` |

### Tópicos de Kafka

| Tópico | Productor → consumidor | Contenido |
|---|---|---|
| `wm-solicitudes` | FO, WS_E (riego manual) → CENTRAL | Petición de riego (la de los FO en claro; la de la WS, cifrada) |
| `wm-central` | CENTRAL → WS_E, FO | `ORDEN` (cifrada) para los Engines; `NOTIFICACION` y `ESTADO_RED` (en claro) para los operarios |
| `wm-eventos-ws` | WS_E → CENTRAL | `RIEGO_INICIADO`, `RIEGO_FINALIZADO`… (cifrados) |
| `wm-telemetria` | WS_E → CENTRAL, FO | Caudal y volumen cada segundo (cifrada) |

### Estados de una WS

| Estado | Color | Cuándo |
|---|---|---|
| `DISPONIBLE` | Verde | Conectada, sana, no bloqueada y sin riego |
| `REGANDO` | Verde parpadeando | Riego en curso (caudal, volumen, tiempo y operario) |
| `FUGA` | Rojo | El Engine responde KO (fuga) o no responde (avería) |
| `FUERA_SERVICIO` | Naranja | Bloqueada por CENTRAL, con las claves revocadas o con alerta de clima (un riego en curso termina con normalidad) |
| `DESCONECTADA` | Gris | El Monitor no está conectado a CENTRAL |

---

## Uso de cada módulo

```bash
python WM_Central/WM_Central.py [<puerto_sockets>] [<ip_broker>] [<puerto_broker>] [--panel 8080] [--db ruta]
python WM_Registry/registry.py                      # variables: DB_PATH, CERT_PATH, KEY_PATH, REGISTRY_PORT
python WM_WS/WM_WS_M.py <puerto_engine> <ip_central> <puerto_central> <ws_id> [<ubicación>] \
       --registry https://<host>:<puerto> --ca certs/registry.pem [--identidad carpeta]
python WM_WS/WM_WS_E.py <ip_broker> <puerto_broker> <ip_monitor> <puerto_monitor>
python WM_FO/WM_FO.py <ip_broker> <puerto_broker> <id_operador> [<fichero_servicios>]
python WM_W/WM_W.py [<url_api_central>] [<fichero_ciudades>]   # variables: API_KEY, OPENWEATHER_KEY
cd WM_Front && npm start                             # variables: API_CENTRAL_URL, API_KEY
```

En el despliegue no se lanzan a mano: Railway y los composes de [deploy/](deploy/) los arrancan con
estos argumentos, tomando direcciones y claves de las variables de entorno y del fichero `.env`.

**Menú del Monitor:** `1` registrar en el Registry · `2` dar de baja · `3` ver estado · `4` reautenticar · `5` renovar token.
**Menú del Engine:** `r <seg>` riego manual · `p` parar · `k` simular fuga · `o` fuga resuelta · `c` simular cambio de clave · `e` estado.
**Menú del operario:** `1` solicitar riego · `2` ver estaciones y últimos riegos · `3` fichero de servicios · `0` salir.
**Panel (Front):** estaciones en tiempo real con registro y token, órdenes a una o a todas las WS (regar, bloquear, activar, reset de claves), altas, operarios, clima y alertas, mensajes de WM_W, errores y auditoría.

**Datos iniciales** (BD vacía): operarios `OP_01` … `OP_04` y estaciones `WS_01` (Parque de El Palmeral)
y `WS_02` (Jardines de Canalejas). Para conectarse, cada WS tiene que **registrarse en el Registry** desde
el menú de su Monitor; sin credenciales, CENTRAL la rechaza.

---

## Despliegue

Paso a paso y con el guion de la demostración en **[DESPLIEGUE.md](DESPLIEGUE.md)**. Resumen:

| Dónde | Qué | Cómo |
|---|---|---|
| Railway | `core` (Registry + CENTRAL + API + SQLite), `kafka` y `front` | Desde el repositorio (`main`); `core` con `Dockerfile.railway` |
| PC LAB 2 | WS_01 y WS_02 (Monitor + Engine) | `deploy/lab`: `.env` con los endpoints de Railway, `certs/registry.pem` y `docker compose -f compose.ws.yml up -d` |
| PC LAB 1 | fo1, fo2 y WM_W | `deploy/lab`: `docker compose -f compose.fo.yml up -d` y `docker compose -f compose.w.yml up -d` |

Para ensayar la parte cloud en un solo PC: `deploy/cloud/compose.yml` (ver DESPLIEGUE.md).

### CI/CD: GitHub → Railway

- **CI** ([.github/workflows/ci.yml](.github/workflows/ci.yml)): en cada push y en cada PR a `main`
  pasa los tests (pytest) y construye, sin publicarlas, todas las imágenes Docker que se usan.
- **CD**: Railway despliega `core` y `front` automáticamente al llegar cambios a `main`, **solo si el CI
  ha pasado** (opción de esperar a los checks de GitHub). Así un cambio que rompe los tests no llega a producción.
