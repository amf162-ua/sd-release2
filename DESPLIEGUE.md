# Despliegue — Release 2

## Escenario

- **Cloud (Railway):** servicio `core` (`WM_Central` + `API_Central` + `WM_Registry` en `Dockerfile.railway`, BD SQLite persistida en volumen `/data`), servicio `kafka` y servicio `front` (`WM_Front` en `WM_Front/Dockerfile`).
- **PC LAB 1:** operarios (`WM_FO`: `fo1`, `fo2`) y oficina meteorológica (`wm-w`).
- **PC LAB 2:** estaciones de riego (`WM_WS_M` + `WM_WS_E`: `ws1-*`, `ws2-*`).

Todo corre en Docker. Para entender cómo funciona cada módulo, consulta [GUIA.md](GUIA.md). Para los contratos entre módulos, consulta [CONTRATOS.md](CONTRATOS.md).

> **Seguridad:** no subas el fichero `.env` con claves o proxies reales al repositorio. Mantén `.env` en `.gitignore` y sube únicamente `deploy/lab/.env.example` con valores de plantilla. Cada PC de laboratorio debe disponer de su propio `.env` local. En el `.env` real, las URLs deben escribirse limpias, sin corchetes ni paréntesis de Markdown.

## 1. Railway: servicios `core`, `kafka` y `front`

### 1.1. Servicios del proyecto

1. **Servicio `kafka`:** imagen `apache/kafka:4.3.1` (versión fija, no `latest`), con volumen para los datos. Dos *listeners*: el interno `kafka.railway.internal:9092` (lo usa `core` por la red privada) y el externo en el puerto 9094, publicado con un TCP Proxy (`<PROXY_KAFKA_HOST>:<PROXY_KAFKA_PORT>`) para los PCs del laboratorio. El 9092 **no** se publica: desde fuera no serviría.

2. **Servicio `core`:** construido desde la raíz del repositorio con `Dockerfile.railway`. Arranca `WM_Registry`, `WM_Central` y `API_Central`.
   - Monta un **volumen persistente** en `/data` para conservar la base de datos SQLite (`water_management.db`) entre reinicios y despliegues.
   - Dispone de un **dominio público HTTPS** (`https://<tu-dominio-core>.up.railway.app`) que apunta a `API_Central`.
   - Configura los TCP Proxies de `core`:
     - Sockets de `WM_Central` (`:5000`) → `<PROXY_CENTRAL_HOST>:<PROXY_CENTRAL_PORT>`.
     - Registry (`:8443`) → `<PROXY_REGISTRY_HOST>:<PROXY_REGISTRY_PORT>`. El TCP Proxy **no cifra**: reenvía los bytes tal cual, así que el HTTPS lo hace el propio Registry, de extremo a extremo con el Monitor.
   - **Certificado del Registry:** la primera vez que arranca `core`, el Registry genera su par en el volumen (`/data/certs/registry.key` y `registry.pem`) y **muestra el certificado en el log** (*Certificado del servidor…*). La clave privada no sale nunca del volumen. Copia ese bloque (de `-----BEGIN CERTIFICATE-----` a `-----END CERTIFICATE-----`, ambas incluidas) para el paso 2.1 bis. Mientras no se borre el volumen, el certificado no cambia.
   - **No** definas `REGISTRY_TLS=0` en las variables de Railway: el Registry ya no lo admite, siempre sirve HTTPS.
   - Configura las variables necesarias, incluida `API_KEY` (la misma en `core`, `front` y el `.env` de laboratorio) y la configuración de BD/servicios.

3. **Servicio `front`:** desplegado desde la raíz del repositorio con `RAILWAY_DOCKERFILE_PATH=WM_Front/Dockerfile`.
   - Variables:
     - `API_CENTRAL_URL=http://core.railway.internal:8080` (red privada de Railway: el Front habla con la API sin salir a internet)
     - `API_KEY=<clave-compartida>`
   - En **Settings → Networking → Generate Domain**, genera el dominio público del panel web (`https://<tu-dominio-front>.up.railway.app`).

### 1.2. Comprobaciones

- **Panel:** `https://<tu-dominio-front>.up.railway.app`
- **API / Auditoría:** `https://<tu-dominio-core>.up.railway.app/ws` y `https://<tu-dominio-core>.up.railway.app/audit`. Los `GET` no piden clave; los `PUT`, `POST` y `DELETE` necesitan la cabecera `X-API-Key`.
- **Registry:** en el log de `core` debe aparecer `Running on https://…:8443` (con **https**).

## 2. PC de estaciones (PC LAB 2)

### 2.1. Preparar el fichero `.env`

Desde PowerShell, en el directorio `sd-release2\deploy\lab`:

```powershell
cd sd-release2\deploy\lab
copy .env.example .env
```

Rellena `deploy/lab/.env` con los endpoints de Railway y las claves reales:

```dotenv
# Sockets de WM_Central (TCP Proxy :5000 en Railway)
CENTRAL_HOST=<PROXY_CENTRAL_HOST>
CENTRAL_PORT=<PROXY_CENTRAL_PORT>

# Kafka externo (TCP Proxy en Railway)
KAFKA_HOST=<PROXY_KAFKA_HOST>
KAFKA_PORT=<PROXY_KAFKA_PORT>

# API_Central pública en Railway (HTTPS)
API_CENTRAL_URL=https://<tu-dominio-core>.up.railway.app

# Registry (TCP Proxy :8443 en Railway)
REGISTRY_HOST=<PROXY_REGISTRY_HOST>
REGISTRY_PORT=<PROXY_REGISTRY_PORT>
REGISTRY_URL=https://<PROXY_REGISTRY_HOST>:<PROXY_REGISTRY_PORT>
CA_REGISTRY=/app/certs/registry.pem

# Claves
API_KEY=<clave-compartida>
OPENWEATHER_KEY=<vuestra-api-key-openweather>

# IP de ESTE PC en la red (ipconfig): es la que sale en la auditoría
IP_PC=<ip-de-este-pc>
```

Escribe los hosts tal cual (`shuttle.proxy.rlwy.net`), sin `http://` ni corchetes. `REGISTRY_URL` **tiene que empezar por `https://`**: el Monitor rechaza cualquier otra cosa, porque con `http://` el token viajaría en claro.

### 2.1 bis. Certificado del Registry

Crea `sd-release2/certs/registry.pem` y pega dentro el certificado que mostró el log de `core` (paso 1.1). Es el certificado que el Monitor **fija**: si no coincide con el del Registry, el registro falla con *WM_Registry no responde*, que es justo la protección contra un Registry falso. Este fichero ya no está en Git: cada despliegue tiene el suyo.

### 2.2. Construir y arrancar

```powershell
docker compose -f compose.ws.yml build
docker compose -f compose.ws.yml up -d
```

### 2.3. Registrar las estaciones

Entra en el monitor de la primera estación:

```powershell
docker attach ws1-monitor
```

Pulsa Enter para mostrar el menú y selecciona `1` (**Registrar en el Registry**). Para salir sin detener el contenedor, pulsa `Ctrl+P` y después `Ctrl+Q`. Repite el proceso con `ws2-monitor` si se utiliza `WS_02`.

Si el Monitor dice *ya está registrada (hay token guardado)* pero CENTRAL la rechaza con `WS_NO_REGISTRADA`, el token es de otra base de datos (por ejemplo, tras borrar el volumen de `core`). Limpia la carpeta de identidad del contenedor y registra de nuevo:

```powershell
docker exec ws1-monitor sh -c "rm -rf /app/identidad/*"
```

La identidad de cada estación (clave privada, certificado y token) se guarda en su volumen (`ws1-identidad`, `ws2-identidad`). Sobrevive a `down` y a `up --build`; solo se borra con `docker compose down -v` o limpiando `/app/identidad/*`.

## 3. PC de operarios y clima (PC LAB 1)

Utiliza el mismo `deploy/lab/.env`, con `API_CENTRAL_URL`, `KAFKA_HOST`, `KAFKA_PORT`, `API_KEY` y `OPENWEATHER_KEY`.

Construye y arranca `WM_W` y `WM_FO`:

```powershell
docker compose -f compose.w.yml up -d --build
docker compose -f compose.fo.yml build --no-cache
docker compose -f compose.fo.yml up -d
```

## 4. Pantallas y acceso a los procesos

| Pantalla / proceso | Dónde o comando | Tipo |
|---|---|---|
| Panel de CENTRAL (front) | `https://<tu-dominio-front>.up.railway.app` | Navegador |
| Logs de core / front / kafka | Pestaña **Logs** en Railway | Lectura |
| Monitor WS_01 | `docker attach ws1-monitor` | Menú |
| Engine WS_01 | `docker attach ws1-engine` | Menú |
| Operario OP_01 | `docker attach fo1` | Menú |
| Operario OP_02 | `docker logs -f fo2` | Lectura (fichero de servicios) |
| WM_W | `docker attach wm-w` | Menú (ciudades) |

### Reglas de `docker attach`

- Al entrar, pulsa Enter para mostrar el menú.
- Para salir sin apagar el contenedor: `Ctrl+P` y después `Ctrl+Q`.
- `Ctrl+C` detiene el contenedor (sirve para simular un crash).
- Para volver a arrancarlo y entrar: `docker start -ai <nombre>`.

### Opciones de los menús

- **Monitor:** `1` registrar · `2` dar de baja · `3` ver estado · `4` reautenticar · `5` renovar token.
- **Engine:** `r 10` riego manual · `p` parar · `k` simular fuga · `o` fuga resuelta · `c` simular cambio de clave · `e` estado.
- **Operario:** `1` pedir riego · `2` ver estaciones y últimos riegos · `3` fichero de servicios · `0` salir.
- **Panel (front), por estación:** Bloquear · Activar · Reset claves (cuando tiene token activo).

## 5. Guion de la demostración

### 5.1. Funcionamiento base

| # | Qué pide la guía | Qué hacer | Qué se ve |
|---|---|---|---|
| B1 | Todo arranca y funciona sin interacción | `docker logs -f fo2` | Riegos: recibida → apertura → AUTORIZADA → telemetría → RESUMEN. También puede verse una denegación si la WS no existe o no está disponible. Para repetir: `docker restart fo2`. |
| B2 | Al reiniciar CENTRAL, carga las WS de la BD | Reiniciar el servicio `core` en Railway | Las WS pasan a desconectadas y, en segundos, se reautentican y vuelven a estar disponibles. |
| B3 | Riego pedido por un FO | `docker attach fo1` → `1` → `WS_01` → `20` | En el panel, la estación aparece REGANDO con caudal, volumen y operario. |
| B4 | Validar disponibilidad | Durante B3, `fo1` pide `WS_01` de nuevo | DENEGADA (estación ya ocupada / regando). |
| B5 | Riego desde la propia WS | En Engine: `r 15` y después `p` | Operario `WS_01-LOCAL`; finaliza con motivo `PARADA_MANUAL`. |
| B6 | Órdenes de CENTRAL | En el panel: Bloquear → Activar en una estación | Pasa a `FUERA_SERVICIO` (corta el riego si estaba regando) y vuelve a `DISPONIBLE` al activar. |
| B7 | Fuga detectada por la WS | Con WS_01 regando, en Engine: `k` | Riego cortado, estado FUGA y motivo fuga. `o` → vuelve a DISPONIBLE. |
| B8 | Autenticación con denegación | Ver S2 | — |
| B9 | Operario no registrado | `OP_99` (sección 6) | DENEGADA por operario no dado de alta. |
| B10 | El FO ve todas las WS | En `fo1`: `2` | Estado de todas las estaciones y últimos riegos. |

### 5.2. Seguridad (Release 2)

| # | Qué se demuestra | Qué hacer | Qué se ve |
|---|---|---|---|
| S1 | Registro en el Registry | Crear una WS nueva (sección 6) → menú `1` | Registrada correctamente y autenticada en CENTRAL. |
| S2 | Autenticación fallida | Alterar el token local en una WS de prueba y reiniciar su monitor | CENTRAL rechaza la autenticación (`CREDENCIAL_INVALIDA`) y registra el evento en auditoría. |
| S3 | Tráfico cifrado | Con una WS regando, desde un PC del lab: `docker run --rm apache/kafka:4.3.1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server <PROXY_KAFKA_HOST>:<PROXY_KAFKA_PORT> --topic wm-telemetria` (salir con Ctrl+C) | Payload cifrado (`{"ws_id": ..., "cifrado": "..."}`), ilegible sin la clave de sesión. |
| S4 | Reset de claves | En el panel: Reset claves en WS_01 | Se revoca la clave de sesión y la WS pasa a `FUERA_SERVICIO` (naranja); en Monitor, opción `4` para reautenticar y recuperar el estado activo. |
| S5 | Mensajes no descifrables | En Engine: `c` | CENTRAL avisa de mensajes no comprensibles. Pulsar `c` otra vez → se recupera. |
| S6 | Auditoría | Consultar `/audit` en la API de core o la pestaña de auditoría del panel | Eventos con fecha, actor, IP, acción y descripción. |
| S7 | Baja en el Registry | En Monitor: `2` | Estación dada de baja; ya no puede autenticarse. |
| S8 | Token caducado | Antes de la demo, `TOKEN_VIDA_MIN=2` en `core` (Railway). Registrar una WS nueva, esperar 2 min y `docker restart ws3-monitor`. Después, opción `5` | CENTRAL rechaza con `TOKEN_CADUCADO` (log y auditoría). Al renovar, se autentica sola en unos segundos. La variable solo afecta a los tokens emitidos o renovados desde entonces; al acabar, quitarla. |

### 5.3. Clima (WM_W)

| # | Qué hacer | Qué se ve |
|---|---|---|
| W1 | `docker attach wm-w` → cambiar la ciudad de WS_01 a una con lluvia o helada | En ≤ 4 s: alerta en WM_W y estado adverso en CENTRAL. Si estaba regando, termina y luego pasa a fuera de servicio. |
| W2 | Volver a una ciudad con buen tiempo | Alerta cancelada; WS_01 vuelve a estar disponible (salvo bloqueo manual). |

### 5.4. Resiliencia (caídas abruptas)

`docker stop` y `Ctrl+C` simulan caídas abruptas. En Railway, el Registry y CENTRAL van en el mismo contenedor (`core`), pero sus caídas son independientes (`deploy/cloud/arranque_core.sh`): si cae el Registry, un vigilante lo vuelve a arrancar a los `REGISTRY_REINICIO` segundos (20 por defecto) y CENTRAL sigue en marcha (R6). Si cae CENTRAL, el contenedor termina y Railway lo reinicia entero (R4). API_Central es un hilo del proceso de CENTRAL, así que cae con ella.

| # | Qué cae | Qué hacer | Qué se ve | Al volver |
|---|---|---|---|---|
| R1 | Monitor | Durante un riego: `docker stop ws1-monitor` | CENTRAL marca la WS desconectada en ≤ 6 s. | `docker start ws1-monitor` → se reautentica solo → disponible. |
| R2 | Engine | Durante un riego: `docker stop ws1-engine` | Fuga/avería en ≤ 3 s; el FO recibe resumen. | `docker start ws1-engine` → envía estado final con motivo AVERIA. |
| R3 | Operario | `fo1` pide 20 s y se pulsa `Ctrl+C` | El riego sigue en el panel. | `docker start -ai fo1` → `RESULTADO DE UN SERVICIO ANTERIOR`. |
| R4 | CENTRAL (core) | Reiniciar/detener `core` en Railway | Panel: API_Central no disponible; Monitor: Imposible conectar con WM_Central. | Al volver `core`, las WS se reautentican con clave nueva. |
| R5 | Kafka | Reiniciar/detener `kafka` en Railway | Avisos de conexión perdida con el broker. | Al volver Kafka, se restablece el flujo sin reiniciar los clientes. |
| R6 | WM_Registry | Durante un riego: `railway ssh --service core` y dentro `kill $(cat /tmp/registry.pid)` | Log de core: *WM_Registry ha caído… CENTRAL sigue en marcha*. El riego continúa y el panel sigue funcionando; en el Monitor, `1` o `2` → *WM_Registry no responde*. | A los 20 s, *Reiniciando WM_Registry*: el registro vuelve a funcionar sin reiniciar nada más. |

## 6. Añadir instancias sobre la marcha

La estación nueva se lanza en el **PC LAB 2** y requiere que `compose.ws.yml` esté levantado (crea la red `wm-ws_default` y la imagen `wm-ws`). El operario nuevo se lanza en el **PC LAB 1** y requiere la imagen `wm-fo` (de `compose.fo.yml`); solo necesita llegar a Kafka, así que no hace falta ninguna red de Docker. Ejecuta los comandos desde `sd-release2/deploy/lab`.

### 6.1. Nueva estación (WS_03)

```powershell
docker run -dit --name ws3-monitor --network wm-ws_default `
  -e REGISTRY_URL="https://<PROXY_REGISTRY_HOST>:<PROXY_REGISTRY_PORT>" `
  -e CA_REGISTRY="/app/certs/registry.pem" `
  -e IP_PC="<ip-de-este-pc>" `
  -v "${PWD}/../../certs/registry.pem:/app/certs/registry.pem:ro" `
  wm-ws python -u WM_WS/WM_WS_M.py 6000 <PROXY_CENTRAL_HOST> <PROXY_CENTRAL_PORT> WS_03 Plaza de los Luceros

docker run -dit --name ws3-engine --network wm-ws_default `
  wm-ws python -u WM_WS/WM_WS_E.py <PROXY_KAFKA_HOST> <PROXY_KAFKA_PORT> ws3-monitor 6000

docker attach ws3-monitor
```

Pulsa Enter y elige `1` para registrar la estación.

### 6.2. Nuevo operario (OP_03 o inexistente OP_99)

```powershell
docker run -it --name fo3 -e IP_PC="<ip-de-este-pc>" `
  wm-fo python -u WM_FO/WM_FO.py <PROXY_KAFKA_HOST> <PROXY_KAFKA_PORT> OP_03

docker run --rm -it -e IP_PC="<ip-de-este-pc>" `
  wm-fo python -u WM_FO/WM_FO.py <PROXY_KAFKA_HOST> <PROXY_KAFKA_PORT> OP_99
```

### 6.3. Limpiar instancias extra

```powershell
docker rm -f ws3-monitor ws3-engine fo3
```

## 7. Resolución de problemas

| Síntoma | Causa o solución |
|---|---|
| El panel front no carga | Genera el dominio público en Railway (front → Settings → Networking), apuntando al puerto del servidor (`8080`). |
| El panel muestra `API_Central no disponible` | Revisa `API_CENTRAL_URL` en front y WM_W, y consulta los logs de core. |
| Los botones del panel muestran `API Key inválida` | `API_KEY` es distinta entre core, front y `deploy/lab/.env`. |
| Monitor: *El Registry respondió 409* al registrar | Esa estación ya está dada de alta (activa) con otro token, que este Monitor no tiene. Usa otro ID de estación, o da de baja la original desde el Monitor que tenga su token. |
| Monitor: *El Registry respondió 401* al dar de baja | El token guardado no es el del Registry (otra BD). Limpia `/app/identidad/*` y vuelve a registrar con la opción `1`. |
| Monitor: CENTRAL rechazó la autenticación: `WS_NO_REGISTRADA` | La estación no está registrada en la BD actual de core: utiliza la opción `1` del menú del Monitor. |
| Monitor: CENTRAL rechazó la autenticación: `TOKEN_CADUCADO` | Opción `5` del Monitor (renovar token). |
| Monitor: *Certificado o firma no válidos* (401) al renovar | El reloj del PC difiere más de 5 min del real, o la identidad no es la del alta. |
| Monitor: *WM_Registry no responde* | El Registry está caído (ver R6), `certs/registry.pem` no es el que muestra el log de `core`, o `REGISTRY_URL` mal escrita. Volver a copiar el certificado (paso 2.1 bis) |
| Monitor: *La URL del Registry debe ser https://* | `REGISTRY_URL` empieza por `http://`: cambiarla a `https://` |
| Las estaciones no conectan con Central o Kafka | Verifica los TCP Proxies en `deploy/lab/.env` y ejecuta de nuevo `docker compose … up -d`. |

## 8. Apagar el laboratorio

Desde `deploy/lab`:

```powershell
docker compose -f compose.fo.yml down
docker compose -f compose.w.yml down
docker compose -f compose.ws.yml down
```

En Railway, conserva el volumen `/data` del servicio `core` para mantener la base de datos SQLite y la auditoría.
