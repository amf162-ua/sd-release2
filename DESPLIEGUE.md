# Despliegue — Release 2

**Escenario:**
- **Cloud (AWS EC2):** Kafka · WM_Central + API_Central · BD SQLite · WM_Registry (HTTPS) · Front.
- **PC LAB 1:** operarios (WM_FO) y oficina meteorológica (WM_W).
- **PC LAB 2:** estaciones de riego (WM_WS_M + WM_WS_E).

Todo corre en Docker. Para entender *cómo funciona* cada cosa: [GUIA.md](GUIA.md). Contratos entre módulos: [CONTRATOS.md](CONTRATOS.md).

En toda la guía, **`<IP>`** es la IP pública actual de la EC2.

> **Estado (7/12):** probado en local (un solo PC). Pendiente de probar en AWS y en los laboratorios. Lo marcado como *pendiente* aún no está implementado.

---

## 1. AWS: Kafka, CENTRAL, Registry y Front

### 1.1 Arrancar la instancia

1. **Learner Lab → Start Lab** y esperar el punto verde. En **EC2 → Instances**, la instancia debe estar *Running* con *Status check* **2/2**. Apuntar la **IP pública**.
2. **Security Group** de la instancia: abrir **22, 3000, 5000, 8080, 8443, 9092** (TCP, origen `0.0.0.0/0`).
3. **Connect → EC2 Instance Connect**, usuario **`ubuntu`**. Si falla desde un PC de clase, hacerlo desde un portátil.

### 1.2 Primera vez: clonar y generar el certificado del Registry

```bash
git clone https://github.com/amf162-ua/sd-release2.git
cd sd-release2/deploy/cloud
docker compose build registry
docker run --rm -v "$(pwd)/../../certs:/app/certs" wm-cloud-registry python WM_Registry/generar_certificado.py
cat ../../certs/registry.pem
```
- La **clave privada** (`certs/registry.key`) se genera **en la EC2 y no sale nunca de ella**: no está en Git ni dentro de ninguna imagen; el contenedor la lee de un volumen.
- El **certificado** (`registry.pem`) es público. Lo que imprime el `cat` es lo que hay que copiar al PC LAB 2 (paso 2.2). Solo se hace una vez: aunque cambie la IP de la EC2, el certificado sigue valiendo (el Monitor fija el certificado, no comprueba el nombre del host).

### 1.3 Arrancar (cada sesión)

```bash
cd ~/sd-release2 && git pull
cd deploy/cloud
echo "KAFKA_PUBLIC_HOST=$(curl -s https://checkip.amazonaws.com)" > .env
echo "API_KEY=<clave-compartida>" >> .env
docker compose up -d --build
docker compose ps
```
- `broker` → *Up (healthy)* · `init-topics` → *Exited (0)* (es normal: crea los topics y termina) · `wm-central`, `wm-registry`, `wm-front` → *Up*.
- Si sale *permission denied*, poner `sudo` delante de `docker`.
- La `API_KEY` es la misma en Central, en el Front y en WM_W (PC LAB 1). Inventad una y usadla en los dos `.env`.

> **Por qué el `.env`:** Kafka le dice a cada cliente "háblame en esta IP". La IP de la EC2 cambia en cada sesión del Learner Lab: si el `.env` tiene una vieja, los PCs conectan una vez y luego fallan. El comando la pone sola.

**Comprobaciones:**
- Panel: **`http://<IP>:3000`** → las estaciones de la BD en **gris**, "No registrada · Sin token".
- Registry: `curl -k https://<IP>:8443/system` → `{"ok":true}`.
- API: `curl http://<IP>:8080/ws`.

**Pantalla de CENTRAL:** `docker logs -f wm-central` · **del Registry:** `docker logs -f wm-registry`

---

## 2. PC de estaciones (PC LAB 2)

### 2.1 Preparar
```bash
git clone https://github.com/amf162-ua/sd-release2.git
cd sd-release2/deploy/lab
copy .env.example .env
```
Editar `.env`:
```text
CENTRAL_HOST=<IP>
CENTRAL_PORT=5000
KAFKA_HOST=<IP>
KAFKA_PORT=9092
REGISTRY_HOST=<IP>
REGISTRY_PORT=8443
```

### 2.2 Certificado del Registry
Sustituir el contenido de **`sd-release2/certs/registry.pem`** por el que imprimió el `cat` del paso 1.2 (desde `-----BEGIN CERTIFICATE-----` hasta `-----END CERTIFICATE-----`, ambas incluidas). Es el certificado que el Monitor **fija**: si no coincide con el del Registry, el registro falla con *Registry no disponible*, que es justo la protección contra un Registry falso.

### 2.3 Construir (**antes** de la revisión) y arrancar (**delante** del profesor)
```bash
docker compose -f compose.ws.yml build
docker compose -f compose.ws.yml up -d
```

### 2.4 Registrar las estaciones (solo la primera vez)
```bash
docker attach ws1-monitor
```
Pulsar **Enter** para ver el menú → **`1`** (Registrar en el Registry) → *WS_01 registrada correctamente*. Salir sin pararlo: **Ctrl+P y Ctrl+Q**. Lo mismo con `ws2-monitor`.

En ≤ 10 s, **WS_01** y **WS_02** pasan a **verde** en el panel, con "Registrada · Token activo".

> La identidad de cada estación (clave privada, certificado y token) se guarda en un volumen (`ws1-identidad`, `ws2-identidad`): sobrevive a `down` y a `up --build`, así que **no hay que volver a registrarse** en cada sesión. Solo se pierde con `docker compose down -v`.

---

## 3. PC de operarios y clima (PC LAB 1)

Igual que el paso 2.1 (`git clone`, `cd sd-release2/deploy/lab`, `copy .env.example .env`). En el `.env`, además de las IPs:
```text
API_CENTRAL_PORT=8080
API_KEY=<clave-compartida>
OPENWEATHER_KEY=<vuestra API key de OpenWeather>
```
Construir antes de la revisión:
```bash
docker compose -f compose.fo.yml build
docker compose -f compose.w.yml build
```
Arrancar **cuando las estaciones ya estén en verde** (fo2 empieza a pedir riegos nada más arrancar):
```bash
docker compose -f compose.w.yml up -d
docker compose -f compose.fo.yml up -d
```

---

## 4. Pantallas

| Pantalla | Dónde / comando | Tipo |
|---|---|---|
| **Panel de CENTRAL (Front)** | `http://<IP>:3000` | Navegador |
| Log de CENTRAL | `docker logs -f wm-central` (EC2) | Lectura |
| Log del Registry | `docker logs -f wm-registry` (EC2) | Lectura |
| **Monitor WS_01** | `docker attach ws1-monitor` | **Menú** |
| **Engine WS_01** | `docker attach ws1-engine` | **Menú** |
| **Operario OP_01** | `docker attach fo1` | **Menú** |
| Operario OP_02 | `docker logs -f fo2` | Lectura (fichero de servicios) |
| **WM_W** | `docker attach wm-w` | **Menú** (ciudades) |
| Auditoría | `curl http://<IP>:8080/audit` | Lectura |

**Reglas de `docker attach`:**
- Al entrar no se ve nada → **pulsar Enter** y sale el menú.
- Salir **sin apagar**: **Ctrl+P y luego Ctrl+Q**.
- **Ctrl+C lo apaga** (sirve para simular un *crash*). Volver a arrancarlo y entrar: `docker start -ai <nombre>`.

**Menú Monitor:** `1` registrar · `2` dar de baja · `3` ver estado · `4` reautenticar
**Menú Engine:** `r 10` riego manual · `p` parar · `k` simular fuga · `o` fuga resuelta · `c` simular cambio de clave · `e` estado
**Menú operario:** `1` pedir riego · `2` ver estaciones y últimos riegos · `3` fichero de servicios · `0` salir
**Panel (Front), por estación:** Bloquear · Activar · Reset claves (solo si tiene token activo)

---

## 5. Guion de la demostración

### 5.1 Funcionamiento base (igual que la R1)

| # | Qué pide la guía | Qué hacer | Qué se ve |
|---|---|---|---|
| B1 | Todo arranca y funciona **sin interacción** | `docker logs -f fo2` | 3 riegos: *recibida → apertura → AUTORIZADA → telemetría → RESUMEN*. El 4.º (WS_99) **DENEGADA**. Repetir: `docker restart fo2` |
| B2 | Al reiniciar, CENTRAL carga las WS de la BD en gris | EC2: `docker restart wm-central` | Log: *N estaciones cargadas de la BD (DESCONECTADAS)*; en segundos se reautentican y vuelven a verde |
| B3 | Riego pedido por un FO | fo1: `1` → `WS_01` → `20` | Panel: **verde parpadeando** con caudal, volumen y operario |
| B4 | Validar disponibilidad | Durante B3, fo1 pide `WS_01` | **DENEGADA: … (estado: REGANDO)** |
| B5 | Riego desde la propia WS | Engine: `r 15`, y después `p` | Operario `WS_01-LOCAL`; motivo **PARADA_MANUAL** |
| B6 | Órdenes de CENTRAL | Panel: **Bloquear** → **Activar** en una estación | Naranja "Fuera de servicio" y el riego se corta (BLOQUEO_CENTRAL); verde al activar. *Pendiente en el Front:* orden a **todas** e **iniciar riego** desde Central (la API ya lo admite) |
| B7 | Fuga detectada por la WS | Con WS_01 regando, Engine: `k` | Riego cortado, **rojo**, motivo FUGA. Engine: `o` → **verde** |
| B8 | Autenticación con denegación | Ver S2 | — |
| B9 | Operario no registrado | `OP_99` (sección 6) | **DENEGADA: El operario OP_99 no está dado de alta**. *Pendiente en el Front:* alta de operario (la API ya tiene `POST /operators`) |
| B10 | El FO ve todas las WS | fo1: `2` | Estado de todas las estaciones y últimos riegos |

### 5.2 Seguridad (Release 2)

| # | Qué se demuestra | Qué hacer | Qué se ve |
|---|---|---|---|
| S1 | **Registro seguro por HTTPS** con certificado fijado | WS nueva (sección 6) → menú `1`. `curl -k https://<IP>:8443/ws` | *registrada correctamente*; en el Registry aparece con su **huella de certificado**, nunca el token |
| S2 | **Autenticación fallida** | `docker exec ws1-monitor sh -c "echo falso > identidad/WS_01/token"` y `docker restart ws1-monitor` | CENTRAL: *Rechazada WS_01: CREDENCIAL_INVALIDA*; auditoría `AUTH_KO`. El token nunca viaja: reto-respuesta HMAC. ⚠️ Deja WS_01 sin token válido: hacerlo con una WS de prueba |
| S3 | **Todo el tráfico cifrado** | EC2: `docker exec broker /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server broker:29092 --topic wm-telemetria` | Mensajes `{"ws_id": "WS_01", "cifrado": "gAAAA…"}`: ilegibles sin la clave de sesión |
| S4 | **Reset de claves** | Panel: **Reset claves** en WS_01 | Desaparece "Token activo"; Monitor: *CENTRAL ha revocado las claves*; Engine: *Clave de sesión revocada*. Monitor: `4` → token nuevo, **verde** |
| S5 | **Mensajes no descifrables** | Engine: `c` | CENTRAL: *Imposible conectar con WS WS_01. Mensajes no comprensibles*. `c` otra vez → se recupera |
| S6 | **Auditoría** | `curl http://<IP>:8080/audit` | Eventos JSON con fecha, actor, IP, acción (`REGISTRO`, `AUTH_OK`, `AUTH_KO`, `CLAVES_RESET`, `ALERTA_CLIMA`, `ERROR`…) y descripción |
| S7 | **Baja** en el Registry | Monitor: `2` | *dada de baja*; ya no puede autenticarse. *Pendiente:* volver a registrarla después (hoy da 409) |

### 5.3 Clima (WM_W)

| # | Qué hacer | Qué se ve |
|---|---|---|
| W1 | `docker attach wm-w` → cambiar la ciudad de WS_01 a una con lluvia o helada | En ≤ 4 s: alerta en WM_W, WS_01 **naranja**. Si estaba regando, termina con normalidad y **después** pasa a fuera de servicio |
| W2 | Volver a una ciudad con buen tiempo | Alerta cancelada; WS_01 **verde** (salvo que estuviera bloqueada a mano) |

### 5.4 Resiliencia (caídas abruptas)

`docker stop` y Ctrl+C equivalen a un *crash*.

| # | Qué cae | Qué hacer | Qué se ve | Al volver |
|---|---|---|---|---|
| R1 | **Monitor** | Durante un riego: `docker stop ws1-monitor` | Panel **gris** en ≤ 6 s, el riego termina | `docker start ws1-monitor` → se reautentica solo (tiene su token) → verde |
| R2 | **Engine** | Durante un riego: `docker stop ws1-engine` | Panel **rojo** en ≤ 3 s; el FO recibe resumen | `docker start ws1-engine` → recibe la clave del Monitor; motivo **AVERIA**; verde |
| R3 | **Operario** | fo1 pide 20 s y pulsar **Ctrl+C** | El riego sigue en el panel | `docker start -ai fo1` → **RESULTADO DE UN SERVICIO ANTERIOR** |
| R4 | **CENTRAL** | EC2: `docker stop wm-central` | Panel: *API_Central no disponible*. Monitor: *Imposible conectar con WM_Central* | `docker start wm-central` → las WS se reautentican con **clave nueva** |
| R5 | **Kafka** | EC2: `docker stop broker` | Todos: *Conexión con el broker perdida* | `docker start broker` → en ~15 s todo funciona sin reiniciar nada |
| R6 | **Registry** | EC2: `docker stop wm-registry` | Las WS ya registradas **siguen funcionando** (Central lee la BD). Registrar una nueva: *Registry no disponible* | `docker start wm-registry` |

---

## 6. Nuevas instancias sobre la marcha

Requieren que `compose.ws.yml` esté levantado (crea la red `wm-ws_default` y la imagen `wm-ws`). Desde `sd-release2/deploy/lab`:

**Estación nueva WS_03** (se registra desde su menú):
```bash
docker run -dit --name ws3-monitor --network wm-ws_default -e REGISTRY_URL=https://<IP>:8443 -e CA_REGISTRY=/app/certs/registry.pem -v "${PWD}/../../certs/registry.pem:/app/certs/registry.pem:ro" wm-ws python -u WM_WS/WM_WS_M.py 6000 <IP> 5000 WS_03 Plaza de los Luceros
docker run -dit --name ws3-engine --network wm-ws_default wm-ws python -u WM_WS/WM_WS_E.py <IP> 9092 ws3-monitor 6000
docker attach ws3-monitor
```
En el menú, `1` para registrarla. Sin registrarse, el Monitor **no intenta** autenticarse en CENTRAL.

**Operario nuevo** (`OP_03` existe; `OP_99` no):
```bash
docker run -it --name fo3 wm-fo python -u WM_FO/WM_FO.py <IP> 9092 OP_03
docker run --rm -it wm-fo python -u WM_FO/WM_FO.py <IP> 9092 OP_99
```
> Limpiar al final: `docker rm -f ws3-monitor ws3-engine fo3`

---

## 7. Si algo falla

| Síntoma | Causa → solución |
|---|---|
| Panel: *API_Central no disponible* | `wm-central` caído o `API_CENTRAL_URL` mal → `docker compose ps` en la EC2 |
| Botones del panel: *API Key inválida* | `API_KEY` distinta entre Central y Front → mismo `.env` en `deploy/cloud` y `up -d` |
| Monitor: *Registry no disponible* | Puerto 8443 cerrado, `REGISTRY_HOST` mal, o el `registry.pem` del PC no es el de la EC2 (paso 2.2) |
| Monitor: *El Registry respondió 409* | Esa estación ya estaba registrada (o dada de baja). Usar otro ID |
| Monitor: *CENTRAL rechazó la autenticación: WS_NO_REGISTRADA* | El token es de otra BD (p. ej. tras `down -v` en la EC2) → `docker compose -f compose.ws.yml down -v` en el PC y registrar de nuevo |
| El menú del Monitor no aparece | `docker attach` y pulsar Enter. Si dice *menú desactivado*, falta `stdin_open`/`tty` o `REGISTRY_URL` |
| Estaciones siempre **grises** | IP del `.env` del PC incorrecta o la EC2 cambió de IP → corregir `.env` y `docker compose -f compose.ws.yml up -d` |
| Cambié el `.env` y no hace caso | `docker start` no relee el `.env`: usar `docker compose … up -d` |
| *No such network: wm-ws_default* | Levantar antes `compose.ws.yml` |
| *Container name … already in use* | `docker rm -f <nombre>` |

Puertos del Security Group de la EC2: **22, 3000, 5000, 8080, 8443, 9092**.

---

## 8. Apagar

- **PCs de clase** (desde `deploy/lab`): `docker compose -f compose.fo.yml down`, `docker compose -f compose.w.yml down` y `docker compose -f compose.ws.yml down`. Borrar `.env` y la carpeta del repo; cerrar sesión.
- **AWS:** *End Lab*. Los contenedores arrancan solos al volver; la BD, las credenciales y `certs/` se conservan. ⚠️ **Nunca** `docker compose down -v` en la EC2: borra la BD y todas las estaciones tendrían que registrarse de nuevo.

---

## Ensayo en un solo PC

Todo en tu ordenador, con Docker Desktop:

1. **Cloud en local** (desde `deploy/cloud`). En PowerShell:
   ```
   $env:KAFKA_PUBLIC_HOST="localhost"
   docker compose up -d --build
   ```
   Usa el `certs/registry.pem` y `certs/registry.key` de tu carpeta (genéralos con `python WM_Registry/generar_certificado.py` si no los tienes). Panel en **`http://localhost:3000`**.
2. **Estación sin Docker** (dos terminales, desde la raíz del repo):
   ```
   python WM_WS/WM_WS_M.py 6001 127.0.0.1 5000 WS_01 Parque de El Palmeral --registry https://127.0.0.1:8443 --ca certs/registry.pem --identidad identidad/local/WS_01
   python WM_WS/WM_WS_E.py localhost 9092 127.0.0.1 6001
   ```
   En el Monitor, `1` para registrarse.
3. Para usar los composes del laboratorio en el mismo PC, poner en los `.env` la IP del PC en la red (`ipconfig`), **no** `localhost`.
