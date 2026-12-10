# Guía del proyecto — cómo funciona y por qué

## Índice

1. [El sistema en una imagen](#1-el-sistema-en-una-imagen)
2. [Sockets o Kafka: quién usa qué y por qué](#2-sockets-o-kafka-quién-usa-qué-y-por-qué)
3. [Protocolo de sockets](#3-protocolo-de-sockets)
4. [Kafka: tópicos y grupos](#4-kafka-tópicos-y-grupos)
5. [Los módulos por dentro](#5-los-módulos-por-dentro)
6. [Seguridad (Release 2)](#6-seguridad-release-2)
7. [Un riego, mensaje a mensaje](#7-un-riego-mensaje-a-mensaje)
8. [Qué pasa si cae cada pieza](#8-qué-pasa-si-cae-cada-pieza)
9. [Preguntas que nos pueden hacer](#9-preguntas-que-nos-pueden-hacer)

## 1. El sistema en una imagen

```text
          Railway (Cloud)                              PCs de Laboratorio
 ┌───────────────────────────────┐  TCP Proxy :5000  ┌──────────────────────────┐
 │  core:                        │◄─────────────────►│ WM_WS_M (Monitor)        │
 │   - WM_Central + API_Central  │                   │    ▲ sockets :6000       │
 │   - WM_Registry + SQLite      │                   │    ▼                     │
 │  front (Panel web)            │                   │ WM_WS_E (Engine)         │
 │  kafka ◄──────────────────────┼───────────────────┤                          │
 └──────────────▲────────────────┘  TCP Proxy Kafka  └──────────────────────────┘
                │ Kafka
        ┌───────┴────────┐
        │ WM_FO y WM_W   │
        └────────────────┘
```

| Módulo | Qué hace | Fichero principal |
|---|---|---|
| WM_Central | Coordina estaciones, autoriza riegos, gestiona clima/bloqueos y persiste en SQLite. | `WM_Central/WM_Central.py` |
| API_Central | API REST consumida por el panel web y por WM_W. | `WM_Central/api_central.py` |
| WM_Registry | Alta/baja de estaciones y emisión de credenciales/tokens. | `WM_Registry/WM_Registry.py` |
| WM_Front | Panel web y proxy hacia API_Central inyectando `X-API-Key`. | `WM_Front/server.js` |
| WM_WS_M (Monitor) | Vigilante de la estación: se registra/autentica y vigila la salud del Engine. | `WM_WS/WM_WS_M.py` |
| WM_WS_E (Engine) | Simula electroválvula, caudalímetro, telemetría y averías/fugas. | `WM_WS/WM_WS_E.py` |
| WM_FO | Aplicación del operario de campo. | `WM_FO/WM_FO.py` |
| WM_W | Oficina meteorológica: consulta el clima (OpenWeather) y notifica alertas/cancelaciones. | `WM_W/WM_W.py` |
| `common/` | Protocolo de tramas, helpers de Kafka, autenticación, cifrado y estados. | — |

## 2. Sockets o Kafka: quién usa qué y por qué

| Enlace | Tecnología | Por qué |
|---|---|---|
| Monitor ↔ CENTRAL | Sockets | Conexión directa y permanente: permite autenticación reto-respuesta, envío de clave de sesión y vigilancia de salud/latido. |
| Engine ↔ Monitor | Sockets | El Monitor asigna el `ws_id`, sincroniza la clave y comprueba cada segundo si el Engine responde (OK/KO). |
| Resto de comunicación | Kafka | Desacopla productores y consumidores, permite múltiples lectores (CENTRAL y FO sobre telemetría) y retiene mensajes ante caídas temporales. |

## 3. Protocolo de sockets

Está implementado en `common/protocolo.py`. Cada trama sigue esta estructura:

```text
<STX> D A T O S <ETX> <LRC>
STX = 0x02 · ETX = 0x03 · LRC = XOR de todos los bytes de DATOS
```

- **Integridad:** el receptor calcula el LRC y responde ACK o NACK (con reintentos en caso de error).
- **Framing:** TCP es un flujo continuo de bytes. `CanalTramas` acumula y extrae tramas completas aunque lleguen fragmentadas o varias tramas lleguen juntas.
- **Tiempos clave:**
  - Comprobación de salud cada 1 s; sin respuesta durante 3 s → avería.
  - Latido a CENTRAL cada 2 s; sin noticias durante 6 s → desconexión.

## 4. Kafka: tópicos y grupos

Está implementado en `common/kafka_utils.py`.

| Tópico | Publica → lee | Contenido |
|---|---|---|
| `wm-solicitudes` | FO, Engine (manual) → CENTRAL | Peticiones de riego. |
| `wm-central` | CENTRAL → Engine, FO | Órdenes (`REGAR`, `PARAR`, `BLOQUEAR`, `ACTIVAR`), notificaciones y estado de red. |
| `wm-eventos-ws` | Engine → CENTRAL | `ENGINE_LISTO`, `RIEGO_INICIADO`, `RIEGO_RECHAZADO`, `RIEGO_FINALIZADO`, `ESTADO_ACTUAL`. |
| `wm-telemetria` | Engine → CENTRAL, FO | Caudal, volumen acumulado y segundos de riego. |

### Grupos de consumidores

- **CENTRAL** usa un grupo fijo para no perder eventos mientras se reinicia y descarta solicitudes atrasadas.
- **FO** usa un grupo por operario y host para recuperar resultados de sus servicios.
- **Engine** usa un grupo nuevo en cada arranque para no ejecutar órdenes antiguas tras reiniciarse.

## 5. Los módulos por dentro

### CENTRAL

Deduce el estado de cada estación a partir de hechos (conectada, salud, bloqueada, riego), protege el estado compartido con `RLock`, garantiza idempotencia al registrar riegos mediante `order_id` y guarda configuración e histórico en SQLite, y la auditoría en `/data/auditoria.jsonl` (JSON Lines).

### Monitor

Gestiona la identidad/token en disco, se autentica contra CENTRAL y vigila el socket del Engine. Empieza en KO hasta tener un Engine que responda OK.

### Engine

Ejecuta el riego en un hilo, publica telemetría cada segundo y persiste el progreso en `datos/riego_en_curso_<WS>.json` para poder reportar `AVERIA` si cae a mitad de un riego.

### FO

Envía solicitudes a `wm-solicitudes`, espera la autorización (decidida) y la finalización (terminada), y vigila si CENTRAL deja de emitir el estado de red.

### WM_W

Consulta el clima periódicamente y notifica alertas (`LLUVIA`, `HELADA`) o cancelaciones (`OK`) a `API_Central`.

## 6. Seguridad (Release 2)

### Registro

El alta y la baja de estaciones se realizan en `WM_Registry`, que participa en la emisión de identidad y token.

### Autenticación sin enviar el token

Se utiliza un mecanismo de reto-respuesta HMAC entre Monitor y CENTRAL. Después de la autenticación, CENTRAL entrega la clave de sesión.

El token caduca (`TOKEN_VIDA_MIN`). Para renovarlo no basta el token viejo: la estación firma la petición con su clave privada y el Registry la comprueba con el certificado del alta. Así, quien robe un token no puede prolongarlo.

### Cifrado de mensajes

Los eventos y la telemetría sensibles viajan cifrados con la clave de sesión. Si la clave no coincide o se altera (opción `c` del Engine o reset de claves), los mensajes no se pueden descifrar correctamente.

### Auditoría

Se registran eventos relevantes (`REGISTRO`, `AUTH_OK`, `AUTH_KO`, `CLAVES_RESET`, `ALERTA_CLIMA`, `ERROR`, etc.). Se pueden consultar desde la API o el panel.

## 7. Un riego, mensaje a mensaje

El flujo descrito para una solicitud de riego es:

```text
FO      ─wm-solicitudes─►  CENTRAL   {order_id, operator_id, ws_id, duracion}
CENTRAL ─wm-central─────►  FO        NOTIFICACION INFO ("Solicitud recibida")
CENTRAL ─wm-central─────►  Engine    ORDEN REGAR (CENTRAL reserva la WS)
Engine  ─wm-eventos-ws──►  CENTRAL   RIEGO_INICIADO
CENTRAL ─wm-central─────►  FO        NOTIFICACION AUTORIZADA
Engine  ─wm-telemetria──►  CENTRAL+FO caudal y volumen cada segundo
Engine  ─wm-eventos-ws──►  CENTRAL   RIEGO_FINALIZADO
CENTRAL ─wm-central─────►  FO        NOTIFICACION RESUMEN (persistido en BD)
```

En resumen:

1. El FO publica la solicitud en `wm-solicitudes`.
2. CENTRAL recibe la petición y comunica que se ha recibido.
3. CENTRAL reserva la estación y envía la orden de riego al Engine.
4. El Engine comunica el inicio del riego.
5. CENTRAL notifica la autorización al FO.
6. Durante el riego, el Engine publica telemetría que reciben CENTRAL y FO.
7. Al finalizar, el Engine comunica el evento y CENTRAL envía al FO el resumen persistido en la base de datos.

## 8. Qué pasa si cae cada pieza

| Pieza que cae | Detección | Efecto | Al volver |
|---|---|---|---|
| Monitor | Cierre de socket o ausencia de latido (≤ 6 s). | Estación desconectada; se detiene/cierra el riego; Engine queda sin Monitor. | Reconecta y se reautentica si tiene un token válido. |
| Engine | Pérdida de conexión o timeout de salud (≤ 3 s). | Estado de avería/fuga; CENTRAL cierra el riego con la telemetría disponible. | Envía el estado final guardado con motivo `AVERIA` si quedó interrumpido. |
| FO | — | El riego continúa. | Recupera notificaciones/resúmenes pendientes de su grupo. |
| CENTRAL | Socket / falta de estado de red. | No se admiten nuevas solicitudes. | Recarga BD, concilia riegos y reautentica estaciones. |
| WM_Registry | El Monitor no obtiene respuesta al registrar o dar de baja. | Solo se pierde el alta/baja: CENTRAL, los riegos y el panel siguen (va en el contenedor de `core`, pero con su propio vigilante). | El vigilante lo rearranca solo a los 20 s. |
| Kafka | Reintentos periódicos. | Avisos de conexión perdida sin romper los procesos. | Retoma publicación y consumo al reconectar. |

## 9. Preguntas que nos pueden hacer

### ¿Por qué un buffer en sockets?

Porque TCP es un flujo de bytes y un `recv()` puede devolver tramas parciales o varias tramas juntas.

### ¿Para qué sirve el LRC?

Para detectar corrupción en la trama y solicitar retransmisión mediante NACK.

### ¿Cómo evitáis riegos duplicados en BD?

Comprobando el `order_id` antes de persistir el riego finalizado.

### ¿Por qué el Engine no usa grupo fijo como CENTRAL?

Para no ejecutar órdenes `REGAR` antiguas tras un reinicio, mientras CENTRAL sí debe procesar eventos pendientes.

### ¿Cómo se escala?

Añadiendo nuevas estaciones (`WS_03`, etc.) o nuevos operarios (`OP_03`, etc.) con identificadores distintos conectados a los mismos endpoints.
