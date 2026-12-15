# Modelo de datos SQLite

## Definición del modelo

El sistema utiliza SQLite como mecanismo de persistencia. Hay dos bases de
datos separadas:

- **BD de la Central**: solo la usa `WM_Central`. Contiene la información
  operativa del sistema. `API_Central` no accede a ella: recibe una copia por
  Kafka (`ce.estado.api`) y envía las alertas a la Central por
  `api.alertas.ce` (ver `api_central.md`).
- **BD del Registry**: propia de `WM_Registry`. Contiene las estaciones dadas de
  alta y sus tokens. Ningún otro módulo accede a ella directamente: la Central
  valida los tokens llamando a la API REST del Registry.

La BD de la Central está formada por cinco entidades:

- `WATERING_STATIONS`
- `OPERARIOS`
- `RIEGOS`
- `ALERTAS`
- `AUDITORIA`

Además, `WM_Central` usa la tabla auxiliar `PENDING_SUMMARIES` para guardar los
resúmenes de riego hasta que el FO confirma que los ha recibido.

### WATERING_STATIONS

| Campo | Escrita por | Descripción |
|---|---|---|
| `id_estacion` (PK) | `WM_Central` | Identificador único de la estación |
| `ubicacion` | `WM_Central` | Ciudad donde se encuentra la estación, tal como la devuelve el Registry al validar el token. Debe ser un nombre válido para OpenWeather |
| `estado` | `WM_Central` | Estado actual: `DESCONECTADA`, `DISPONIBLE`, `REGANDO`, `FUGA`, `AVERIADA`, `OUT_OF_SERVICE`, `ALERTA_CLIMA`, `SIN_CLAVE`, `ERROR_CIFRADO` (las claves de la Central y de la WS no coinciden; vuelve a `DISPONIBLE` cuando se descifra bien otra vez) |
| `caudal` | `WM_Central` | Caudal del riego en curso (0 si no riega) |
| `volumen` | `WM_Central` | Litros suministrados en el riego en curso (0 si no riega) |
| `operario` | `WM_Central` | Operario del riego en curso (`-` si no riega) |
| `clave_simetrica` | `WM_Central` | Clave de cifrado única de la estación. Se genera en cada autenticación correcta y se pone a `NULL` al revocarla |
| `ip` | `WM_Central` | Última IP desde la que se ha autenticado la estación |

### OPERARIOS

| Campo | Escrita por | Descripción |
|---|---|---|
| `id_operario` (PK) | `WM_Central` | Identificador único del operario |
| `ip` | `WM_Central` | IP desde la que el operario envía sus mensajes |
| `ultima_actividad` | `WM_Central` | Fecha y hora del último mensaje recibido del operario |

### RIEGOS

| Campo | Escrita por | Descripción |
|---|---|---|
| `id_peticion` (PK) | `WM_Central` | Identificador de la petición de riego |
| `id_operario` (FK) | `WM_Central` | Operario que solicita el riego (`CENTRAL` si lo ordena la Central) |
| `id_estacion` (FK) | `WM_Central` | Estación que realiza el riego |
| `tiempo_riego` | `WM_Central` | Duración solicitada en segundos |
| `caudal` | `WM_Central` | Último caudal recibido del Engine |
| `volumen_acumulado` | `WM_Central` | Litros suministrados hasta el momento |
| `estado` | `WM_Central` | `EN_CURSO`, `FINALIZADO` o `INTERRUMPIDO` |

### ALERTAS

| Campo | Escrita por | Descripción |
|---|---|---|
| `id_alerta` (PK) | `WM_Central` | Identificador autoincremental |
| `id_estacion` (FK) | `WM_Central` | Estación afectada por la alerta |
| `ciudad` | `WM_Central` | Ciudad consultada por `WM_W` |
| `temperatura` | `WM_Central` | Temperatura recibida de `WM_W` en ºC |
| `motivo` | `WM_Central` | `HELADA` o `LLUVIA` |
| `fecha` | `WM_Central` | Fecha y hora en que la Central guarda la alerta. Si llega otra vez la misma alerta, se actualizan `ciudad`, `temperatura` y `motivo`, pero no la fecha |
| `activa` | `WM_Central` | 1 mientras dura la alerta, 0 cuando `WM_W` la cancela |

### AUDITORIA

Registro de eventos de seguridad y operacionales. Detalle en `auditoria.md`.
Solo escribe `WM_Central`; los eventos de `API_Central` le llegan por Kafka
(`api.auditoria.ce`).

| Campo | Escrita por | Descripción |
|---|---|---|
| `id_evento` (PK) | `WM_Central` | Identificador autoincremental |
| `fecha` | `WM_Central` | Fecha y hora local en ISO 8601 (`2026-12-10T10:15:00`) |
| `nivel` | `WM_Central` | `INFO`, `AVISO` o `ERROR` |
| `accion` | `WM_Central` | Acción realizada (lista cerrada en `auditoria.md`) |
| `origen` | `WM_Central` | Quién produce el evento: ID de la WS, ID del operario, `WM_W` o `CENTRAL` |
| `ip` | `WM_Central` | IP desde la que se produce el evento (`-` si no se conoce) |
| `descripcion` | `WM_Central` | Parámetros o descripción del evento |

Solo se escribe a través de `registrar_evento()`. Las filas nunca se modifican
ni se borran, tampoco al reiniciar la Central.

## BD del Registry

### REGISTRY

| Campo | Escrita por | Descripción |
|---|---|---|
| `id_estacion` (PK) | `WM_Registry` | Identificador único de la estación |
| `ubicacion` | `WM_Registry` | Ciudad de la estación |
| `token_hash` | `WM_Registry` | Hash del token entregado a la estación. Nunca se guarda el token en claro |
| `expira_en` | `WM_Registry` | Momento en que caduca el token |
| `fecha_alta` | `WM_Registry` | Momento del alta de la estación |

## Relaciones

- Una estación puede tener muchos riegos y un operario puede solicitar muchos
  riegos: `RIEGOS` relaciona `OPERARIOS` y `WATERING_STATIONS`.
- Una estación puede tener muchas alertas a lo largo del tiempo, pero como
  máximo una activa.
- `AUDITORIA` no tiene claves foráneas: el `origen` puede ser una estación, un
  operario o un módulo, y el evento debe conservarse aunque la estación se dé
  de baja.

## Persistencia del estado de las estaciones

Las altas, bajas y renovaciones de token las realiza `WM_Registry` en su propia
BD. Cuando una estación se autentica, `WM_Central` valida el token contra el
Registry y, si es correcto, inserta o actualiza la fila de la estación en
`WATERING_STATIONS` con su ubicación, una clave simétrica nueva, la IP y el
estado `DISPONIBLE`.

Al iniciarse, `WM_Central` pone todas las estaciones en `DESCONECTADA` hasta
que vuelvan a autenticarse. Las claves simétricas no se borran, porque hacen
falta para descifrar los mensajes que se quedaron pendientes en Kafka.

Cada vez que una estación vuelve a `DISPONIBLE` (al terminar un riego, al
autenticarse o al resolverse una fuga o una avería), `WM_Central` comprueba si
tiene una alerta activa en `ALERTAS` y, si la tiene, la pasa a `ALERTA_CLIMA`
(`aplicar_alerta_pendiente`).
