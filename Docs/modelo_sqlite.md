# Modelo de datos SQLite

## Definición del modelo

El sistema utilizará SQLite como mecanismo de persistencia de la información
compartida por `WM_Central`, `API_Central` y `WM_Registry`.

El modelo de datos está formado por cuatro entidades:

- `WATERING_STATIONS`
- `OPERARIOS`
- `RIEGOS`
- `ALERTAS`

### WATERING_STATIONS

| Campo | Escrita por | Descripción |
|---|---|---|
| `id_estacion` (PK) | `WM_Registry` (alta) | Identificador único de la estación |
| `ubicacion` | `WM_Registry` (alta) | Ciudad donde se encuentra la estación. Debe ser un nombre válido para OpenWeather |
| `estado` | `WM_Central` | Estado actual: `DESCONECTADA`, `DISPONIBLE`, `REGANDO`, `FUGA`, `AVERIADA`, `OUT_OF_SERVICE`, `ALERTA_CLIMA`, `SIN_CLAVE` |
| `credencial_hash` | `WM_Registry` (alta) | Hash de la credencial entregada a la estación al registrarse. Nunca se guarda la credencial en claro |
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
| `id_alerta` (PK) | `API_Central` | Identificador autoincremental |
| `id_estacion` (FK) | `API_Central` | Estación afectada por la alerta |
| `ciudad` | `API_Central` | Ciudad consultada por `WM_W` |
| `temperatura` | `API_Central` | Temperatura recibida de `WM_W` en ºC |
| `motivo` | `API_Central` | `HELADA` o `LLUVIA` |
| `fecha` | `API_Central` | Fecha y hora de la alerta |
| `activa` | `API_Central` | 1 mientras dura la alerta, 0 cuando `WM_W` la cancela |

## Relaciones

- Una estación puede tener muchos riegos y un operario puede solicitar muchos
  riegos: `RIEGOS` relaciona `OPERARIOS` y `WATERING_STATIONS`.
- Una estación puede tener muchas alertas a lo largo del tiempo, pero como
  máximo una activa.

## Persistencia del estado de las estaciones

Las altas y bajas de estaciones las realiza `WM_Registry`: el alta inserta la
fila con su credencial y la baja la elimina. `WM_Central` solo consulta
`credencial_hash` para autenticar.

Al iniciarse, `WM_Central` pone todas las estaciones en `DESCONECTADA` hasta
que vuelvan a autenticarse.

Al terminar un riego, `WM_Central` comprueba si la estación tiene una alerta
activa en `ALERTAS` y, si la tiene, la pasa a `ALERTA_CLIMA`.