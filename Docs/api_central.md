# API_Central

## Descripción

`API_Central` expone un API REST que permite:

- Consultar el estado de las Watering Stations, los operarios (`WM_FO`), los
  riegos, las alertas y el registro de auditoría.
- Recibir de `WM_W` las alertas climáticas, su cancelación y el clima
  consultado.
- Servir al Front todos los datos que muestra el panel de la Central.

Todas las peticiones y respuestas usan JSON. Los nombres de los campos
coinciden con los nombres de las columnas de la base de datos (ver
`modelo_sqlite.md`).

---

## Arquitectura

### Proceso independiente

`API_Central` es un **proceso aparte** (`API_Central/API_Central.py`, con su
propio `main` y su propio contenedor Docker), no un hilo de `WM_Central`.

Motivo: la guía de corrección (apartado *Resiliencia*) exige que, si el
profesor detiene `API_Central`, el riego siga funcionando, y que al volver a
levantarla el sistema se recupere sin reiniciar ningún otro módulo. Si la API
fuera un hilo de la Central, un fallo de la API podría tumbar la Central.

### Comunicación con WM_Central

La API y la Central **no se llaman entre sí**: se comunican solo a través de
la BD SQLite de la Central, que comparten (mismo volumen).

| Dato | Escribe | Lee |
|---|---|---|
| `WATERING_STATIONS`, `OPERARIOS`, `RIEGOS` | `WM_Central` | `API_Central` |
| `ALERTAS` | `API_Central` | `WM_Central` y `API_Central` |
| `AUDITORIA` | `WM_Central` y `API_Central` (con `registrar_evento`) | `API_Central` |

La API abre la BD en cada petición (`sqlite3.connect(ruta, timeout=5)`) y la
cierra al terminar, igual que `registrar_evento`. Así, si la BD está ocupada
un momento, la petición espera en lugar de fallar.

### Cómo se aplican las alertas

La API **solo escribe** la alerta en la tabla `ALERTAS`. Quien para y
restaura las estaciones es la Central:

1. `WM_W` envía `PUT /alertas/<id_estacion>`. La API guarda la alerta con
   `activa = 1` y registra `ALERTA_CLIMA` en la auditoría.
2. Un hilo de `WM_Central` revisa `ALERTAS` cada segundo:
   - Si una estación tiene una alerta activa y no está en `ALERTA_CLIMA`:
     - si está `REGANDO`, no hace nada todavía: el riego termina con
       normalidad;
     - si no está regando, llama a
       `forzar_fuera_servicio(id, productor, "ALERTA_CLIMA")` y registra
       `PARADA_CLIMA`.
   - Si una estación está en `ALERTA_CLIMA` y ya no tiene alerta activa, llama
     a `forzar_activacion(id, productor)` y registra `RESTAURADA_CLIMA`.
3. `WM_W` envía `DELETE /alertas/<id_estacion>` cuando el clima vuelve a ser
   favorable. La API pone `activa = 0` y registra `ALERTA_CANCELADA`.

Además, al recibir el `RESUMEN_RIEGO` de una estación, la Central comprueba si
tiene una alerta activa y, si la tiene, la pasa a `ALERTA_CLIMA` en ese
momento.

Si la API está caída, `WM_W` no puede notificar alertas nuevas, pero las que ya
están en la BD se siguen aplicando y el riego continúa.

### Datos del Registry

Si una estación está registrada y cuándo caduca su token no está en la BD de la
Central, sino en la del `WM_Registry`. Para `GET /estaciones`, la API consulta
`GET /api/ws` del Registry (con la cabecera `X-API-Key`) y une los datos por
`id_estacion`.

Si el Registry no responde, la API devuelve igualmente las estaciones de la BD
de la Central, con `registrada`, `token_vigente` y `token_expira` a `null` y
`registry_disponible: false`. Una caída del Registry no rompe la API.

### Clima y estado de WM_W

El último clima de cada ciudad y si OpenWeather responde se guardan **en
memoria** en el proceso de la API, no en la BD: `WM_W` los vuelve a enviar
cada 4 segundos, así que, si la API se reinicia, se recuperan solos.

Cada dato guarda la hora a la que llegó. Si han pasado más de 15 segundos sin
noticias de `WM_W`, la API lo indica con `wmw_disponible: false` y el Front
muestra que `WM_W` no está disponible.

---

## Endpoints

| Método | Ruta | Consumidor | Descripción |
|---|---|---|---|
| `GET` | `/estado` | Front | Comprueba que la API responde y si llega a la BD y al Registry |
| `GET` | `/estaciones` | Front | Lista todas las estaciones |
| `GET` | `/estaciones/<id_estacion>` | Front | Devuelve una estación |
| `GET` | `/operarios` | Front | Lista los operarios |
| `GET` | `/riegos` | Front | Lista los riegos en curso. Con `?estado=FINALIZADO` o `?estado=INTERRUMPIDO` devuelve el historial |
| `GET` | `/alertas` | Front | Lista las alertas activas. Con `?todas=1` incluye también las canceladas |
| `PUT` | `/alertas/<id_estacion>` | `WM_W` | Crea o actualiza la alerta activa de una estación |
| `DELETE` | `/alertas/<id_estacion>` | `WM_W` | Cancela la alerta activa de una estación (`activa = 0`) |
| `PUT` | `/clima` | `WM_W` | Informa del clima consultado y de si OpenWeather está disponible |
| `GET` | `/clima` | Front | Devuelve el último clima de cada ciudad y el estado de `WM_W` y OpenWeather |
| `GET` | `/auditoria` | Front | Devuelve los últimos eventos del registro de auditoría |

Parámetros de `GET /auditoria`:

- `limite=N`: número de eventos (por defecto 50, máximo 500).
- `nivel=ERROR`: solo los eventos de ese nivel. El Front lo usa para mostrar
  los mensajes de error.

Cualquier otra ruta devuelve `404` y cualquier método no previsto en una ruta,
`405`.

---

## Formato de los datos

### Estado de la API

Respuesta de `GET /estado`:

```json
{
  "api": "OK",
  "bd_disponible": true,
  "registry_disponible": true
}
```

### Estación

```json
{
  "id_estacion": "WS-01",
  "ubicacion": "Alicante",
  "estado": "REGANDO",
  "caudal": 12.5,
  "volumen": 87.5,
  "operario": "FO-01",
  "ip": "10.0.0.5",
  "clave": true,
  "registrada": true,
  "token_vigente": true,
  "token_expira": "2026-12-10T11:15:00Z",
  "alerta_activa": false
}
```

| Campo | De dónde sale |
|---|---|
| `estado`, `caudal`, `volumen`, `operario`, `ip` | `WATERING_STATIONS` |
| `clave` | `true` si `clave_simetrica` no es `NULL` en `WATERING_STATIONS` |
| `registrada` | `true` si la estación aparece en `GET /api/ws` del Registry |
| `token_vigente`, `token_expira` | `token_vigente` y `expira_iso` del Registry |
| `alerta_activa` | `true` si hay una fila en `ALERTAS` con `activa = 1` |

Respuesta de `GET /estaciones`:

```json
{
  "registry_disponible": true,
  "estaciones": [ { "...": "una estación como la de arriba" } ]
}
```

Las estaciones dadas de alta en el Registry que todavía no se han autenticado
nunca en la Central aparecen con `estado: "DESCONECTADA"` y `clave: false`.

La API **nunca** devuelve `clave_simetrica`, `credencial_hash`, `token_hash`
ni el token. Solo indica si existen (`clave`) y si el token sigue vigente.

### Operario

```json
{
  "id_operario": "FO-01",
  "ip": "10.0.0.20",
  "ultima_actividad": "2026-12-10T10:15:00"
}
```

### Riego

```json
{
  "id_peticion": "FO-01-3",
  "id_operario": "FO-01",
  "id_estacion": "WS-01",
  "tiempo_riego": 30,
  "caudal": 12.5,
  "volumen_acumulado": 87.5,
  "estado": "EN_CURSO"
}
```

### Alerta

Cuerpo de `PUT /alertas/<id_estacion>` enviado por `WM_W`:

```json
{
  "ciudad": "Alicante",
  "temperatura": -1.5,
  "motivo": "HELADA"
}
```

`motivo` puede ser `HELADA` o `LLUVIA`.

Respuesta de `GET /alertas`:

```json
[
  {
    "id_alerta": 4,
    "id_estacion": "WS-01",
    "ciudad": "Alicante",
    "temperatura": -1.5,
    "motivo": "HELADA",
    "fecha": "2026-12-10T10:15:00",
    "activa": 1
  }
]
```

### Clima

Cuerpo de `PUT /clima` enviado por `WM_W` en cada consulta (cada 4 segundos):

```json
{
  "openweather_disponible": true,
  "error": null,
  "ciudades": [
    {
      "id_estacion": "WS-01",
      "ciudad": "Alicante",
      "temperatura": 14.2,
      "descripcion": "clear sky",
      "llueve": false
    }
  ]
}
```

Si OpenWeather no responde, `WM_W` envía `openweather_disponible: false`, el
motivo en `error` y la lista `ciudades` vacía. La API registra un evento
`ERROR_CLIMA` (nivel `ERROR`) **solo cuando cambia** de disponible a no
disponible, y `CLIMA_RESTAURADO` (nivel `INFO`) cuando vuelve, para no llenar
la auditoría con un evento cada 4 segundos.

Respuesta de `GET /clima`:

```json
{
  "wmw_disponible": true,
  "openweather_disponible": true,
  "error": null,
  "ultima_actualizacion": "2026-12-10T10:15:04",
  "ciudades": [ { "...": "como en el PUT" } ]
}
```

### Evento de auditoría

```json
{
  "id_evento": 120,
  "fecha": "2026-12-10T10:15:00",
  "nivel": "ERROR",
  "accion": "ERROR_DESCIFRADO",
  "origen": "WS-01",
  "ip": "10.0.0.5",
  "descripcion": "Mensajes no comprensibles"
}
```

### Error

Todos los errores tienen el mismo formato:

```json
{ "error": "Estación no encontrada" }
```

---

## Códigos de respuesta

| Código | Cuándo |
|---|---|
| `200` | Consulta o actualización correcta |
| `201` | `PUT /alertas` crea una alerta nueva |
| `204` | `DELETE /alertas` correcto (sin cuerpo) |
| `400` | Falta un campo o tiene un formato incorrecto |
| `401` | `PUT` o `DELETE` sin la cabecera `X-API-Key` correcta |
| `404` | La estación, la alerta o la ruta no existe |
| `405` | Método no permitido en esa ruta |
| `503` | La BD no está disponible |

Las respuestas `400` y `404` de `PUT` y `DELETE` se registran en la auditoría
como `ERROR_API`.

---

## Configuración

Ningún parámetro va fijo en el código. Se leen de variables de entorno
(`.env`):

| Variable | Descripción |
|---|---|
| `API_PORT` | Puerto en el que escucha la API |
| `DB_PATH` | Ruta de la BD de la Central (en el volumen compartido) |
| `REGISTRY_URL` | URL base del `WM_Registry` |
| `REGISTRY_API_KEY` | API key para consultar el Registry |
| `API_KEY_WMW` | API key que `WM_W` envía en `X-API-Key` en `PUT` y `DELETE` |

`WM_W` y el Front reciben la dirección de la API en su propia variable
`API_URL`.

---

## Decisiones de diseño

- **Proceso aparte:** por la resiliencia (ver *Arquitectura*).
- **PUT para las alertas:** `WM_W` consulta el clima cada 4 segundos. `PUT` es
  idempotente, por lo que enviar la misma alerta varias veces no crea
  duplicados. La alerta se identifica por la estación indicada en la URL.
- **La API no para estaciones:** solo escribe en `ALERTAS`. La Central es la
  única que envía órdenes a las WS, así que la API no necesita conectarse a
  Kafka ni a los sockets.
- **Datos sensibles:** la API no expone claves, tokens ni credenciales; el
  Front solo necesita saber si existen y si el token está vigente.
- **Escritura protegida:** `PUT` y `DELETE` exigen la cabecera `X-API-Key`
  para que solo `WM_W` pueda crear o cancelar alertas. Los `GET` son públicos,
  porque el Front es una web pública.
- **CORS:** el Front se sirve desde un origen distinto, por lo que la API debe
  permitir peticiones de otros orígenes (`flask-cors`).
- **Varios navegadores a la vez:** la API no guarda sesiones; cada Front
  consulta los `GET` cada pocos segundos, así que se puede abrir en tantas
  pantallas como se quiera.
- **Errores controlados:** ninguna excepción sale de un endpoint. Si falla la
  BD, se responde `503` con el formato de error; si falla el Registry, se
  responde con los datos de la Central y `registry_disponible: false`.

---