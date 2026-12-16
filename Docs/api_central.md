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

### Servicio independiente, sin base de datos

`API_Central` es un **servicio aparte** (`API_Central/API_Central.py`, con su
propio contenedor y su propio servicio en Railway). **No tiene base de datos
ni lee la de la Central**: se comunica con `WM_Central` solo por Kafka.

Motivo: la guía de corrección (apartado *Resiliencia*) exige que, si el
profesor detiene `API_Central`, el riego siga funcionando, y que al volver a
levantarla el sistema se recupere sin reiniciar ningún otro módulo. Además,
Railway no permite compartir un volumen entre dos servicios, así que la API no
podría abrir la SQLite de la Central.

La fuente de verdad es la BD de la Central. La API no guarda nada de forma
persistente: puede caer y volver sin perder datos.

### Comunicación con WM_Central (Kafka)

| Topic | De → a | Contenido |
|---|---|---|
| `ce.estado.api` | Central → API | Cada 3 s, una "foto" JSON: `fecha`, `estaciones`, `operarios`, `riegos` (últimos 200), `alertas` (últimas 200) y `auditoria` (últimos 500 eventos) |
| `api.alertas.ce` | API → Central | Altas y bajas de alertas de `WM_W` |
| `api.auditoria.ce` | API → Central | Eventos de auditoría de la API (`ERROR_API`, `ERROR_OPENWEATHER`...) |

- La Central publica la foto desde `WM_Central/publicador_api.py`
  (`publicar_estado_api`), y guarda los eventos de `api.auditoria.ce` con
  `escuchar_auditoria_api`.
- La API guarda la última foto **en memoria** y responde a todos los `GET` con
  ella. Al arrancar, en 3 s tiene la primera. Si aún no ha llegado ninguna,
  responde `503`.
- Si pasan más de 10 s sin foto, `central_disponible` pasa a `false`: la API
  sigue respondiendo con la última foto que tiene.

Mensajes de `api.alertas.ce`:

```json
{"accion": "ALTA", "id_estacion": "WS-01", "ciudad": "Alicante", "temperatura": -1.5, "motivo": "HELADA", "ip": "1.2.3.4", "fecha": "2026-12-13T10:15:00"}
{"accion": "BAJA", "id_estacion": "WS-01", "ip": "1.2.3.4", "fecha": "2026-12-13T11:00:00"}
```

### Cómo se aplican las alertas

1. `WM_W` envía `PUT /alertas/<id_estacion>`. La API valida los datos,
   publica un `ALTA` en `api.alertas.ce` y responde `202` (aceptada).
2. Un consumidor de `WM_Central` lee `api.alertas.ce`, guarda la alerta en la
   tabla `ALERTAS` y registra `ALERTA_CLIMA`. Si la WS está `DISPONIBLE`, llama a
   `forzar_fuera_servicio(id, productor, "ALERTA_CLIMA")` y registra
   `PARADA_CLIMA`. Si está `REGANDO`, el riego termina con normalidad y la
   alerta se aplica tras el `RESUMEN_RIEGO`. Si está desconectada, se aplica
   cuando se autentica. También se aplica si la WS vuelve a `DISPONIBLE` tras
   una fuga o una avería (`aplicar_alerta_pendiente`).
   `WM_W` repite la alerta cada 4 s: si ya hay una activa, solo se actualizan
   los datos y no se registra otra vez `ALERTA_CLIMA`.
3. `WM_W` envía `DELETE /alertas/<id_estacion>` cuando el clima vuelve a ser
   favorable. La API publica una `BAJA`; la Central pone `activa = 0`, registra
   `ALERTA_CANCELADA` y, si la WS está en `ALERTA_CLIMA`, llama a
   `forzar_activacion` y registra `RESTAURADA_CLIMA`.

Si la API está caída, `WM_W` no puede notificar alertas nuevas, pero las que ya
están en la BD de la Central se siguen aplicando y el riego continúa. Si la
Central está caída, Kafka guarda los mensajes y la Central los lee al volver.

### Datos del Registry

Si una estación está registrada y cuándo caduca su token no está en la BD de la
Central, sino en la del `WM_Registry`. Para `GET /estaciones`, la API consulta
`GET /api/ws` del Registry (con la cabecera `X-API-Key`) y une los datos por
`id_estacion`.

Si el Registry no responde, la API devuelve igualmente las estaciones de la
Central, con `registrada`, `token_vigente` y `token_expira` a `null` y
`registry_disponible: false`. Una caída del Registry no rompe la API: la consulta tiene un *timeout* de 3 s.
Si `REGISTRY_URL` o `REGISTRY_API_KEY` no están definidas, la API arranca igual
y esos campos van siempre a `null`.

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
| `GET` | `/estado` | Front | Comprueba que la API responde y si recibe datos de la Central y del Registry |
| `GET` | `/estaciones` | Front | Lista todas las estaciones |
| `GET` | `/estaciones/<id_estacion>` | Front | Devuelve una estación |
| `GET` | `/operarios` | Front | Lista los operarios |
| `GET` | `/riegos` | Front | Lista los riegos en curso. Con `?estado=FINALIZADO` o `?estado=INTERRUMPIDO` devuelve el historial |
| `GET` | `/alertas` | Front | Lista las alertas activas. Con `?todas=1` incluye también las canceladas |
| `PUT` | `/alertas/<id_estacion>` | `WM_W` | Notifica una alerta de clima (la API la reenvía a la Central) |
| `DELETE` | `/alertas/<id_estacion>` | `WM_W` | Cancela la alerta de una estación (la API lo reenvía a la Central) |
| `PUT` | `/clima` | `WM_W` | Informa del clima consultado y de si OpenWeather está disponible |
| `GET` | `/clima` | Front | Devuelve el último clima de cada ciudad y el estado de `WM_W` y OpenWeather |
| `GET` | `/auditoria` | Front | Devuelve los últimos eventos del registro de auditoría |

Parámetros de `GET /auditoria`:

- `limite=N`: número de eventos (por defecto 50, máximo 500).
- `nivel=ERROR`: solo los eventos de ese nivel. El Front lo usa para mostrar
  los mensajes de error.

Las listas siempre van dentro de un objeto con el nombre del recurso:
`{"operarios": [...]}`, `{"riegos": [...]}`, `{"alertas": [...]}` y
`{"eventos": [...]}` (en `/auditoria`, ordenados del más reciente al más
antiguo). Un parámetro con un valor no válido (`estado` desconocido, `limite`
que no es un número...) devuelve `400`.

Cualquier otra ruta devuelve `404` y cualquier método no previsto en una ruta,
`405`.

---

## Formato de los datos

### Estado de la API

Respuesta de `GET /estado`:

```json
{
  "api": "OK",
  "central_disponible": true,
  "ultima_actualizacion": "2026-12-13T10:15:03",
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
  "central_disponible": true,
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

`motivo` puede ser `HELADA` o `LLUVIA`. La respuesta es `202` con el mensaje
que se ha enviado a la Central (ver *Comunicación con WM_Central*). La alerta
aparece en `GET /alertas` en la siguiente foto, unos 3 s después.

Respuesta de `GET /alertas`:

```json
{
  "alertas": [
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
}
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
`ERROR_OPENWEATHER` (nivel `ERROR`) **solo cuando cambia** de disponible a no
disponible, y `OPENWEATHER_RESTAURADO` (nivel `INFO`) cuando vuelve, para no llenar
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
| `202` | `PUT` o `DELETE /alertas` aceptado y enviado a la Central por Kafka |
| `400` | Falta un campo o tiene un formato incorrecto |
| `401` | `PUT` o `DELETE` sin la cabecera `X-API-Key` correcta |
| `404` | La estación o la ruta no existe |
| `405` | Método no permitido en esa ruta |
| `503` | Aún no ha llegado ninguna foto de la Central, o Kafka no responde al enviar una alerta |

Las respuestas `400` de `PUT` se registran en la auditoría
como `ERROR_API`.

---

## Configuración

Ningún parámetro va fijo en el código. Se leen de variables de entorno
(`.env`):

| Variable | Descripción |
|---|---|
| `API_PORT` | Puerto en el que escucha la API (en Railway se usa `PORT`, como en el Registry) |
| `KAFKA_HOST`, `KAFKA_PORT` | Kafka (los mismos valores que usa `WM_Central`) |
| `REGISTRY_URL` | URL base del `WM_Registry` |
| `REGISTRY_API_KEY` | API key para consultar el Registry |
| `API_KEY_WMW` | API key que `WM_W` envía en `X-API-Key` en `PUT` y `DELETE` |

`WM_W` y el Front reciben la dirección de la API en su propia variable
`API_URL`.

---

## Decisiones de diseño

- **Servicio aparte y sin BD:** por la resiliencia y porque Railway no comparte
  volúmenes (ver *Arquitectura*).
- **PUT para las alertas:** `WM_W` consulta el clima cada 4 segundos. `PUT` es
  idempotente, por lo que enviar la misma alerta varias veces no crea
  duplicados. La alerta se identifica por la estación indicada en la URL.
- **La API no para estaciones:** solo reenvía la alerta a la Central por
  Kafka. La Central es la única que escribe en su BD y envía órdenes a las WS.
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
- **Errores controlados:** ninguna excepción sale de un endpoint. Si no hay datos
  de la Central o Kafka falla, se responde `503` con el formato de error; si falla el Registry, se
  responde con los datos de la Central y `registry_disponible: false`.

---