# API_Central

## Descripción

`API_Central` expone un API REST que permite:

- Consultar el estado de las Watering Stations, los operarios (`WM_FO`) y los
  riegos.
- Recibir de `WM_W` las alertas climáticas y su cancelación.
- Servir al Front los datos necesarios para mostrar el panel de la Central.

Lee y escribe en la misma base de datos SQLite que `WM_Central`
(ver `modelo_sqlite.md`).

Todas las peticiones y respuestas usan JSON. Los nombres de los campos
coinciden con los nombres de las columnas de la base de datos.

---

## Endpoints

| Método | Ruta | Consumidor | Descripción |
|---|---|---|---|
| `GET` | `/estaciones` | Front | Lista todas las estaciones |
| `GET` | `/estaciones/<id_estacion>` | Front | Devuelve una estación |
| `GET` | `/operarios` | Front | Lista los operarios |
| `GET` | `/riegos` | Front | Lista los riegos en curso. Con `?estado=FINALIZADO` o `?estado=INTERRUMPIDO` devuelve el historial |
| `GET` | `/alertas` | Front | Lista las alertas activas. Con `?todas=1` incluye también las canceladas |
| `PUT` | `/alertas/<id_estacion>` | `WM_W` | Crea o actualiza la alerta activa de una estación |
| `DELETE` | `/alertas/<id_estacion>` | `WM_W` | Cancela la alerta activa de una estación (`activa = 0`) |
| `GET` | `/auditoria?limite=N` | Front | Devuelve los últimos `N` eventos del registro de auditoría (por defecto 50) |

Opcional:

| Método | Ruta | Consumidor | Descripción |
|---|---|---|---|
| `PUT` | `/clima/<id_estacion>` | `WM_W` | Actualiza el último clima consultado de la estación, aunque no haya alerta |

---

## Formato de los datos

### Estación

```json
{
  "id_estacion": "WS-01",
  "ubicacion": "Alicante",
  "estado": "DISPONIBLE",
  "registrada": true,
  "token": true,
  "ip": "10.0.0.5"
}
```

- `token` indica si la estación tiene una clave simétrica asignada.
- La API **nunca** devuelve `clave_simetrica` ni `credencial_hash`.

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
| `404` | La estación o la alerta no existe |

---

## Decisiones de diseño

- **PUT para las alertas:** `WM_W` consulta el clima cada 4 segundos. `PUT` es
  idempotente, por lo que enviar la misma alerta varias veces no crea
  duplicados. La alerta se identifica por la estación indicada en la URL.
- **Datos sensibles:** la API no expone claves ni credenciales; el Front solo
  necesita saber si la estación tiene clave (`token`).
- **CORS:** el Front se sirve desde un origen distinto, por lo que la API debe
  permitir peticiones de otros orígenes (`flask-cors`).
- **Efecto de las alertas:** al recibir una alerta, la Central pasa la estación
  a `ALERTA_CLIMA` (si está regando, espera a que termine el riego). Al
  cancelarse, la reactiva a `DISPONIBLE`.
- **Opcional:** proteger `PUT` y `DELETE` con una cabecera `X-API-Key` para que
  solo `WM_W` pueda crear o cancelar alertas.
