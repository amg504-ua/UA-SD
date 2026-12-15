# Registro de auditoría

## Descripción

`WM_Central` mantiene un registro estructurado de los eventos de seguridad y
operacionales del sistema. Para cada evento se guarda:

- Fecha y hora del evento.
- Quién lo produce y desde dónde (IP de la WS, IP del operario FO, ...).
- Qué acción se realiza.
- Parámetros o descripción del evento.

El registro se implementa en `WM_Central/auditoria.py` y solo lo usa
`WM_Central`, que es la única que escribe en su BD.

`API_Central` es un servicio aparte sin acceso a la BD: sus eventos
(`ERROR_API`, `ERROR_OPENWEATHER`, `OPENWEATHER_RESTAURADO`) los publica en el
topic `api.auditoria.ce` como JSON `{fecha, accion, origen, ip, descripcion,
nivel}`, y la Central los guarda con `registrar_evento` (hilo
`escuchar_auditoria_api` de `WM_Central/publicador_api.py`). Para consultarlos,
la API recibe los últimos 500 eventos en la foto de `ce.estado.api`.

---

## Almacenamiento

Los eventos se guardan en la tabla `AUDITORIA` de la base de datos SQLite
de la Central (ver `modelo_sqlite.md`).

Se elige una tabla en lugar de un fichero porque:

- La base de datos se despliega sobre un volumen persistente, mientras que los
  ficheros sueltos del contenedor se pierden en cada redespliegue.
- La Central puede enviar a `API_Central` los últimos eventos con una consulta
  (`ORDER BY id_evento DESC LIMIT 500`) y el Front puede filtrarlos por nivel.

Además, cada evento se imprime por consola con el prefijo `[AUDITORIA]`.

### Tabla AUDITORIA

| Campo | Descripción |
|---|---|
| `id_evento` (PK) | Identificador autoincremental |
| `fecha` | Fecha y hora local del evento en formato ISO 8601 (`2026-12-10T10:15:00`) |
| `nivel` | `INFO`, `AVISO` o `ERROR` |
| `accion` | Acción realizada (ver lista de acciones) |
| `origen` | Quién produce el evento: ID de la WS, ID del operario, `WM_W` o `CENTRAL` |
| `ip` | IP desde la que se produce el evento (`-` si no se conoce) |
| `descripcion` | Parámetros o descripción del evento |

---

## Función

```python
registrar_evento(accion, origen, ip, descripcion, nivel="INFO")
```

| Parámetro | Tipo | Descripción |
|---|---|---|
| `accion` | `str` | Uno de los valores de la lista de acciones |
| `origen` | `str` | Quién produce el evento |
| `ip` | `str` | IP de origen, o `"-"` si no se conoce |
| `descripcion` | `str` | Parámetros o descripción del evento |
| `nivel` | `str` | `INFO` (por defecto), `AVISO` o `ERROR` |

La fecha la calcula la propia función en el momento de la llamada.

La función **nunca lanza una excepción hacia fuera**. Si no puede escribir en
la BD, imprime el error por consola y sigue. Un fallo del registro de
auditoría no puede parar el riego ni tumbar la Central (resiliencia).

Cada llamada abre y cierra su propia conexión a SQLite (con `timeout`), porque
se llama desde varios hilos a la vez (`handle_client`, consumidores de Kafka,
menú).

Ejemplo:

```python
registrar_evento(
    "AUTH_FALLIDA", "WS-01", "10.0.0.5",
    "Credenciales incorrectas", nivel="AVISO"
)
```

---

## Lista de acciones

### Seguridad y conexión de las WS (bloque A)

| Acción | Nivel | Cuándo |
|---|---|---|
| `AUTH_OK` | `INFO` | Una WS se autentica correctamente y recibe su clave |
| `AUTH_FALLIDA` | `AVISO` | La WS no se puede autenticar. La descripción lleva el motivo del Registry: `NO_REGISTRADA`, `TOKEN_INVALIDO`, `TOKEN_CADUCADO` o `ID_DISTINTO` |
| `CLAVE_REVOCADA` | `AVISO` | La Central revoca la clave de una WS, que queda fuera de servicio |
| `WS_DESCONECTADA` | `AVISO` | Se cierra la conexión con el Monitor de una WS |
| `ERROR_DESCIFRADO` | `ERROR` | Un mensaje cifrado no se puede descifrar (mensajes no comprensibles) |
| `CIFRADO_RECUPERADO` | `INFO` | Las claves de la Central y de la WS vuelven a coincidir: la WS sale de `ERROR_CIFRADO` |
| `ERROR_REGISTRY` | `ERROR` | La Central no puede contactar con `WM_Registry` para validar un token (`REGISTRY_NO_DISPONIBLE` o error del Registry). No se registra como `AUTH_FALLIDA` porque no es culpa de la WS |

### Clima y API (bloque B)

| Acción | Nivel | Cuándo |
|---|---|---|
| `ALERTA_CLIMA` | `AVISO` | `WM_W` notifica una alerta (helada o lluvia). La registra la Central al recibirla de `api.alertas.ce` |
| `ALERTA_CANCELADA` | `INFO` | `WM_W` cancela una alerta. La registra la Central al recibirla de `api.alertas.ce` |
| `PARADA_CLIMA` | `AVISO` | La Central para la WS por una alerta activa (al acabar el riego en curso, o al momento si no riega) y la pasa a `ALERTA_CLIMA` |
| `RESTAURADA_CLIMA` | `INFO` | La Central restaura una WS al cancelarse su alerta |
| `ERROR_API` | `ERROR` | Petición a `API_Central` mal formada (llega por `api.auditoria.ce`) |
| `ERROR_OPENWEATHER` | `ERROR` | `WM_W` informa de que OpenWeather no responde (solo al pasar de disponible a no disponible) |
| `OPENWEATHER_RESTAURADO` | `INFO` | `WM_W` informa de que OpenWeather vuelve a responder |

### Estado de las WS y riegos (código existente de la Central)

| Acción | Nivel | Cuándo |
|---|---|---|
| `FUGA` | `ERROR` | El Monitor avisa de una fuga |
| `FUGA_RESUELTA` | `INFO` | El Monitor avisa de que la fuga está resuelta |
| `AVERIA` | `ERROR` | El Monitor avisa de que el Engine no responde |
| `AVERIA_RESUELTA` | `INFO` | El Engine vuelve a responder |
| `BLOQUEO` | `AVISO` | La Central pone una WS fuera de servicio |
| `ACTIVACION` | `INFO` | La Central reactiva una WS |
| `FO_CONECTADO` | `INFO` | Un operario se conecta |
| `RIEGO_AUTORIZADO` | `INFO` | La Central autoriza una petición de riego |
| `RIEGO_DENEGADO` | `AVISO` | La Central deniega una petición de riego |
| `RIEGO_FINALIZADO` | `INFO` | Llega el `RESUMEN_RIEGO` del Engine |
| `RIEGO_INTERRUMPIDO` | `AVISO` | Un riego se interrumpe antes de terminar |
| `MENSAJE_INVALIDO` | `AVISO` | Llega un mensaje con formato incorrecto (socket de una WS o solicitud de riego mal formada) |
| `ERROR_KAFKA` | `ERROR` | Falla el envío de un mensaje a Kafka |

Las acciones de esta última tabla las añade quien modifique la parte de la
Central correspondiente.

---

## Origen e IP de cada evento

| Quién produce el evento | `origen` | `ip` |
|---|---|---|
| Una WS (por su socket) | ID de la WS | IP del socket (`addr[0]` en `handle_client`) |
| Un operario FO | ID del operario | IP del FO guardada en `OPERARIOS` (llega en `NUEVO_FO_CONECTADO`) |
| `WM_W` a través de `API_Central` | `WM_W` | IP del cliente de la petición HTTP |
| El menú o la lógica de la Central | `CENTRAL` | `-` |

Mientras `NUEVO_FO_CONECTADO` no lleve la IP del FO y no exista la tabla
`OPERARIOS`, los eventos de los FO se registran con `ip = "-"`.

---

## Reglas

- El registro **nunca** guarda tokens, credenciales ni claves simétricas, ni
  siquiera en los eventos de autenticación fallida. Tampoco se copia el mensaje
  `AUTENTICAR` completo en la descripción.
- Los eventos no se modifican ni se borran nunca, tampoco al reiniciar la Central.
- Solo se usan las acciones de esta lista. Si hace falta una nueva, se añade
  primero a este documento.
- Los eventos de nivel `ERROR` son los que el Front muestra como mensajes de
  error.
