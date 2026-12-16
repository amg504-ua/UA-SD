# Topics de Kafka

### Definición de los Topics

| Topic | Productor | Consumidor | Finalidad | Cifrado |
|---|---|---|---|---|
| `ce.estados.fo` | `WM_Central` | `WM_FO` | `Enviar estados de todas las WS a los operarios` | No |
| `fo.estados.ce` | `WM_FO` | `WM_Central` | `Avisar a la Central de que un operario se ha conectado e informar de su IP` | No |
| `fo.peticion_riego.ce` | `WM_FO` | `WM_Central` | `Enviar solicitudes de riego provenientes de la aplicación del operario` | No |
| `fo.confirmaciones.ce` | `WM_FO` | `WM_Central` | `Confirmar la recepción de un resumen de riego` | No |
| `ce.eventos.fo` | `WM_Central` | `WM_FO` |`Comunicar al operario la autorización / denegación, evolución y resultado del riego` | No |
| `ce.ordenes.e` | `WM_Central` | `WM_WS_E` |`Envía orden de riego` | Sí |
| `e.eventos.ce` | `WM_WS_E` | `WM_Central` | `Comunicar estado del riego` | Sí |
| `ce.estado.api` | `WM_Central` | `API_Central` | `Enviar cada 3 s una foto del estado del sistema` | No |
| `api.alertas.ce` | `API_Central` | `WM_Central` | `Reenviar las altas y bajas de alertas de clima de WM_W` | No |
| `api.auditoria.ce` | `API_Central` | `WM_Central` | `Enviar los eventos de auditoría de la API` | No |

Los tres topics con `API_Central` usan mensajes JSON, descritos en
`api_central.md` (*Comunicación con WM_Central*).
---

### Definición de los Mensajes

| Topic | Mensaje |
|---|---|
| `fo.estados.ce` | `NUEVO_FO_CONECTADO#ID_OPERARIO#IP` |
| `fo.peticion_riego.ce` | `ID_PETICION#SOLICITUD_RIEGO#ID_OPERARIO#ID_ESTACION#TIEMPO_RIEGO` |
| `fo.confirmaciones.ce` | `ID_PETICION#RESUMEN_RECIBIDO#ID_OPERARIO` |
| `ce.ordenes.e` | `ID_ESTACION#CIFRADO(ID_PETICION#ORDEN_RIEGO#ID_OPERARIO#ID_ESTACION#TIEMPO_RIEGO)` |
| `e.eventos.ce` | `ID_ESTACION#CIFRADO(ID_PETICION#DATOS_RIEGO#ID_OPERARIO#ID_ESTACION#CAUDAL#VOLUMEN_ACUMULADO)` |
| `e.eventos.ce` | `ID_ESTACION#CIFRADO(ID_PETICION#RESUMEN_RIEGO#ID_OPERARIO#ID_ESTACION#TIEMPO_RIEGO#LITROS_SUMINISTRADOS)` |
| `ce.eventos.fo` | `ID_PETICION#RIEGO_AUTORIZADO#ID_OPERARIO#ID_ESTACION` |
| `ce.eventos.fo` | `ID_PETICION#RIEGO_DENEGADO#ID_OPERARIO#ID_ESTACION#MOTIVO` |
| `ce.eventos.fo` | `ID_PETICION#DATOS_RIEGO#ID_OPERARIO#ID_ESTACION#CAUDAL#VOLUMEN_ACUMULADO` |
| `ce.eventos.fo` | `ID_PETICION#RESUMEN_RIEGO#ID_OPERARIO#ID_ESTACION#TIEMPO_RIEGO#LITROS_SUMINISTRADOS` |
| `ce.eventos.fo` | `ID_PETICION#RIEGO_INTERRUMPIDO#ID_OPERARIO#ID_ESTACION#MOTIVO` |
| `ce.estados.fo` | `ID_ESTACION#ESTADO#UBICACION#CAUDAL#VOLUMEN_ACUMULADO#ID_OPERARIO` |
---

### Cifrado de los mensajes entre WM_Central y WM_WS_E

- Los mensajes de `ce.ordenes.e` y `e.eventos.ce` se cifran con la clave
  simétrica única de cada estación, obtenida por `WM_WS_M` al autenticarse en
  `WM_Central` y entregada a `WM_WS_E` en `CONEXION_ENGINE#ID_ESTACION#CLAVE`.
- `ID_ESTACION` viaja en claro al principio del mensaje para que el receptor
  sepa con qué clave descifrar. El resto del mensaje original viaja cifrado.
- Si un mensaje no se puede descifrar (clave revocada o incorrecta), se
  descarta y se registra en el log de auditoría.
- Un `WM_WS_E` sin clave ignora las órdenes recibidas.
- Los topics con `WM_FO` no se cifran, como indica el enunciado.

### Estados publicados en `ce.estados.fo`

El campo `ESTADO` puede tomar los valores definidos en `modelo_sqlite.md`:
`DESCONECTADA`, `DISPONIBLE`, `REGANDO`, `FUGA`, `AVERIADA`,
`OUT_OF_SERVICE`, `ALERTA_CLIMA`, `SIN_CLAVE` y `ERROR_CIFRADO`.

### IP de los operarios

Kafka no informa a `WM_Central` de la IP del productor de un mensaje. Por
ello, `WM_FO` envía su IP en `NUEVO_FO_CONECTADO` y `WM_Central` la guarda
en la tabla `OPERARIOS` para usarla en el log de auditoría. La IP se obtiene
de la variable de entorno `FO_IP`, ya que dentro de un contenedor Docker la IP
local es la interna del contenedor.
