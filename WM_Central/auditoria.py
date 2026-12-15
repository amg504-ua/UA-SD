import BD
from datetime import datetime

NIVELES = ("INFO", "AVISO", "ERROR")
ACCIONES = {
    # Seguridad y conexión de las WS (bloque A)
    "AUTH_OK", "AUTH_FALLIDA", "CLAVE_REVOCADA", "WS_DESCONECTADA",
    "ERROR_DESCIFRADO", "ERROR_REGISTRY", "CIFRADO_RECUPERADO",
    # Clima y API (bloque B)
    "ALERTA_CLIMA", "ALERTA_CANCELADA", "PARADA_CLIMA", "RESTAURADA_CLIMA",
    "ERROR_API", "ERROR_OPENWEATHER", "OPENWEATHER_RESTAURADO",
    # Estado de las WS y riegos
    "FUGA", "FUGA_RESUELTA", "AVERIA", "AVERIA_RESUELTA",
    "BLOQUEO", "ACTIVACION", "FO_CONECTADO",
    "RIEGO_AUTORIZADO", "RIEGO_DENEGADO", "RIEGO_FINALIZADO", "RIEGO_INTERRUMPIDO",
    "MENSAJE_INVALIDO", "ERROR_KAFKA", 
}

def registrar_evento(accion, origen, ip, descripcion, nivel="INFO"):
    """Función para registrar eventos en la tabla auditorías"""

    fecha = datetime.now().isoformat(timespec="seconds")

    if accion not in ACCIONES:
        print(f"[AUDITORIA] Accion [{accion}] incorrecta", flush=True)

    origen = origen or "-"
    ip = ip or "-"
    descripcion = "" if descripcion is None else str(descripcion)

    if nivel not in NIVELES:
        nivel = "ERROR"

    try:
        BD.registrar_evento_auditoria(fecha, nivel, accion, origen, ip, descripcion)
    except Exception as error:
        print(f"[AUDITORIA] No se pudo guardar el evento {accion}: {error}", flush=True)
    
    print(f"[AUDITORIA] {fecha} | {nivel} | {accion} | {origen}@{ip} | {descripcion}", flush=True)