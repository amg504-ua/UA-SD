"""Comunicación de la Central con API_Central (solo por Kafka).

- publicar_estado_api: publica cada pocos segundos una "foto" del estado.
- escuchar_auditoria_api: guarda en AUDITORIA los eventos que envía la API.
  (Las alertas de api.alertas.ce las consume otro hilo de la Central.)

API_Central no tiene base de datos ni lee la de la Central: recibe esta foto por
el topic ce.estado.api y responde a sus GET con ella. Así la API puede caer y
volver sin afectar al riego ni perder datos (la fuente de verdad es la BD de la
Central).

Un fallo aquí nunca debe parar la Central: todo va dentro de try/except.
"""

import json
import sqlite3
from datetime import datetime

import BD
import auditoria

TOPIC_ESTADO_API = "ce.estado.api"
TOPIC_AUDITORIA_API = "api.auditoria.ce"
SEGUNDOS_ENTRE_FOTOS = 3
LIMITE_RIEGOS = 200
LIMITE_ALERTAS = 200
LIMITE_AUDITORIA = 500

CONSULTA_ESTACIONES = """
    SELECT id_estacion, ubicacion, estado, caudal, volumen, operario, ip,
           clave_simetrica IS NOT NULL AS clave,
           EXISTS (SELECT 1 FROM ALERTAS a
                   WHERE a.id_estacion = w.id_estacion AND a.activa = 1) AS alerta_activa
    FROM WATERING_STATIONS w
    ORDER BY id_estacion
"""
CONSULTA_OPERARIOS = "SELECT id_operario, ip, ultima_actividad FROM OPERARIOS ORDER BY id_operario"
CONSULTA_RIEGOS = "SELECT * FROM RIEGOS ORDER BY rowid DESC LIMIT ?"
CONSULTA_ALERTAS = "SELECT * FROM ALERTAS ORDER BY id_alerta DESC LIMIT ?"
CONSULTA_AUDITORIA = "SELECT * FROM AUDITORIA ORDER BY id_evento DESC LIMIT ?"


def _filas(conexion, sql, parametros=()):
    """Ejecuta un SELECT y devuelve las filas como lista de diccionarios."""
    return [dict(fila) for fila in conexion.execute(sql, parametros).fetchall()]


def foto_estado():
    """Lee la BD de la Central y devuelve un diccionario con todo lo que muestra la API."""
    conexion = BD.obtener_conexion()
    try:
        conexion.row_factory = sqlite3.Row

        estaciones = _filas(conexion, CONSULTA_ESTACIONES)
        for estacion in estaciones:
            estacion["clave"] = bool(estacion["clave"])
            estacion["alerta_activa"] = bool(estacion["alerta_activa"])

        return {
            "fecha": datetime.now().isoformat(timespec="seconds"),
            "estaciones": estaciones,
            "operarios": _filas(conexion, CONSULTA_OPERARIOS),
            "riegos": _filas(conexion, CONSULTA_RIEGOS, (LIMITE_RIEGOS,)),
            "alertas": _filas(conexion, CONSULTA_ALERTAS, (LIMITE_ALERTAS,)),
            "auditoria": _filas(conexion, CONSULTA_AUDITORIA, (LIMITE_AUDITORIA,)),
        }
    finally:
        conexion.close()


def publicar_estado_api(productor, detener):
    """Hilo de la Central: publica la foto en ce.estado.api cada SEGUNDOS_ENTRE_FOTOS."""
    print(f"[API-PUB] Publicando el estado en {TOPIC_ESTADO_API} cada {SEGUNDOS_ENTRE_FOTOS} s", flush=True)
    habia_error = False

    while not detener.is_set():
        try:
            foto = foto_estado()
            productor.send(TOPIC_ESTADO_API, value=json.dumps(foto, ensure_ascii=False))
            if habia_error:
                print("[API-PUB] Publicación restablecida.", flush=True)
                habia_error = False
        except Exception as error:
            # Solo se avisa una vez por caída, para no llenar el log cada 3 s
            if not habia_error:
                print(f"[API-PUB][ERROR] No se pudo publicar el estado: {error}", flush=True)
                habia_error = True

        detener.wait(SEGUNDOS_ENTRE_FOTOS)


def escuchar_auditoria_api(consumidor, detener):
    """Hilo de la Central: lee api.auditoria.ce y guarda cada evento con registrar_evento.

    El mensaje es un JSON {fecha, accion, origen, ip, descripcion, nivel}.
    Un mensaje roto se ignora (y se avisa); el hilo nunca muere por él.
    """
    print(f"[API-AUD] Escuchando {TOPIC_AUDITORIA_API}...", flush=True)
    try:
        while not detener.is_set():
            try:
                mensajes = consumidor.poll(timeout_ms=500)
            except Exception as error:
                print(f"[API-AUD][ERROR] Kafka: {error}", flush=True)
                detener.wait(2)
                continue

            for registros in mensajes.values():
                for mensaje in registros:
                    try:
                        evento = json.loads(mensaje.value)
                        auditoria.registrar_evento(
                            evento["accion"],
                            evento.get("origen", "API_CENTRAL"),
                            evento.get("ip", "-"),
                            evento.get("descripcion", ""),
                            evento.get("nivel", "INFO"),
                        )
                    except (ValueError, KeyError, TypeError) as error:
                        print(f"[API-AUD][AVISO] Evento de la API mal formado ({error}): {mensaje.value}", flush=True)
    finally:
        consumidor.close()
