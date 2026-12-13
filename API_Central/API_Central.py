"""API_Central: API REST del sistema de riego (consulta de estado y alertas de WM_W).

Es un servicio independiente de la Central: NO tiene base de datos ni lee la de
la Central. Todo pasa por Kafka:
  - ce.estado.api     (Central -> API): foto del estado cada 3 s. La API guarda
                      la última en memoria y responde a los GET con ella.
  - api.alertas.ce    (API -> Central): altas y bajas de alertas de clima.
  - api.auditoria.ce  (API -> Central): eventos de auditoría de la API.
Si la API cae, la Central sigue regando; al volver, en 3 s tiene la foto otra vez.
"""

import hmac
import json
import sys
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime

from flask import Flask, jsonify, request
from flask_cors import CORS
from kafka import KafkaConsumer, KafkaProducer

from Common.config import load_api_config, load_registry_client_config

app = Flask(__name__)
CORS(app)
app.json.ensure_ascii = False

API_KEY_WMW = None
KAFKA_SERVIDOR = None
REGISTRY_URL = None
REGISTRY_API_KEY = None
TIMEOUT_REGISTRY = 3

TOPIC_ESTADO = "ce.estado.api"
TOPIC_ALERTAS = "api.alertas.ce"
TOPIC_AUDITORIA = "api.auditoria.ce"
SEGUNDOS_CENTRAL_CAIDA = 10     # la Central publica cada 3 s

#======= FOTO DEL ESTADO (Central -> API) =======#

foto = None                     # último JSON recibido de ce.estado.api
foto_recibida = None            # time.monotonic() de cuando llegó
bloqueo_foto = threading.Lock()

def escuchar_estado_central():
    """Hilo: lee ce.estado.api y guarda la última foto. Si Kafka cae, reintenta."""
    global foto, foto_recibida
    while True:
        consumidor = None
        try:
            consumidor = KafkaConsumer(
                TOPIC_ESTADO,
                bootstrap_servers=KAFKA_SERVIDOR,
                group_id=None,              # no hace falta guardar offsets: solo interesa la última foto
                auto_offset_reset="latest",
                value_deserializer=lambda mensaje: json.loads(mensaje.decode("utf-8")),
            )
            print(f"[API][KAFKA] Escuchando {TOPIC_ESTADO}", flush=True)
            for mensaje in consumidor:
                if isinstance(mensaje.value, dict):
                    with bloqueo_foto:
                        foto = mensaje.value
                        foto_recibida = time.monotonic()
        except Exception as error:
            print(f"[API][KAFKA][ERROR] Consumidor de {TOPIC_ESTADO}: {error}. Reintento en 5 s", flush=True)
        finally:
            if consumidor is not None:
                try:
                    consumidor.close()
                except Exception:
                    pass
        time.sleep(5)

def central_disponible():
    """True si la última foto de la Central es reciente."""
    with bloqueo_foto:
        return foto_recibida is not None and time.monotonic() - foto_recibida <= SEGUNDOS_CENTRAL_CAIDA

def datos_central(clave):
    """Copia de una lista de la foto (estaciones, riegos...), o None si aún no hay foto."""
    with bloqueo_foto:
        if foto is None:
            return None
        return [dict(elemento) for elemento in foto.get(clave, [])]

def sin_datos():
    return jsonify({"error": "Todavía no hay datos de la Central"}), 503

#======= PRODUCTOR (API -> Central) =======#

productor = None
bloqueo_productor = threading.Lock()

def publicar(topic, datos):
    """Publica un JSON en Kafka y espera la confirmación. Devuelve True o False; nunca lanza."""
    global productor
    with bloqueo_productor:
        try:
            if productor is None:
                productor = KafkaProducer(
                    bootstrap_servers=KAFKA_SERVIDOR,
                    value_serializer=lambda d: json.dumps(d, ensure_ascii=False).encode("utf-8"),
                    max_block_ms=5000,
                )
            productor.send(topic, value=datos).get(timeout=5)
            return True
        except Exception as error:
            print(f"[API][KAFKA][ERROR] No se pudo publicar en {topic}: {error}", flush=True)
            if productor is not None:
                try:
                    productor.close(timeout=1)
                except Exception:
                    pass
            productor = None        # se vuelve a crear en el siguiente intento
            return False

def registrar_evento(accion, ip, descripcion, nivel="INFO"):
    """Envía un evento de auditoría a la Central (api.auditoria.ce). Nunca lanza."""
    evento = {
        "fecha": datetime.now().isoformat(timespec="seconds"),
        "accion": accion,
        "origen": "WM_W",
        "ip": ip or "-",
        "descripcion": descripcion,
        "nivel": nivel,
    }
    print(f"[AUDITORIA] {evento['fecha']} {nivel} {accion} WM_W ({evento['ip']}): {descripcion}", flush=True)
    publicar(TOPIC_AUDITORIA, evento)

#======= REGISTRY =======#

def consultar_registry():
    """Pide GET /api/ws al Registry.

    Devuelve un diccionario {id_estacion: datos del Registry}, o None si no hay
    Registry configurado o no responde. Nunca lanza excepciones.
    """
    if REGISTRY_URL is None:
        return None
    peticion = urllib.request.Request(
        f"{REGISTRY_URL}/api/ws",
        headers={"X-API-Key": REGISTRY_API_KEY, "Accept": "application/json"},
    )
    try:
        with urllib.request.urlopen(peticion, timeout=TIMEOUT_REGISTRY) as respuesta:
            datos = json.loads(respuesta.read().decode("utf-8"))
        return {ws["id"]: ws for ws in datos["estaciones"]}
    except (urllib.error.URLError, TimeoutError, OSError, ValueError, KeyError, TypeError) as error:
        print(f"[API][AVISO] Registry no disponible: {error}", flush=True)
        return None

def anadir_registry(estacion, registro):
    """Añade registrada, token_vigente y token_expira (a null si el Registry no responde)."""
    if registro is None:
        estacion["registrada"] = None
        estacion["token_vigente"] = None
        estacion["token_expira"] = None
        return estacion
    datos = registro.get(estacion["id_estacion"])
    estacion["registrada"] = datos is not None
    estacion["token_vigente"] = bool(datos.get("token_vigente")) if datos else False
    estacion["token_expira"] = datos.get("expira_iso") if datos else None
    return estacion

def estacion_solo_registry(datos):
    """Estación dada de alta en el Registry que nunca se ha autenticado en la Central."""
    estacion = {
        "id_estacion": datos["id"],
        "ubicacion": datos.get("ubicacion"),
        "estado": "DESCONECTADA",
        "caudal": 0,
        "volumen": 0,
        "operario": None,
        "ip": None,
        "clave": False,
        "alerta_activa": False,
    }
    return anadir_registry(estacion, {datos["id"]: datos})

#======= ENDPOINTS DE CONSULTA =======#

@app.get("/estado")
def estado():
    """Comprueba que la API responde y si recibe datos de la Central y del Registry."""
    with bloqueo_foto:
        ultima = foto.get("fecha") if foto else None
    return jsonify({
        "api": "OK",
        "central_disponible": central_disponible(),
        "ultima_actualizacion": ultima,
        "registry_disponible": consultar_registry() is not None,
    }), 200

@app.errorhandler(404)
def no_encontrado(error):
    return jsonify({"error": "Ruta no encontrada"}), 404

@app.errorhandler(405)
def metodo_no_permitido(error):
    return jsonify({"error": "Método no permitido"}), 405

@app.get("/estaciones")
def estaciones():
    lista = datos_central("estaciones")
    if lista is None:
        return sin_datos()
    registro = consultar_registry()
    lista = [anadir_registry(estacion, registro) for estacion in lista]
    if registro is not None:
        en_central = {estacion["id_estacion"] for estacion in lista}
        for id_estacion, datos in registro.items():
            if id_estacion not in en_central:
                lista.append(estacion_solo_registry(datos))
        lista.sort(key=lambda estacion: estacion["id_estacion"])
    return jsonify({
        "central_disponible": central_disponible(),
        "registry_disponible": registro is not None,
        "estaciones": lista,
    }), 200

@app.get("/estaciones/<id_estacion>")
def estacion(id_estacion):
    lista = datos_central("estaciones")
    if lista is None:
        return sin_datos()
    registro = consultar_registry()
    for elemento in lista:
        if elemento["id_estacion"] == id_estacion:
            return jsonify(anadir_registry(elemento, registro)), 200
    if registro is not None and id_estacion in registro:
        return jsonify(estacion_solo_registry(registro[id_estacion])), 200
    return jsonify({"error": "Estación no encontrada"}), 404

@app.get("/operarios")
def operarios():
    """Lista los operarios (FO) que se han conectado alguna vez."""
    lista = datos_central("operarios")
    if lista is None:
        return sin_datos()
    return jsonify({"operarios": lista}), 200

ESTADOS_RIEGO = ("EN_CURSO", "FINALIZADO", "INTERRUMPIDO")

@app.get("/riegos")
def riegos():
    """Lista los riegos en curso, o los de otro estado con ?estado=..."""
    estado_pedido = request.args.get("estado", "EN_CURSO")
    if estado_pedido not in ESTADOS_RIEGO:
        return jsonify({"error": f"Estado no válido. Usa uno de: {', '.join(ESTADOS_RIEGO)}"}), 400
    lista = datos_central("riegos")
    if lista is None:
        return sin_datos()
    lista = sorted((r for r in lista if r.get("estado") == estado_pedido), key=lambda r: r["id_peticion"])
    return jsonify({"riegos": lista}), 200

@app.get("/alertas")
def alertas():
    """Lista las alertas activas, o todas con ?todas=1."""
    lista = datos_central("alertas")
    if lista is None:
        return sin_datos()
    if request.args.get("todas") != "1":
        lista = [a for a in lista if a.get("activa") == 1]
    lista.sort(key=lambda a: a.get("fecha") or "", reverse=True)
    return jsonify({"alertas": lista}), 200

NIVELES_AUDITORIA = ("INFO", "AVISO", "ERROR")

@app.get("/auditoria")
def auditoria():
    """Devuelve los últimos eventos de auditoría (?limite=N, ?nivel=ERROR)."""
    try:
        limite = int(request.args.get("limite", "50"))
    except ValueError:
        return jsonify({"error": "El límite debe ser un número entero"}), 400
    if limite < 1 or limite > 500:
        return jsonify({"error": "El límite debe estar entre 1 y 500"}), 400

    nivel = request.args.get("nivel")
    if nivel is not None and nivel not in NIVELES_AUDITORIA:
        return jsonify({"error": f"Nivel no válido. Usa uno de: {', '.join(NIVELES_AUDITORIA)}"}), 400

    lista = datos_central("auditoria")
    if lista is None:
        return sin_datos()
    if nivel is not None:
        lista = [e for e in lista if e.get("nivel") == nivel]
    return jsonify({"eventos": lista[:limite]}), 200

#======= ALERTAS DE WM_W (API -> Central) =======#

def clave_wmw_valida():
    """True si la petición trae la API key de WM_W en la cabecera X-API-Key."""
    recibida = request.headers.get("X-API-Key", "")
    return hmac.compare_digest(recibida, API_KEY_WMW)

def ip_cliente():
    reenviada = request.headers.get("X-Forwarded-For")
    return reenviada.split(",")[0].strip() if reenviada else request.remote_addr

MOTIVOS_ALERTA = ("HELADA", "LLUVIA")

@app.put("/alertas/<id_estacion>")
def crear_alerta(id_estacion):
    """WM_W notifica una alerta de clima. La API la reenvía a la Central por Kafka."""
    ip = ip_cliente()
    if not clave_wmw_valida():
        return jsonify({"error": "API key incorrecta o ausente"}), 401

    datos = request.get_json(silent=True)
    if not isinstance(datos, dict):
        registrar_evento("ERROR_API", ip, f"PUT /alertas/{id_estacion}: el cuerpo no es un JSON", "ERROR")
        return jsonify({"error": "El cuerpo debe ser un JSON"}), 400

    ciudad = datos.get("ciudad")
    temperatura = datos.get("temperatura")
    motivo = datos.get("motivo")
    if (not isinstance(ciudad, str) or not ciudad.strip()
            or not isinstance(temperatura, (int, float)) or isinstance(temperatura, bool)
            or motivo not in MOTIVOS_ALERTA):
        registrar_evento("ERROR_API", ip, f"PUT /alertas/{id_estacion}: datos incorrectos {datos}", "ERROR")
        return jsonify({"error": "Hacen falta ciudad (texto), temperatura (número) y motivo (HELADA o LLUVIA)"}), 400

    alerta = {
        "accion": "ALTA",
        "id_estacion": id_estacion,
        "ciudad": ciudad,
        "temperatura": temperatura,
        "motivo": motivo,
        "ip": ip,
        "fecha": datetime.now().isoformat(timespec="seconds"),
    }
    if not publicar(TOPIC_ALERTAS, alerta):
        return jsonify({"error": "No se pudo enviar la alerta a la Central (Kafka no disponible)"}), 503
    return jsonify(alerta), 202

@app.delete("/alertas/<id_estacion>")
def cancelar_alerta(id_estacion):
    """WM_W cancela la alerta de una estación. La API lo reenvía a la Central por Kafka."""
    ip = ip_cliente()
    if not clave_wmw_valida():
        return jsonify({"error": "API key incorrecta o ausente"}), 401

    baja = {
        "accion": "BAJA",
        "id_estacion": id_estacion,
        "ip": ip,
        "fecha": datetime.now().isoformat(timespec="seconds"),
    }
    if not publicar(TOPIC_ALERTAS, baja):
        return jsonify({"error": "No se pudo enviar la cancelación a la Central (Kafka no disponible)"}), 503
    return jsonify(baja), 202

#======= CLIMA (WM_W -> API, en memoria) =======#

SEGUNDOS_WMW_CAIDO = 15
estado_clima = {
    "openweather_disponible": None,   # None = todavía no ha llegado ningún informe
    "error": None,
    "ciudades": [],
    "ultima_actualizacion": None,
}
ultima_recepcion = None                # time.monotonic() del último PUT /clima
bloqueo_clima = threading.Lock()       # Flask atiende cada petición en un hilo

def ciudades_validas(ciudades):
    """Comprueba que ciudades es una lista de objetos con id_estacion y ciudad."""
    if not isinstance(ciudades, list):
        return False
    for c in ciudades:
        if not isinstance(c, dict):
            return False
        if not isinstance(c.get("id_estacion"), str) or not isinstance(c.get("ciudad"), str):
            return False
    return True

@app.put("/clima")
def actualizar_clima():
    """WM_W informa del clima de cada ciudad y de si OpenWeather responde."""
    global ultima_recepcion
    ip = ip_cliente()
    if not clave_wmw_valida():
        return jsonify({"error": "API key incorrecta o ausente"}), 401

    datos = request.get_json(silent=True)
    if (not isinstance(datos, dict)
            or not isinstance(datos.get("openweather_disponible"), bool)
            or not ciudades_validas(datos.get("ciudades", []))):
        registrar_evento("ERROR_API", ip, "PUT /clima: datos incorrectos", "ERROR")
        return jsonify({"error": "Hacen falta openweather_disponible (true/false) y ciudades (lista)"}), 400

    disponible = datos["openweather_disponible"]
    error = datos.get("error")

    with bloqueo_clima:
        antes = estado_clima["openweather_disponible"]
        estado_clima["openweather_disponible"] = disponible
        estado_clima["error"] = error
        estado_clima["ciudades"] = datos.get("ciudades", [])
        estado_clima["ultima_actualizacion"] = datetime.now().isoformat(timespec="seconds")
        ultima_recepcion = time.monotonic()

    # Solo se audita el CAMBIO, no cada informe (llegan cada 4 s)
    if disponible is False and antes is not False:
        registrar_evento("ERROR_OPENWEATHER", ip,
                         f"Imposible acceder al clima. Conexión con OpenWeather no disponible ({error})", "ERROR")
    elif disponible is True and antes is False:
        registrar_evento("OPENWEATHER_RESTAURADO", ip, "OpenWeather vuelve a responder", "INFO")

    return jsonify({"ok": True}), 200

@app.get("/clima")
def consultar_clima():
    """Último clima de cada ciudad y estado de WM_W y OpenWeather (para el Front)."""
    with bloqueo_clima:
        respuesta = dict(estado_clima)
        respuesta["ciudades"] = list(estado_clima["ciudades"])
        recibido = ultima_recepcion
    respuesta["wmw_disponible"] = (
        recibido is not None and time.monotonic() - recibido <= SEGUNDOS_WMW_CAIDO
    )
    return jsonify(respuesta), 200

def main():
    global API_KEY_WMW, KAFKA_SERVIDOR, REGISTRY_URL, REGISTRY_API_KEY
    try:
        config = load_api_config()
    except ValueError as error:
        print(f"[API][ERROR] Configuración incorrecta: {error}", flush=True)
        sys.exit(1)

    API_KEY_WMW = config.api_key_wmw
    KAFKA_SERVIDOR = f"{config.kafka_host}:{config.kafka_port}"
    print(f"[API] Kafka: {KAFKA_SERVIDOR}", flush=True)

    # El Registry es opcional: sin él, la API funciona y devuelve sus campos a null
    try:
        config_registry = load_registry_client_config()
        REGISTRY_URL = config_registry.registry_url
        REGISTRY_API_KEY = config_registry.registry_api_key
        print(f"[API] Registry: {REGISTRY_URL}", flush=True)
    except ValueError as error:
        print(f"[API][AVISO] Sin Registry ({error}). Sus campos irán a null.", flush=True)

    threading.Thread(target=escuchar_estado_central, daemon=True).start()
    app.run(host="0.0.0.0", port=config.port, threaded=True)

if __name__ == "__main__":
    main()
