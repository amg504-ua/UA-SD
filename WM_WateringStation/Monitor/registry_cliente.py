import json
import urllib.error
import urllib.parse
import urllib.request

TIMEOUT = 5 #segundos esperando al Registry

_url_base = None
_api_key = None


def configurar(url_base, api_key):
    global _url_base, _api_key
    _url_base = url_base
    _api_key = api_key


def _peticion(metodo, ruta, cuerpo=None):
    """Hace una petición HTTP(S) al Registry.
    Devuelve (codigo_http, datos). Si el Registry no responde, codigo_http es None."""
    url = f"{_url_base}{ruta}"
    cabeceras = {"X-API-Key": _api_key}
    datos = None

    if cuerpo is not None:
        datos = json.dumps(cuerpo).encode("utf-8")
        cabeceras["Content-Type"] = "application/json"

    peticion = urllib.request.Request(url, data=datos, method=metodo, headers=cabeceras)

    try:
        # Con https://, urllib comprueba el certificado del servidor automáticamente
        with urllib.request.urlopen(peticion, timeout=TIMEOUT) as respuesta:
            return respuesta.status, _leer_json(respuesta.read())

    except urllib.error.HTTPError as error:
        # El Registry ha contestado, pero con un código de error (400, 401, 404...)
        return error.code, _leer_json(error.read())

    except (urllib.error.URLError, TimeoutError, OSError) as error:
        # No hay respuesta: Registry caído, dirección mal escrita, sin red...
        motivo = getattr(error, "reason", error)
        return None, {"error": f"WM_Registry no responde ({motivo})"}


def _leer_json(texto):
    if not texto:
        return {}
    try:
        return json.loads(texto.decode("utf-8"))
    except (ValueError, UnicodeDecodeError):
        return {"error": texto.decode("utf-8", errors="replace")}


def _mensaje_error(codigo, datos):
    if codigo is None:
        return datos.get("error", "WM_Registry no responde")
    if codigo == 401:
        return "WM_Registry rechaza la petición: API key incorrecta (revisa REGISTRY_API_KEY)"
    return f"WM_Registry responde {codigo}: {datos.get('error', datos)}"


def _ruta_estacion(id_estacion):
    # quote() codifica caracteres especiales para que el ID no rompa la URL
    return f"/api/ws/{urllib.parse.quote(id_estacion, safe='')}"


def alta(id_estacion, ubicacion):
    """Da de alta la estación (o renueva su token).
    Devuelve (True, datos_con_token) o (False, mensaje_de_error)."""
    codigo, datos = _peticion("PUT", _ruta_estacion(id_estacion), {"ubicacion": ubicacion})
    if codigo in (200, 201):
        return True, datos
    return False, _mensaje_error(codigo, datos)


def baja(id_estacion):
    """Devuelve (True, mensaje) o (False, mensaje_de_error)."""
    codigo, datos = _peticion("DELETE", _ruta_estacion(id_estacion))
    if codigo == 204:
        return True, f"Estación {id_estacion} dada de baja en WM_Registry."
    if codigo == 404:
        return False, f"La estación {id_estacion} no estaba registrada en WM_Registry."
    return False, _mensaje_error(codigo, datos)


def consultar(id_estacion):
    """Devuelve (True, datos) o (False, mensaje_de_error)."""
    codigo, datos = _peticion("GET", _ruta_estacion(id_estacion))
    if codigo == 200:
        return True, datos
    if codigo == 404:
        return False, f"La estación {id_estacion} no está registrada en WM_Registry."
    return False, _mensaje_error(codigo, datos)