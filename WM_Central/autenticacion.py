import base64
import json
import urllib.error
import urllib.parse
import urllib.request
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

TIMEOUT = 5

_url_base = None
_api_key = None

def configurar(url_base, api_key):
    global _url_base, _api_key
    _url_base = url_base
    _api_key = api_key

#pregunta a registry si el token es valido
#si lo es devuelve true con la ubi si no devuelve false con el motivo
def validar_token(id_estacion, token):
    url = f"{_url_base}/api/ws/{urllib.parse.quote(id_estacion, safe='')}/validar"
    cuerpo = json.dumps({"token": token}).encode("utf-8")
    peticion = urllib.request.Request(url, data=cuerpo, method="POST", headers={
        "Content-Type": "application/json",
        "X-API-Key": _api_key,
    })

    try:
        with urllib.request.urlopen(peticion, timeout=TIMEOUT) as respuesta:
            datos = json.loads(respuesta.read().decode("utf-8"))
            return True, datos.get("ubicacion", "N/D")

    except urllib.error.HTTPError as error:
        #El Registry ha contestado que NO (404 no registrada, 401 token malo o caducado)
        try:
            datos = json.loads(error.read().decode("utf-8"))
        except ValueError:
            datos = {}

        if "motivo" in datos:
            return False, datos["motivo"]#NO_REGISTRADA, TOKEN_INVALIDO, TOKEN_CADUCADO
        if error.code == 401:
            return False, "REGISTRY_API_KEY_INCORRECTA"#la Central tiene mal su API key
        return False, f"REGISTRY_ERROR_{error.code}"

    except (urllib.error.URLError, TimeoutError, OSError):
        return False, "REGISTRY_NO_DISPONIBLE"


#calve simetrica nueva para aes256gcm, 32 bytes aleatorios
#es unica y nueva por estacion
def generar_clave():
    return base64.urlsafe_b64encode(AESGCM.generate_key(bit_length=256)).decode("utf-8")
