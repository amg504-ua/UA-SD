#cifrado simetrico de kafka para cnertral y engine
#usamos algoritmo AES-256 EN GCM 
#el formato del mensaje es <id_estacion>#<base64(nonce + texto_cifrado + etiqueta)>
#el id estacion se puede ver para que el egine ignore las ordenes 
#de otras estaciones y se usa como dato asociado, si alguien lo cambia el cifrado falla

import base64
import os

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

#96 bits, el tamaño recomendado para GCM
TAM_NONCE = 12

class ErrorCifrado(Exception):
    """No se ha podido descifrar: clave distinta, mensaje manipulado o formato incorrecto."""


def _aes(clave_b64):
    try:
        clave = base64.urlsafe_b64decode(clave_b64)
    except (ValueError, TypeError) as error:
        raise ErrorCifrado("clave con formato incorrecto") from error
    if len(clave) != 32:
        raise ErrorCifrado("la clave no es de 256 bits")
    return AESGCM(clave)


def cifrar(clave_b64, id_estacion, texto):
    #Devuelve id_estacion#<cifrado>
    nonce = os.urandom(TAM_NONCE)#nuevo y aleatorio en CADA mensaje
    cifrado = _aes(clave_b64).encrypt(nonce, texto.encode("utf-8"), id_estacion.encode("utf-8"))
    return f"{id_estacion}#{base64.urlsafe_b64encode(nonce + cifrado).decode('utf-8')}"


def separar(mensaje):
    #Saca el ID en claro de un mensaje cifrado, sin descifrarlo.
    #Devuelve (id_estacion, parte_cifrada).
    partes = mensaje.split("#")
    if len(partes) != 2 or not partes[0] or not partes[1]:
        raise ErrorCifrado("formato de mensaje cifrado incorrecto")
    return partes[0], partes[1]


def descifrar(clave_b64, mensaje):
    #Recibe 'id_estacion#<cifrado>' y devuelve (id_estacion, texto en claro).
    #Lanza ErrorCifrado si la clave no es la buena o el mensaje se ha modificado.
    id_estacion, parte_cifrada = separar(mensaje)
    try:
        datos = base64.urlsafe_b64decode(parte_cifrada)
    except (ValueError, TypeError) as error:
        raise ErrorCifrado("el mensaje no está en base64") from error
    if len(datos) <= TAM_NONCE:
        raise ErrorCifrado("mensaje cifrado demasiado corto")

    nonce, cifrado = datos[:TAM_NONCE], datos[TAM_NONCE:]
    try:
        texto = _aes(clave_b64).decrypt(nonce, cifrado, id_estacion.encode("utf-8"))
    except InvalidTag as error:
        raise ErrorCifrado("clave incorrecta o mensaje manipulado") from error
    return id_estacion, texto.decode("utf-8")