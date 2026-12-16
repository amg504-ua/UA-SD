import base64
import os
import select
import ssl
import tempfile
import threading


def _leer_pem(variable):
    valor = os.getenv(variable, "").strip()
    if not valor:
        raise ValueError(f"Falta la variable de entorno obligatoria: {variable}")
    try:
        return base64.b64decode(valor).decode("utf-8")
    except (ValueError, UnicodeDecodeError) as error:
        raise ValueError(f"La variable {variable} no es un PEM en base64 válido") from error


def contexto_servidor():
    #Contexto TLS de WM_Central: presenta su certificado y su clave privada
    certificado = _leer_pem("TLS_CERT_B64")
    clave_privada = _leer_pem("TLS_KEY_B64")

    contexto = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    contexto.minimum_version = ssl.TLSVersion.TLSv1_2

    #load_cert_chain solo acepta ficheros: se escriben en una carpeta temporal
    #privada, se cargan en memoria y la carpeta se borra al momento.
    with tempfile.TemporaryDirectory() as carpeta:
        ruta_cert = os.path.join(carpeta, "cert.pem")
        ruta_clave = os.path.join(carpeta, "key.pem")
        with open(ruta_cert, "w") as f:
            f.write(certificado)
        with open(os.open(ruta_clave, os.O_WRONLY | os.O_CREAT, 0o600), "w") as f:
            f.write(clave_privada)
        contexto.load_cert_chain(ruta_cert, ruta_clave)

    return contexto


def contexto_cliente():
    #Contexto TLS de los clientes (Monitor, menú de la Central): solo confían
    #en el certificado de WM_Central y comprueban que el nombre coincide
    contexto = ssl.create_default_context(cadata=_leer_pem("TLS_CERT_B64"))
    contexto.minimum_version = ssl.TLSVersion.TLSv1_2
    return contexto


class SocketSeguro:
    
    #Un socket TLS no admite que un hilo lea mientras otro escribe (OpenSSL lo prohíbe y
    #la conexión se corrompe). Aquí todas las lecturas y escrituras pasan por un cerrojo:
    #send(): escribe con el cerrojo cogido.
    #recv(): espera FUERA del cerrojo (select) a que lleguen datos y solo coge el
    #cerrojo para leer lo que ya ha llegado, sin bloquearse dentro.
    #Así nadie se queda esperando datos con el cerrojo cogido y los envíos no se bloquean
    def __init__(self, socket_tls):
        self._sock = socket_tls
        self._cerrojo = threading.Lock()

    def send(self, datos):
        with self._cerrojo:
            self._sock.sendall(datos)
        return len(datos)

    sendall = send

    def recv(self, tamano):
        while True:
            with self._cerrojo:
                # TLS puede tener ya descifrados datos pendientes de entregar
                if self._sock.pending():
                    return self._sock.recv(tamano)
            listos, _, _ = select.select([self._sock], [], [], 0.5)
            if not listos:
                continue
            with self._cerrojo:
                self._sock.setblocking(False)
                try:
                    return self._sock.recv(tamano)       # b"" si el otro extremo cierra
                except (ssl.SSLWantReadError, ssl.SSLWantWriteError):
                    continue                             # aún no ha llegado un mensaje completo
                finally:
                    self._sock.setblocking(True)

    def close(self):
        try:
            self._sock.close()
        except OSError:
            pass

    def __getattr__(self, nombre):
        return getattr(self._sock, nombre)