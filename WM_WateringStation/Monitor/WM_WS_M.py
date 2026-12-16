import socket
import sys
import time
import threading
import ssl
from datetime import datetime #para mostrar las fechas de caducidad
import registry_cliente #importar el registro del cliente
from Common.config import load_registry_client_config
from Common import tls

FORMAT = 'utf-8'
estacion_bloqueada = False

#credenciales de registrar (token y caducidad) solo en memoria para seguridad
credenciales = {"token": None, "expira": None, "clave": None}
bloqueo_credenciales = threading.Lock()

# Resultado de la última autenticación con la Central. La respuesta (AUTH_OK / AUTH_KO)
# la recibe el hilo escuchar_central, que avisa con este Event a quien está esperando.
evento_auth = threading.Event()
resultado_auth = {"ok": False, "motivo": None}

MOTIVOS_AUTH = {
    "NO_REGISTRADA": "la estación no está registrada en WM_Registry (date de alta con la opción 1)",
    "TOKEN_INVALIDO": "el token no es válido (renuévalo con la opción 1 y vuelve a autenticarte)",
    "TOKEN_CADUCADO": "el token ha caducado (renuévalo con la opción 1 y vuelve a autenticarte)",
    "REGISTRY_NO_DISPONIBLE": "WM_Central no puede contactar con WM_Registry",
    "REGISTRY_API_KEY_INCORRECTA": "WM_Central tiene mal configurada la API key de WM_Registry",
    "ID_DISTINTO": "esta conexión ya está autenticada con otro ID de estación",
}
#guardar el estado del engine
estado_monitor = {"incidencia": None}
#ultima clave que se le ha dado al engine
clave_en_engine = {"clave": None}
aviso_cifrado_pendiente = threading.Event()

REINTENTO_CENTRAL = 5
#al reconectar repetir a la central la incidencia
reenviar_incidencia = threading.Event()
primer_intento = threading.Event()


class ConexionCentral:
    def __init__(self, direccion, contexto_tls):
        self.direccion = direccion
        self.contexto_tls = contexto_tls
        self.conectada = threading.Event()
        self._sock = None

    def conectar(self):
        sock = socket.create_connection(self.direccion, timeout=10)
        try:
            sock_tls = self.contexto_tls.wrap_socket(sock, server_hostname=self.direccion[0])
        except (ssl.SSLError, OSError):
            sock.close()
            raise
        sock_tls.settimeout(None)
        self._sock = tls.SocketSeguro(sock_tls)
        self.conectada.set()
        return sock_tls.version()

    def send(self, datos):
        if not self.conectada.is_set():
            raise OSError("no hay conexion con WM_Central")
        return self._sock.send(datos)

    def recv(self, tamano):
        return self._sock.recv(tamano)

    def close(self):
        self.conectada.clear()
        if self._sock is not None:
            self._sock.close()


"""SOCKETS"""

#funcion para enviar le mensaje añadiendo el salto de linea al final
def send(socketC, msg):
    if not msg.endswith('\n'):
        msg += '\n'
    socketC.send(msg.encode(FORMAT))

def recibir_msg(socketC):
    msg = socketC.recv(2048).decode(FORMAT)
    if not msg:
        return ""
    #la funcion striop es para quitar todos los espacios en blanco y tab del msg
    return msg.strip()

def escuchar_central(cliente, id_estacion):
    global estacion_bloqueada
    while True:
        try:
            msg = recibir_msg(cliente)
            if not msg:
                print ("[MONITOR] Conexion cerrada por la central")
                break

            for linea in msg.split("\n"):
                linea = linea.strip()
                if not linea:
                    continue

                partes = linea.split('#')
                orden = partes[0]    

                if orden == "OUT_OF_ORDER":
                    estacion_bloqueada = True
                    print(f"[MONITOR] Orden recibida de central: Estacion fuera de servicio.") #Naranja
                    send(cliente, f"ORDEN_OoO_RECIBIDO#{id_estacion}")

                elif orden == "ACTIVACION":
                    estacion_bloqueada = False
                    print(f"[MONITOR] Orden recibida de central: Estacion activada.") #Verde
                    send(cliente, f"ORDEN_ACTIVACION_RECIBIDA#{id_estacion}")

                elif orden in ["AVISO_FUGA_RECIBIDO", "FUGA_RESUELTA_CONFIRMACION",
                               "AVISO_ERROR_CIFRADO_RECIBIDO", "ERROR_CIFRADO_RESUELTO_CONFIRMACION"]:
                    print(f"[MONITOR] Confirmacion: {linea}")

                elif orden == "AUTH_OK" and len(partes) == 3:
                    estacion_bloqueada = False
                    with bloqueo_credenciales:
                        credenciales["clave"] = partes[2]
                    resultado_auth["ok"] = True
                    resultado_auth["motivo"] = None
                    aviso_cifrado_pendiente.clear()
                    print(f"[MONITOR][AUTH] Autenticada en WM_Central. Clave de cifrado recibida.", flush=True)
                    evento_auth.set()

                elif orden == "AUTH_KO":
                    motivo = partes[2] if len(partes) > 2 else "DESCONOCIDO"
                    resultado_auth["ok"] = False
                    resultado_auth["motivo"] = motivo
                    print(
                        f"[MONITOR][AUTH][DENEGADA] WM_Central rechaza la autenticación: "
                        f"{MOTIVOS_AUTH.get(motivo, motivo)}", flush=True
                    )
                    evento_auth.set()

                elif orden == "ERROR_CIFRADO":
                    print("[MONITOR][CIFRADO][ERROR] La Central no puede descifrar los mensajes de esta "
                          "estación: las claves no coinciden.", flush=True)
                    aviso_cifrado_pendiente.set()
                elif orden == "CLAVE_REVOCADA":
                    with bloqueo_credenciales:
                        credenciales["clave"] = None
                    print(
                        "[MONITOR][CIFRADO] La Central ha REVOCADO las claves de la estación: "
                        "queda fuera de servicio. Reautentícate con la opción 5.", flush=True
                    )
                elif orden == "ERROR":
                    print(f"[MONITOR][CENTRAL] {linea}", flush=True)

        except (ConnectionError, OSError) as error:
            print(f"[MONITOR] Conexion con Central perdida: {error}")
            break

#funcion para la reconexion con la central
def conectar_central(conexion):
    #por tls hasta conseguirlo
    avisado = False
    while True:
        try:
            version = conexion.conectar()
            print(f"Establecida conexión segura en [{conexion.direccion}] ({version})", flush=True)
            return
        except ssl.SSLCertVerificationError as error:
            motivo = f"el certificado de WM_Central no es válido: {error.verify_message}"
        except (ssl.SSLError, OSError) as error:
            motivo = str(error)

        if not avisado:
            print(f"[MONITOR][ERROR] Imposible conectar con WM_Central ({motivo}). "
                  f"Reintentando cada {REINTENTO_CENTRAL} s...", flush=True)
            avisado = True
            primer_intento.set()
        time.sleep(REINTENTO_CENTRAL)

def autenticar_al_conectar (conexion, id_estacion):
    if autenticar_en_central(conexion, id_estacion):
        reenviar_incidencia.set()
    else:    
        print("[MONITOR] Puedes reintentarlo desde el menú (opción 5).", flush=True)
    primer_intento.set()

def mantener_conexion_central(conexion, id_estacion):
    #hilo nuevo de la conexion con la central, si se pierde
    #se autentica solo al rehacerse
    reconexion = False
    while True:
        conectar_central(conexion)
        if reconexion:
            print("[MONITOR] Conexión con WM_Central restablecida. Reautenticando...", flush=True)
        reconexion = True
        #La respuesta de la autenticación la lee escuchar_central por eso va en otro hilo
        threading.Thread(target=autenticar_al_conectar, args=(conexion, id_estacion), daemon=True).start()
        escuchar_central(conexion, id_estacion)
        conexion.close()
        print(f"[MONITOR][ERROR] Imposible conectar con WM_Central: conexión perdida. "
              f"Reintentando cada {REINTENTO_CENTRAL} s...", flush=True)
        time.sleep(REINTENTO_CENTRAL)

#avisa a la central sin parar la comprobacion del engine
#si no hay conexion se repite al reconectar
def avisar_central(cliente, msg):
    try:
        send(cliente, msg)
    except OSError:
        print(f"[MONITOR][ERROR] Imposible conectar con WM_Central: '{msg}' se avisará al reconectar.", flush=True)

#funcion para preguntar al engine cada segundo
def comprobar_engine(ip_engine, puerto_engine, id_estacion, socket_engine):
    global estacion_bloqueada
    if estacion_bloqueada:
        return "FUERA_DE_SERVICIO", socket_engine
    try:
        if socket_engine is None:
            #crear el socket y conectarse, ademas del timeout de dos segundos, si tarda mas fuera
            nuevo_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            nuevo_socket.settimeout(2)

            try:
                nuevo_socket.connect((ip_engine, puerto_engine))
            except (socket.timeout, ConnectionRefusedError, OSError):
                nuevo_socket.close()
                print(
                    f"[MONITOR][DESCONECTADA] No se puede conectar "
                    f"al Engine de {id_estacion}.", flush=True
                )
                return "DESCONECTADA", None

            send(nuevo_socket, f"CONEXION_ENGINE#{id_estacion}")
            respuesta = recibir_msg(nuevo_socket).strip()

            if respuesta != f"CONEXION_OK#{id_estacion}":
                nuevo_socket.close()
                print(
                    f"[MONITOR][DESCONECTADA] Resupuesta de conexión "
                    f"inválida: {respuesta}", flush=True
                )
                return "DESCONECTADA", None

            socket_engine = nuevo_socket
            clave_en_engine["clave"] = None#Engine nuevo hay que darle la clave
            aviso_cifrado_pendiente.clear()
            print(f"[MONITOR][OK] Conectado al Engine de {id_estacion}.", flush=True)

        with bloqueo_credenciales:
            clave = credenciales["clave"]
        #si la central revoca la clave el engine tiene que borrar la suya
        if not clave and clave_en_engine["clave"]:
            send(socket_engine, f"REVOCAR_CLAVE#{id_estacion}")
            respuesta = recibir_msg(socket_engine).strip()
            if respuesta != f"REVOCAR_OK#{id_estacion}":
                print(f"[MONITOR][CIFRADO][ERROR] El Engine no confirma la revocación: {respuesta}", flush=True)
                socket_engine.close()
                return "DESCONECTADA", None
            clave_en_engine["clave"] = None
            print(f"[MONITOR][CIFRADO] Clave borrada también en el Engine.", flush=True)

        if clave and clave != clave_en_engine["clave"]:
            send(socket_engine, f"CLAVE#{id_estacion}#{clave}")
            respuesta = recibir_msg(socket_engine).strip()
            if respuesta != f"CLAVE_OK#{id_estacion}":
                print(f"[MONITOR][CIFRADO][ERROR] El Engine no acepta la clave: {respuesta}", flush=True)
                socket_engine.close()
                return "DESCONECTADA", None
            clave_en_engine["clave"] = clave
            print(f"[MONITOR][CIFRADO] Clave simétrica entregada al Engine.", flush=True)

        #si la central no puede descifrar la ws hay que avisarl al engine
        if aviso_cifrado_pendiente.is_set():
            send(socket_engine, f"ERROR_CIFRADO#{id_estacion}")
            respuesta = recibir_msg(socket_engine).strip()
            if respuesta != f"ERROR_CIFRADO_OK#{id_estacion}":
                socket_engine.close()
                return "DESCONECTADA", None
            aviso_cifrado_pendiente.clear()
        #comprobar que el engine sigue vivo con tiempo
        send(socket_engine, f"COMPROBACION_ESTADO_WS#{id_estacion}")
        respuesta = recibir_msg(socket_engine).strip()

        if respuesta == f"ESTADO_OK#{id_estacion}":
            return "OK", socket_engine
        elif respuesta == f"ERROR_CIFRADO#{id_estacion}":
            return "ERROR_CIFRADO", socket_engine
        elif respuesta == f"KO#{id_estacion}":
            print(f"[MONITOR][FUGA] Engine de {id_estacion} responde KO.", flush=True)
            return "FUGA", socket_engine

        print(
            f"[MONITOR][DESCONECTADA] Respuesta inesperada: "
            f"{respuesta}", flush=True
        )
        socket_engine.close()
        return "DESCONECTADA", None

    except (socket.timeout, ConnectionRefusedError, OSError) as error:
        print(
            f"[MONITOR][DESCONECTADA] Error comunicado con {id_estacion}: {error}", flush=True
        )
        if socket_engine is not None:
            socket_engine.close()
        return "DESCONECTADA", None    

#nuevo de release2
#WM_Registry
def fecha_legible(epoch):
    return datetime.fromtimestamp(epoch).strftime("%d/%m/%Y %H:%M:%S")

def dar_de_alta(id_estacion, ubicacion):
    """Alta (o renovación del token) en WM_Registry. Guarda el token en memoria."""
    ok, resultado = registry_cliente.alta(id_estacion, ubicacion)

    if not ok:
        print(f"[MONITOR][REGISTRY][ERROR] {resultado}", flush=True)
        return False

    with bloqueo_credenciales:
        credenciales["token"] = resultado["token"]
        credenciales["expira"] = resultado["expira"]

    print(
        f"[MONITOR][REGISTRY] Alta correcta de {id_estacion}. "
        f"Token válido hasta {fecha_legible(resultado['expira'])}.", flush=True
    )
    return True

def dar_de_baja(id_estacion):
    confirmacion = input(f"¿Seguro que quieres dar de baja {id_estacion} en WM_Registry? (s/n): ")
    if confirmacion.strip().lower() != "s":
        print("[MONITOR] Baja cancelada.")
        return

    ok, mensaje = registry_cliente.baja(id_estacion)
    if ok:
        with bloqueo_credenciales:
            credenciales["token"] = None
            credenciales["expira"] = None
        print(f"[MONITOR][REGISTRY] {mensaje}", flush=True)
    else:
        print(f"[MONITOR][REGISTRY][ERROR] {mensaje}", flush=True)

def consultar_registro(id_estacion):
    ok, resultado = registry_cliente.consultar(id_estacion)
    if not ok:
        print(f"[MONITOR][REGISTRY][ERROR] {resultado}", flush=True)
        return

    vigente = "sí" if resultado.get("token_vigente") else "NO (caducado)"
    print(f"[MONITOR][REGISTRY] ID: {resultado['id']}")
    print(f"[MONITOR][REGISTRY] Ubicación: {resultado['ubicacion']}")
    print(f"[MONITOR][REGISTRY] Alta: {fecha_legible(resultado['fechaAlta'])}")
    print(f"[MONITOR][REGISTRY] Token caduca: {fecha_legible(resultado['expira'])} (vigente: {vigente})")

#enviar autenticar con e token de registry y esperar la respuesta de la cnetral
#la respuesta se procesa en escuchar_central y devuelve true si se ha autenticao
def autenticar_en_central(cliente, id_estacion):
    with bloqueo_credenciales:
        token = credenciales["token"]

    if not token:
        print("[MONITOR][AUTH] No hay token: date de alta en WM_Registry primero (opción 1).", flush=True)
        return False

    evento_auth.clear()
    try:
        send(cliente, f"AUTENTICAR#{id_estacion}#{token}")
    except OSError as error:
        print(f"[MONITOR][AUTH][ERROR] Imposible conectar con WM_Central: {error}", flush=True)
        return False

    if not evento_auth.wait(timeout=10):
        print("[MONITOR][AUTH][ERROR] WM_Central no responde a la autenticación.", flush=True)
        return False

    return resultado_auth["ok"]

def mostrar_estado(id_estacion):
    with bloqueo_credenciales:
        token = credenciales["token"]
        expira = credenciales["expira"]
        clave = credenciales["clave"]

    if token:
        # Nunca se muestra el token entero por pantalla
        print(f"[MONITOR] Token: {token[:6]}... (caduca {fecha_legible(expira)})")
    else:
        print("[MONITOR] Token: no tiene (no está dada de alta en WM_Registry)")
    if clave:
        print(f"[MONITOR] Autenticada en WM_Central. Clave de cifrado: {clave[:6]}...")
    else:
        print("[MONITOR] No autenticada en WM_Central")

    print(f"[MONITOR] Estación bloqueada por la Central: {'sí' if estacion_bloqueada else 'no'}")
    print(f"[MONITOR] Última incidencia del Engine: {estado_monitor['incidencia'] or 'ninguna'}")

def vigilar_engine(cliente, ip_engine, puerto_engine, id_estacion):
    """Heartbeat al Engine cada segundo. Solo avisa a la Central cuando cambia el estado."""
    socket_engine = None
    incidencia = False

    try:
        while True:
            #al reconectar con la central se repite la incidencia
            if reenviar_incidencia.is_set():
                reenviar_incidencia.clear()
                if incidencia in ("FUGA", "AVERIADA", "ERROR_CIFRADO"):
                    incidencia = None

            estado_engine, socket_engine = comprobar_engine(ip_engine, puerto_engine, id_estacion, socket_engine)
            if estado_engine == "FUERA_DE_SERVICIO":
                if incidencia != "BLOQUEADA":
                    incidencia = "BLOQUEADA"
                    print(f"[MONITOR] Estacion {id_estacion} bloqueada", flush=True)
            elif estado_engine == "FUGA":
                if incidencia != "FUGA":
                    incidencia = "FUGA"
                    print(
                        f"[MONITOR][FUGA] Fuga detectada en "
                        f"{id_estacion}. Avisando a Central.", flush=True
                    )
                    avisar_central(cliente, f"AVISO_FUGA#{id_estacion}")
            elif estado_engine == "ERROR_CIFRADO":
                if incidencia != "ERROR_CIFRADO":
                    incidencia = "ERROR_CIFRADO"
                    print(
                        f"[MONITOR][CIFRADO][ERROR] Las claves del Engine y de la Central no coinciden "
                        f"en {id_estacion}. Avisando a Central.", flush=True
                    )
                    avisar_central(cliente, f"AVISO_ERROR_CIFRADO#{id_estacion}")
            elif estado_engine == "DESCONECTADA":
                if incidencia != "AVERIADA":
                    incidencia = "AVERIADA"
                    print(
                        f"[MONITOR][AVERIADA] Engine de "
                        f"{id_estacion} averiado. Avisando a Central.", flush=True
                    )
                    avisar_central(cliente, f"AVISO_AVERIA#{id_estacion}")
            elif estado_engine == "OK":
                if incidencia == "FUGA":
                    print(
                        f"[MONITOR] Fuga resuelta en {id_estacion}.",
                        flush=True
                    )
                    avisar_central(cliente, f"FUGA_RESUELTA#{id_estacion}")

                elif incidencia == "AVERIADA":
                    print(
                        f"[MONITOR] Engine recuperado en {id_estacion}.",
                        flush=True
                    )
                    avisar_central(cliente, f"AVERIA_RESUELTA#{id_estacion}")

                elif incidencia == "ERROR_CIFRADO":
                    print(
                        f"[MONITOR][CIFRADO] Las claves vuelven a coincidir en {id_estacion}.",
                        flush=True
                    )
                    avisar_central(cliente, f"ERROR_CIFRADO_RESUELTO#{id_estacion}")
                    
                incidencia = None

            estado_monitor["incidencia"] = incidencia
            time.sleep(1)

    except OSError as error:
        print(f"[MONITOR][ERROR] No se puede avisar a la Central: {error}", flush=True)

def mostrar_menu(id_estacion):
    print(f"\n------ MENU DEL MONITOR ({id_estacion}) ------")
    print("1. Dar de alta / renovar token en WM_Registry")
    print("2. Dar de baja en WM_Registry")
    print("3. Consultar mi registro en WM_Registry")
    print("4. Ver estado del Monitor")
    print("5. Autenticar / reautenticar en WM_Central")
    print("6. Salir")

def menu(id_estacion, ubicacion, cliente):
    """Bucle del menú. Devuelve cuando el usuario elige salir."""
    while True:
        mostrar_menu(id_estacion)
        opcion = input("Introduce una opción: ").strip()

        if opcion == "1":
            dar_de_alta(id_estacion, ubicacion)
        elif opcion == "2":
            dar_de_baja(id_estacion)
        elif opcion == "3":
            consultar_registro(id_estacion)
        elif opcion == "4":
            mostrar_estado(id_estacion)
        elif opcion == "5":
            autenticar_en_central(cliente, id_estacion)
        elif opcion == "6":
            return
        else:
            print("[MONITOR] Opción no válida.")
def main():

    if len(sys.argv) != 7:
        print("argumentos equivocados, necesito: Ip_central, puerto_central, ip_engine, puerto_engine, id_estacion, ubicacion")
        
        
    SERVER_CENTRAL = sys.argv[1]
    PORT_CENTRAL = int(sys.argv[2])
    ADDR_CENTRAL = (SERVER_CENTRAL, PORT_CENTRAL)

    SERVER_ENGINE = sys.argv[3]
    PORT_ENGINE = int(sys.argv[4])

    ID_Estacion = sys.argv[5]
    Ubicacion = sys.argv[6]
    try:
        config_registry = load_registry_client_config()
    except ValueError as error:
        print(f"[MONITOR][ERROR] Configuración incorrecta: {error}")
        sys.exit(1)

    registry_cliente.configurar(config_registry.registry_url, config_registry.registry_api_key)
    print(f"[MONITOR] WM_Registry en {config_registry.registry_url}")

    try:
        contexto_tls = tls.contexto_cliente()
    except (ValueError, ssl.SSLError) as error:
        print(f"[MONITOR][ERROR] Configuración TLS incorrecta: {error}")
        sys.exit(1)

    # 1) Alta en WM_Registry (si falla, se puede reintentar desde el menú)
    if not dar_de_alta(ID_Estacion, Ubicacion):
        print("[MONITOR] Puedes reintentar el alta desde el menú (opción 1).")

    conexion = ConexionCentral(ADDR_CENTRAL, contexto_tls)
    try:
        hilo_central = threading.Thread(target=mantener_conexion_central, args=(conexion, ID_Estacion), daemon=True)
        hilo_central.start()
        primer_intento.wait(timeout=10)

        
        hilo_engine = threading.Thread(
            target=vigilar_engine,
            args=(conexion, SERVER_ENGINE, PORT_ENGINE, ID_Estacion),
            daemon=True,
        )
        hilo_engine.start()

        try:
            menu(ID_Estacion, Ubicacion, conexion)
        except EOFError:
            # Sin teclado (por ejemplo, lanzado sin terminal): el Monitor sigue funcionando sin menú
            print("[MONITOR] Sin teclado: el menú no está disponible. El Monitor sigue funcionando.")
            hilo_engine.join()

        print("Cerrando Monitor")
        conexion.close()

    except ssl.SSLCertVerificationError as error:
        print(f"[MONITOR][TLS][ERROR] El certificado de WM_Central no es válido: {error.verify_message}")
    except ssl.SSLError as error:
        print(f"[MONITOR][TLS][ERROR] No se puede establecer el canal seguro con WM_Central: {error}")
    except ConnectionRefusedError:
        print(f"Conexion rechazada por la Central")
    except OSError as error:
        print(f"[MONITOR][ERROR] Imposible conectar con WM_Central: {error}")
    except KeyboardInterrupt:
        print("\nCerrando Monitor")
        conexion.close()

 
if __name__ == "__main__":
    main()