import socket
import sys
import time
import threading
from datetime import datetime #para mostrar las fechas de caducidad
import registry_cliente #importar el registro del cliente
from Common.config import load_registry_client_config

FORMAT = 'utf-8'
estacion_bloqueada = False

#credenciales de registrar (token y caducidad) solo en memoria para seguridad
credenciales = {"token": None, "expira": None}
bloqueo_credenciales = threading.Lock()

#guardar el estado del engine
estado_monitor = {"incidencia": None}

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

                elif orden in ["AVISO_FUGA_RECIBIDO", "FUGA_RESUELTA_CONFIRMACION"]:
                    print(f"[MONITOR] Confirmacion: {linea}")
        except (ConnectionError, OSError) as error:
            print(f"[MONITOR] Conexion con Central perdida: {error}")
            break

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
            print(f"[MONITOR][OK] Conectado al Engine de {id_estacion}.", flush=True)

        #comprobar que el engine sigue vivo con tiempo
        send(socket_engine, f"COMPROBACION_ESTADO_WS#{id_estacion}")
        respuesta = recibir_msg(socket_engine).strip()

        if respuesta == f"ESTADO_OK#{id_estacion}":
            return "OK", socket_engine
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

def mostrar_estado(id_estacion):
    with bloqueo_credenciales:
        token = credenciales["token"]
        expira = credenciales["expira"]

    if token:
        # Nunca se muestra el token entero por pantalla
        print(f"[MONITOR] Token: {token[:6]}... (caduca {fecha_legible(expira)})")
    else:
        print("[MONITOR] Token: no tiene (no está dada de alta en WM_Registry)")

    print(f"[MONITOR] Estación bloqueada por la Central: {'sí' if estacion_bloqueada else 'no'}")
    print(f"[MONITOR] Última incidencia del Engine: {estado_monitor['incidencia'] or 'ninguna'}")

def vigilar_engine(cliente, ip_engine, puerto_engine, id_estacion):
    """Heartbeat al Engine cada segundo. Solo avisa a la Central cuando cambia el estado."""
    socket_engine = None
    incidencia = False

    try:
        while True:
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
                    send(cliente, f"AVISO_FUGA#{id_estacion}")
            elif estado_engine == "DESCONECTADA":
                if incidencia != "AVERIADA":
                    incidencia = "AVERIADA"
                    print(
                        f"[MONITOR][AVERIADA] Engine de "
                        f"{id_estacion} averiado. Avisando a Central.", flush=True
                    )
                    send(cliente, f"AVISO_AVERIA#{id_estacion}")
            elif estado_engine == "OK":
                if incidencia == "FUGA":
                    print(
                        f"[MONITOR] Fuga resuelta en {id_estacion}.",
                        flush=True
                    )
                    send(cliente, f"FUGA_RESUELTA#{id_estacion}")

                elif incidencia == "AVERIADA":
                    print(
                        f"[MONITOR] Engine recuperado en {id_estacion}.",
                        flush=True
                    )
                    send(cliente, f"AVERIA_RESUELTA#{id_estacion}")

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
    print("5. Salir")

def menu(id_estacion, ubicacion):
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

    # 1) Alta en WM_Registry (si falla, se puede reintentar desde el menú)
    if not dar_de_alta(ID_Estacion, Ubicacion):
        print("[MONITOR] Puedes reintentar el alta desde el menú (opción 1).")

    cliente = None
    try:

        #creamos el socket
        cliente = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        cliente.connect(ADDR_CENTRAL)#establecer conexion
        print (f"Establecida conexión en [{ADDR_CENTRAL}]")

        mensaje = f"REGISTRO#{ID_Estacion}#{Ubicacion}"
        send(cliente, mensaje)

        respuesta = recibir_msg(cliente)

        if respuesta == f"REGISTRO_OK#{ID_Estacion}":
            print(f"[MONITOR] Estación {ID_Estacion} registrada correctamente.")

        elif respuesta == f"REGISTRO_EXISTENTE#{ID_Estacion}":
            print(f"[MONITOR] Estación {ID_Estacion} ya registrada. Reconectando...")

        else:
            print(f"[MONITOR] Registro denegado: {respuesta}")
            cliente.close()#cerrar
            sys.exit(1)

        #enviar la conexion
        msg = f"CONEXION#{ID_Estacion}"
        print("Envio al servidor: ", msg)
        send(cliente, msg)
        respuesta_conexion = recibir_msg(cliente).strip()
        print(f"Recibido: {respuesta_conexion}")

        if respuesta_conexion != f"CONEXION_OK#{ID_Estacion}":
            print("Conexion denegada")
            cliente.close()
            sys.exit(1)

        hilo_central = threading.Thread(target= escuchar_central, args=(cliente, ID_Estacion), daemon=True)
        hilo_central.start()

        hilo_engine = threading.Thread(
            target=vigilar_engine,
            args=(cliente, SERVER_ENGINE, PORT_ENGINE, ID_Estacion),
            daemon=True,
        )
        hilo_engine.start()
        socket_engine = None
        incidencia = False
        try:
            menu(ID_Estacion, Ubicacion)
        except EOFError:
            # Sin teclado (por ejemplo, lanzado sin terminal): el Monitor sigue funcionando sin menú
            print("[MONITOR] Sin teclado: el menú no está disponible. El Monitor sigue funcionando.")
            hilo_engine.join()

        print("Cerrando Monitor")
        cliente.close()

    except ConnectionRefusedError:
        print(f"Conexion rechazada por la Central")
    except KeyboardInterrupt:
        print("\nCerrando Monitor")
        if cliente is not None:
            cliente.close()

 
if __name__ == "__main__":
    main()
