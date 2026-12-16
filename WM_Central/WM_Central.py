import socket
import threading
import BD
import uuid
import sys
import autenticacion
import ssl
import auditoria
import publicador_api
import json
import time

from Common import cifrado
from Common.config import load_central_config, load_registry_client_config
from Common import tls

#sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from kafka import KafkaProducer, KafkaConsumer

"""COMUNICACIÓN MEDIANTE SOCKETS"""

HEADER = 64
FORMAT = 'utf-8'
clientes_conectados = {}

#se crea al arrancar en central (certificado + clave privada)
contexto_tls = None
#mensajes que solo puede enviar un monitor autenticado
MENSAJES_DE_ESTACION = {
    "AVISO_FUGA", "FUGA_RESUELTA", "AVISO_AVERIA", "AVERIA_RESUELTA",
    "ORDEN_OoO_RECIBIDO", "ORDEN_ACTIVACION_RECIBIDA", "AVISO_ERROR_CIFRADO", "ERROR_CIFRADO_RESUELTO",
}
#ordenes del menu de la central
MENSAJES_DE_MENU = {
    "CENTRAL_BLOQUEA", "CENTRAL_ACTIVA", "CENTRAL_RIEGA", "CENTRAL_REVOCA"
}

def buscar_estacion(id_estacion):
    #devuelve la fila de la base de datos o None si no existe
    return next((e for e in BD.devolver_estaciones() if e[0] == id_estacion), None)

def ubicacion_de(id_estacion):
    estacion = buscar_estacion(id_estacion)
    return estacion[1] if estacion else "N/D"

def recibir_exacto(conn, cantidad):
    """Recibe exactamente la cantidad de bytes solicitada."""
    datos = bytearray()

    while len(datos) < cantidad:
        fragmento = conn.recv(cantidad - len(datos))

        if not fragmento:
            return None

        datos.extend(fragmento)

    return bytes(datos)

#un hilo por cada monitor que se conecta
def handle_client(conn, addr, productor_kafka):
    print(f"[NUEVA CONEXION] {addr} connected.")

    #ponemos el canal seguro con tls, en el hilo de el cliente
    try:
        conn.settimeout(10)
        conn_tls = contexto_tls.wrap_socket(conn, server_side=True)
        conn_tls.settimeout(None)
    except (ssl.SSLError, OSError) as error:
        print(f"[TLS][ERROR] Conexión rechazada desde {addr}: no establece un canal seguro ({error})", flush=True)
        conn.close()
        return
    print(f"[TLS] Canal seguro con {addr} ({conn_tls.version()}).", flush=True)
    conn = tls.SocketSeguro(conn_tls)
    #variable para guardar la estacion en la bd
    id_estacionA = None 
    
    connected = True
    while connected:
        try: 
            msg_length = conn.recv(2048).decode(FORMAT)
            if msg_length:
                for msg in msg_length.strip().split("\n"):
                    msg = msg.strip()
                    if not msg:
                        continue
                    partes = msg.split("#")
                    tipo = partes[0]

                    # El token es una credencial: nunca se escribe en pantalla
                    if tipo == "AUTENTICAR" and len(partes) == 3:
                        print(f" He recibido del cliente [{addr}] el mensaje: AUTENTICAR#{partes[1]}#****")
                    else:
                        print(f" He recibido del cliente [{addr}] el mensaje: {msg}")

                    #un monitor sin autenticar (o que habla de otra estación) no puede enviar avisos
                    if tipo in MENSAJES_DE_ESTACION and (
                        id_estacionA is None or len(partes) < 2 or partes[1] != id_estacionA
                    ):
                        respuesta = "ERROR#Estacion no autenticada"
                    
                    elif tipo in MENSAJES_DE_ESTACION and BD.obtener_clave(id_estacionA) is None:
                        respuesta = "ERROR#Clave revocada: la estacion debe autenticarse de nuevo"

                    #las órdenes de la Central solo se aceptan desde el propio contenedor (Menu.py)
                    elif tipo in MENSAJES_DE_MENU and addr[0] != "127.0.0.1":
                        respuesta = "ERROR#Orden solo permitida desde el menu de la Central"

                    #autenticación de una estación con el token que le dio WM_Registry
                    elif tipo == "AUTENTICAR" and len(partes) == 3:
                        id_estacion = partes[1]
                        token = partes[2]

                        if id_estacionA is not None and id_estacion != id_estacionA:
                            respuesta = f"AUTH_KO#{id_estacion}#ID_DISTINTO"
                            auditoria.registrar_evento("AUTH_FALLIDA", id_estacion, addr[0],
                                                       f"ID_DISTINTO: la conexion ya esta autenticada como {id_estacionA}",
                                                       nivel="AVISO")
                        else:
                            valido, dato = autenticacion.validar_token(id_estacion, token)

                            if not valido:
                                print(f"[AUTENTICACIÓN] Denegada a {id_estacion} desde {addr}: {dato}", flush=True)
                                respuesta = f"AUTH_KO#{id_estacion}#{dato}"
                                if dato.startswith("REGISTRY_"):
                                    auditoria.registrar_evento("ERROR_REGISTRY", id_estacion, addr[0],
                                                               f"No se pudo validar el token: {dato}", nivel="ERROR")
                                else:
                                    auditoria.registrar_evento("AUTH_FALLIDA", id_estacion, addr[0], dato, nivel="AVISO")
                               
                            else:
                                ubicacion = dato
                                clave = autenticacion.generar_clave()
                                estado = BD.registrar_autenticacion(id_estacion, ubicacion, clave, addr[0])
                                id_estacionA = id_estacion
                                clientes_conectados[id_estacion] = conn
                                incidencias_cifrado.discard(id_estacion)
                                clave_cambiada_en[id_estacion] = time.monotonic()
                                enviar_estado_fo(productor_kafka, id_estacion, estado, ubicacion)

                                print(
                                    f"[AUTENTICACIÓN] {id_estacion} autenticada desde {addr}. "
                                    f"Clave simétrica nueva generada.", flush=True
                                )
                                auditoria.registrar_evento("AUTH_OK", id_estacion, addr[0],
                                                           f"Autenticada en {ubicacion}. Clave simetrica nueva entregada")
                                
                                respuesta = f"AUTH_OK#{id_estacion}#{clave}"
                                if estado == "OUT_OF_SERVICE":
                                    respuesta+= "\nOUT_OF_ORDER"

                    #el Engine no puede descifrar lo que le envía la Central las claves no coinciden
                    elif tipo == "AVISO_ERROR_CIFRADO" and len(partes) == 2:
                        abrir_incidencia_cifrado(productor_kafka, id_estacionA,
                                                 "el Engine no puede descifrar las ordenes de la Central", addr[0],
                                                 avisar_monitor=False)
                        respuesta = f"AVISO_ERROR_CIFRADO_RECIBIDO#{id_estacionA}"

                    #el Engine vuelve a tener la clave correcta
                    elif tipo == "ERROR_CIFRADO_RESUELTO" and len(partes) == 2:
                        cerrar_incidencia_cifrado(productor_kafka, id_estacionA, addr[0])
                        respuesta = f"ERROR_CIFRADO_RESUELTO_CONFIRMACION#{id_estacionA}"
                    
                    #el monitor no se puede conectar al engine pq este se ha caido
                    elif tipo == "AVISO_FUGA" and len(partes) == 2:
                        id_estacion = partes[1]
                        BD.modificar_estados(id_estacion, "FUGA")
                        estaciones = BD.devolver_estaciones()
                        ubicacion = next(
                            (e[1] for e in estaciones if e[0] == id_estacion),"N/D"
                        )
                        auditoria.registrar_evento("FUGA", id_estacion, addr[0], f"La estación {id_estacion} pasa a FUGA ({ubicacion})","ERROR")
                        enviar_estado_fo(productor_kafka, id_estacion, "FUGA", ubicacion)
                        print(f"Estacion en fuga: {id_estacion}")
                        respuesta = f"AVISO_FUGA_RECIBIDO#{id_estacion}"
                    
                    #sel engine ya esta operativo
                    elif tipo == "FUGA_RESUELTA" and len(partes) == 2:
                        id_estacion = partes[1]
                        BD.modificar_estados(id_estacion, "DISPONIBLE")
                        estaciones = BD.devolver_estaciones()
                        ubicacion = next(
                            (e[1] for e in estaciones if e[0] == id_estacion),"N/D"
                        )
                        auditoria.registrar_evento("FUGA_RESUELTA", id_estacion, addr[0], f"La estación {id_estacion} pasa a DISPONIBLE ({ubicacion})","INFO")
                        enviar_estado_fo(productor_kafka, id_estacion, "DISPONIBLE", ubicacion)
                        print(f"Estacion CON FUGA RESUELTA: {id_estacion}")
                        respuesta = f"FUGA_RESUELTA_CONFIRMACION#{id_estacion}"

                    elif tipo == "AVISO_AVERIA" and len(partes) == 2:
                        id_estacion = partes[1]
                        BD.modificar_estados(id_estacion, "AVERIADA")

                        estaciones = BD.devolver_estaciones()
                        ubicacion = next(
                            (e[1] for e in estaciones if e[0] == id_estacion),
                            "N/D"
                        )
                        auditoria.registrar_evento("AVERIA", id_estacion, addr[0], f"La estación {id_estacion} pasa a AVERIADA ({ubicacion})","ERROR")

                        enviar_estado_fo(
                            productor_kafka,
                            id_estacion,
                            "AVERIADA",
                            ubicacion
                        )

                        print(
                            f"[ESTACIÓN] {id_estacion} pasa a AVERIADA.",
                            flush=True
                        )
                        respuesta = f"AVISO_AVERIA_RECIBIDO#{id_estacion}"

                    elif tipo == "AVERIA_RESUELTA" and len(partes) == 2:
                        id_estacion = partes[1]
                        BD.modificar_estados(id_estacion, "DISPONIBLE")

                        estaciones = BD.devolver_estaciones()
                        ubicacion = next(
                            (e[1] for e in estaciones if e[0] == id_estacion),
                            "N/D"
                        )
                        auditoria.registrar_evento("AVERIA_RESUELTA", id_estacion, addr[0], f"La estación {id_estacion} pasa a DISPONIBLE ({ubicacion})","INFO")

                        enviar_estado_fo(productor_kafka, id_estacion, "DISPONIBLE", ubicacion)

                        print(
                            f"[ESTACIÓN] Avería resuelta en {id_estacion}.",
                            flush=True
                        )
                        respuesta = f"AVERIA_RESUELTA_CONFIRMACION#{id_estacion}"

                    #orden de la cnetral para bloquear una estacion
                    elif tipo == "CENTRAL_BLOQUEA" and len(partes) == 2:
                        id_estacion = partes[1]
                        if id_estacion not in clientes_conectados:
                            respuesta = f"ERROR#Estacion {id_estacion} no conectada"
                        else:
                            try:
                                clientes_conectados[id_estacion].send(("OUT_OF_ORDER\n").encode(FORMAT))
                            except OSError as error:
                                respuesta = f"ERROR#No se pudo contactar con {id_estacion}: {error}"
                            else:
                                BD.modificar_estados(id_estacion, "OUT_OF_SERVICE")
                                print(f"OUT_OF_ORDER ENVIADO A {id_estacion}", flush=True)
                                auditoria.registrar_evento("BLOQUEO", "CENTRAL", "-", f"La Central pone {id_estacion} fuera de servicio ({ubicacion_de(id_estacion)})","AVISO")
                                enviar_estado_fo(productor_kafka, id_estacion, "OUT_OF_SERVICE",
                                                 ubicacion_de(id_estacion))
                                respuesta = f"OK#Bloquea {id_estacion}"
                    
                    #orden de la central para activar una estacion
                    elif tipo == "CENTRAL_ACTIVA" and len(partes) == 2:
                        id_estacion = partes[1]
                        estacion = buscar_estacion(id_estacion)
 
                        if id_estacion not in clientes_conectados:
                            respuesta = f"ERROR#Estacion {id_estacion} no conectada"
                        elif estacion is not None and str(estacion[2]).upper() == "SIN_CLAVE":
                            #sin clave no puede cifrar solo se recupera reautenticándose desde su monitor
                            respuesta = f"ERROR#Estacion {id_estacion} sin clave: su Monitor debe autenticarse de nuevo"
                        elif estacion is not None and str(estacion[2]).upper() in ("FUGA", "AVERIADA"):
                            # activarla pondria VERDE una estacion que sigue rota
                            respuesta = f"ERROR#Estacion {id_estacion} con averia sin resolver ({estacion[2]})"
                        else:
                            try:
                                clientes_conectados[id_estacion].send(("ACTIVACION\n").encode(FORMAT))
                            except OSError as error:
                                respuesta = f"ERROR#No se pudo contactar con {id_estacion}: {error}"
                            else:
                                BD.modificar_estados(id_estacion, "DISPONIBLE")
                                print(f"ACTIVACION ENVIADO A {id_estacion}", flush=True)
                                auditoria.registrar_evento("ACTIVACION", "CENTRAL", "-", f"La Central reactiva {id_estacion} ({ubicacion_de(id_estacion)})","INFO")
                                enviar_estado_fo(productor_kafka, id_estacion, "DISPONIBLE",
                                                 ubicacion_de(id_estacion))
                                respuesta = f"OK#ACTIVANDO {id_estacion}"

                    #orden de la central para restaurar las claves de una estacion
                    elif tipo == "CENTRAL_REVOCA" and len(partes) == 2:
                        id_estacion = partes[1]
                        respuesta = revocar_claves(productor_kafka, id_estacion)
                    
                    #orden de la central pra regar una estacion
                    elif tipo == "CENTRAL_RIEGA" and len(partes) == 3:
                        id_estacion = partes[1]
                        tiempo = partes[2]

                        id_peticion = f"ORDEN-CENTRAL-{id_estacion}-{uuid.uuid4().hex[:8]}"
 
                        # Mismas comprobaciones que para un operario: estacion registrada,
                        # DISPONIBLE (sin fuga ni riego en curso), duracion valida...
                        valida, motivo, solicitud = validar_solicitud_riego(
                            f"{id_peticion}#SOLICITUD_RIEGO#CENTRAL#{id_estacion}#{tiempo}"
                        )
 
                        if not valida:
                            print(f"[ORDEN CENTRAL DENEGADA] {motivo}", flush=True)
                            respuesta = f"ERROR#{motivo}"
                            auditoria.registrar_evento("RIEGO_DENEGADO", "CENTRAL", "-", f"Petición {id_peticion}: riego denegado en {id_estacion}. Motivo: {motivo}", "AVISO")
                        elif enviar_orden_engine(productor_kafka, solicitud):
                            print(f"ORDEN DE RIEGO ENVIADA A {id_estacion}", flush=True)
                            respuesta = f"OK#Riego iniciado en {id_estacion}"
                            BD.crear_riego(id_peticion, "CENTRAL", id_estacion, int(tiempo))
                            auditoria.registrar_evento("RIEGO_AUTORIZADO", "CENTRAL", "-", f"Petición {id_peticion}: riego de {tiempo} s autorizado en {id_estacion}", "INFO")
                        else:
                            respuesta = "ERROR#No se pudo enviar la orden (Kafka)"


                    elif tipo == "ORDEN_ACTIVACION_RECIBIDA": 
                        print(f"Estacion activada: {id_estacion}")
                        respuesta = f"OK#{id_estacion}"
                    elif tipo == "ORDEN_OoO_RECIBIDO": 
                        print(f"Estacion bloqueada: {id_estacion}")
                        respuesta = f"OK#{id_estacion}"

                    else:
                        respuesta = F"ERROR#Formato incorrecto {msg}"
                        auditoria.registrar_evento("MENSAJE_INVALIDO", id_estacionA, addr[0], f"Mensaje con formato incorrecto de tipo '{tipo}' ({len(partes)} campos)", "AVISO")

                    conn.send((respuesta + "\n").encode(FORMAT))
                    if respuesta.startswith(("AUTH_OK", "FUGA_RESUELTA", "AVERIA_RESUELTA")):
                        aplicar_alerta_pendiente(id_estacion, productor_kafka)
            else:
                #pasa cuando recv() esta vacio, el cliente cierra la conexion
                print(f"DESCONEXION DEL MONITOR EN {addr}")
                connected = False

        except (ConnectionError, OSError) as exc:
            print(f"[ERROR DE CONEXIÓN] {addr}: {exc}", flush=True)
            connected = False

    if id_estacionA is not None:
        actual = clientes_conectados.get(id_estacionA)
 
        if actual is None or actual is conn:
            #limpiar el diccionario de los sockets desconectados
            clientes_conectados.pop(id_estacionA, None)
            # al desconectarse se pierde el riego en curso: datos de riego a cero...
            BD.finalizar_riego(id_estacionA)
            #la estacion pasa a DESCONECTADA
            BD.modificar_estados(id_estacionA, "DESCONECTADA")
            auditoria.registrar_evento("WS_DESCONECTADA", id_estacionA, addr[0],
                                       "Se ha cerrado la conexion con el Monitor", nivel="AVISO")
        enviar_estado_fo(
            productor_kafka,
            id_estacionA,
            "DESCONECTADA",
            ubicacion_de(id_estacionA)
        )
        print(f"[ESTACIÓN] {id_estacionA} pasa a DESCONECTADA.", flush=True)

    
    conn.close()
    print(f"Conecion cerrada {addr}", flush=True)

def forzar_fuera_servicio(id_estacion, productor_kafka, estado="OUT_OF_SERVICE"):
    if id_estacion in clientes_conectados:
        conn = clientes_conectados[id_estacion]
        try:
            conn.send(("OUT_OF_ORDER\n").encode(FORMAT))
            print(f"Orden OUT_OF_ORDER enviada a {id_estacion}", flush=True)
            #modificar el estado en la bd
            BD.modificar_estados(id_estacion, estado)

            ubicacion = "N/D"
            for estacion in BD.devolver_estaciones():
                if estacion[0] == id_estacion:
                    ubicacion = estacion[1]
                    break
            
            enviar_estado_fo(productor_kafka, id_estacion, estado, ubicacion)
            return True
        except Exception as e:
            print(f"Error al enviar la orden a {id_estacion}: {e}", flush=True)
            return False
    else:
        print(f"La estacion {id_estacion} no se ha conectado", flush=True)
        return False

def forzar_activacion(id_estacion, productor_kafka):
    if id_estacion in clientes_conectados:
        conn = clientes_conectados[id_estacion]
        try:
            conn.send(("ACTIVACION\n").encode(FORMAT))
            print(f"Orden ACTIVACION enviada a {id_estacion}", flush=True)

            BD.modificar_estados(id_estacion, "DISPONIBLE")

            #buscar la ubicacion
            ubicacion = "N/D"
            for estacion in BD.devolver_estaciones():
                if estacion[0] == id_estacion:
                    ubicacion = estacion[1]
                    break
            enviar_estado_fo(productor_kafka, id_estacion, "DISPONIBLE", ubicacion)
            return True
        except Exception as e:
            print(f"Error al enviar la orden a {id_estacion}: {e}", flush=True)
            return False
    else:
        print(f"La estacion {id_estacion} no se ha conectado", flush=True)
        return False
    
def servidor_sockets(puerto, productor):
    SERVER = socket.gethostbyname(socket.gethostname())
    ADDR = (SERVER, puerto)
    #se pone en 0.0.0.0 para escuchar en las interfaces de la red
    servidor = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    #evita el error de que ya esta en uso.
    servidor.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

    try:
        servidor.bind(("0.0.0.0", puerto))
        servidor.listen()

        print(
            f"[CENTRAL] Servidor escuchando en 0.0.0.0:{puerto}",
            flush=True,
        )

        while True:
            conn, addr = servidor.accept()

            hilo = threading.Thread(
                target=handle_client,
                args=(conn, addr, productor),
                daemon=True,
            )
            hilo.start()

    finally:
        servidor.close()

"""COMUNICACIÓN MEDIANTE KAFKA"""

#======= PRODUCTORES =======#

def crear_productor_kafka(ip,puerto):
    productor = KafkaProducer(
        bootstrap_servers=f"{ip}:{puerto}",
        value_serializer=lambda mensaje: mensaje.encode("utf-8")
    )

    return productor

def enviar_estado_fo(productor, id_estacion, estado, ubicacion, caudal="-", volumen="-", id_operario="-"):
    
    mensaje = (f"{id_estacion}#{estado}#{ubicacion}#{caudal}#{volumen}#{id_operario}")

    try:
        resultado = productor.send("ce.estados.fo", value=mensaje).get(timeout=10)
        print(f"[KAFKA] Estado enviado: {mensaje} (Topic: {resultado.topic})", flush=True)
    
    except Exception as error:
        print(f"[KAFKA] Error al enviar el estado: {error}", flush=True)
        auditoria.registrar_evento("ERROR_KAFKA", "CENTRAL", "-", f"No se pudo enviar al topic ce.estados.fo: {error}", "ERROR")

def enviar_evento_fo(productor, mensaje):

    try:
        resultado = productor.send(
            "ce.eventos.fo",
            value=mensaje
        ).get(timeout=10)
        print(
            f"[KAFKA] Evento enviado a FO: {mensaje} "
            f"(Topic: {resultado.topic})",
            flush=True
        )
    except Exception as error:
        print(f"[KAFKA] Error enviado evento a FO: {error}", flush=True) 
        auditoria.registrar_evento("ERROR_KAFKA", "CENTRAL", "-", f"No se pudo enviar al topic ce.eventos.fo: {error}", "ERROR")

def enviar_orden_engine(productor, solicitud):

    mensaje = (
        f"{solicitud['id_peticion']}#ORDEN_RIEGO#"
        f"{solicitud['id_operario']}#"
        f"{solicitud['id_estacion']}#"
        f"{solicitud['tiempo_riego']}"
    )
    #se cifran las ordenes con la clave de cada estacion:
    id_estacion = solicitud["id_estacion"]
    clave = BD.obtener_clave(id_estacion)
    if not clave:
        print(f"[CIFRADO][ERROR] {id_estacion} no tiene clave: no se le puede enviar la orden.", flush=True)
        return False
    mensaje_cifrado = cifrado.cifrar(clave, id_estacion, mensaje)

    try:
        resultado = productor.send("ce.ordenes.e", value=mensaje_cifrado).get(timeout=10)

        print(f"[KAFKA] Orden enviada al Engine: {mensaje} (Topic: {resultado.topic})", flush=True)
        print(f"[CIFRADO] Viaja cifrada como: {mensaje_cifrado[:40]}...", flush=True)

        return True
    
    except Exception as error:
        print(f"[KAFKA] Error enviando la orden al Engine: {error}", flush=True)
        auditoria.registrar_evento("ERROR_KAFKA", "CENTRAL", "-", f"No se pudo enviar la orden {solicitud['id_peticion']} a {solicitud['id_estacion']} (ce.ordenes.e): {error}", "ERROR")
        return False

#======= CONSUMIDORES =======#

def crear_consumidor_kafka(ip, puerto, topic):
    consumidor = KafkaConsumer(
        topic,
        bootstrap_servers=f"{ip}:{puerto}",
        group_id=f"wm-central-{topic.replace('.', '-')}",
        auto_offset_reset="latest",
        value_deserializer=lambda mensaje: mensaje.decode("utf-8")
    )

    return consumidor

def escuchar_solicitudes_riego(consumidor, productor, detener):
    try:
        print("[KAFKA] Escuchando solicitudes de riego...")

        while not detener.is_set():
            mensajes = consumidor.poll(timeout_ms=500)

            for registros in mensajes.values():
                for mensaje in registros:
                    contenido = mensaje.value

                    print(f"[SOLICITUD RECIBIDA] {mensaje.value}")
                    
                    campos = contenido.split("#")

                    valida, motivo, solicitud = validar_solicitud_riego(contenido)

                    if len(campos) != 5:
                        print(
                            "[SOLICITUD DENEGADA] Formato incorrecto; "
                            "no se puede construir una respuesta completa.",
                            flush=True
                        )
                        auditoria.registrar_evento("MENSAJE_INVALIDO", "-", "-", f"Solicitud de riego mal formada: {contenido}", "AVISO")
                        continue

                    id_peticion, tipo, id_operario, id_estacion, tiempo = campos

                    if valida:
                        evento = (
                            f"{id_peticion}#RIEGO_AUTORIZADO#"
                            f"{id_operario}#{id_estacion}"
                        )

                        print(
                            f"[VALIDACIÓN OK] Petición {id_peticion}: "
                            f"Estación: {id_estacion}",
                            flush=True
                        )
                    else:
                        evento = (
                            f"{id_peticion}#RIEGO_DENEGADO#"
                            f"{id_operario}#{id_estacion}#{motivo}"
                        )
                        auditoria.registrar_evento(
                            "RIEGO_DENEGADO", 
                            id_operario, 
                            "-", 
                            f"Petición {id_peticion}: riego denegado en {id_estacion}. Motivo: {motivo}",
                            "AVISO"
                        )
                        print(f"[SOLICITUD DENEGADA] {motivo}", flush=True)
                    
                    enviar_evento_fo(productor, evento)

                    if valida:
                        enviado = enviar_orden_engine(productor, solicitud)
                        if enviado:
                            BD.modificar_estados(id_estacion, "REGANDO")
                            BD.crear_riego(id_peticion, id_operario, id_estacion, int(tiempo))
                            auditoria.registrar_evento(
                                "RIEGO_AUTORIZADO", 
                                id_operario, 
                                "-", 
                                f"Petición {id_peticion}: riego de {tiempo} s autorizado en {id_estacion}",
                                "INFO"
                            )
                            estaciones = BD.devolver_estaciones()
                            ubicacion = next(
                                (e[1] for e in estaciones if e[0] == id_estacion),
                                "N/D"
                            )

                            enviar_estado_fo(productor, id_estacion, "REGANDO", ubicacion)
                            print(
                                f"[CENTRAL] Estación {id_estacion} pasa a REGANDO.",
                                flush=True
                            )

                        else:
                            print(
                                f"[ERROR] No se pudo enviar la orden de riego "
                                f"{solicitud['id_peticion']}",
                                flush=True
                            )
    finally:
        consumidor.close()

def escuchar_avisos_nuevo_fo(consumidor, productor, detener):
    """Escucha los avisos de conexión de nuevos FO y les envía los estados actuales."""

    print("[KAFKA] Escuchando conexiones de nuevos FO...", flush=True)

    try:
        while not detener.is_set():
            mensajes = consumidor.poll(timeout_ms=500)

            for registros in mensajes.values():
                for mensaje in registros:
                    campos = mensaje.value.split("#")

                    if len(campos) != 3 or campos[0] != "NUEVO_FO_CONECTADO":
                        continue

                    id_operador, ip = campos[1], campos[2]

                    print(f"[CENTRAL] Nuevo FO conectado: {id_operador}", flush=True)
                    auditoria.registrar_evento("FO_CONECTADO",id_operador,ip,f"El operario {id_operador} se conecta", "INFO")
                    BD.guardar_operario(id_operador, ip)
                    estaciones = BD.devolver_estaciones()

                    for estacion in estaciones:
                        id_estacion, ubicacion, estado, caudal, volumen, _ = estacion
                        enviar_estado_fo(productor, id_estacion, estado, ubicacion, caudal, volumen, id_operario=id_operador)
                    resumenes = BD.devolver_resumenes_pendientes(id_operador)

                    for resumen in resumenes:
                        print(
                            f"[CENTRAL] Reenviando resumen pendiente al FO {id_operador}: {resumen}", flush=True
                        )
                        enviar_evento_fo(productor, resumen)
    
    finally:
        consumidor.close()

def validar_solicitud_riego(mensaje):

    campos = mensaje.split("#")

    if len(campos) != 5:
        return False, "Formato de solicitud incorrecto.", None

    id_peticion, tipo, id_operario, id_estacion, tiempo = campos

    if tipo != "SOLICITUD_RIEGO":
        return False, "Tipo de solicitud desconocido.", None
    if not id_peticion or not id_operario or not id_estacion:
        return False, "Faltan campos obligatorios.", None

    try:
        tiempo_riego = int(tiempo)
        if tiempo_riego <= 0:
            raise ValueError
    except ValueError:
        return False, "La duración debe ser un entero positivo.", None

    estaciones = BD.devolver_estaciones()

    estacion = next(
        (
            e for e in estaciones
            if e[0] == id_estacion
        ), None
    )

    if estacion is None:
        return False, f"Estación {id_estacion} no registrada.", None

    estado = estacion[2]

    if estado != "DISPONIBLE":
        return False, (
            f"Estación {id_estacion} no disponible."
            f"(Estado: {estado})"
        ), None

    solicitud = {
        "id_peticion": id_peticion,
        "id_operario": id_operario,
        "id_estacion": id_estacion,
        "tiempo_riego": tiempo_riego,
    }

    return True, "Solicitud validada correctamente.", solicitud

def escuchar_confirmaciones_fo(consumidor, detener):
    """Recibe las confirmaciones de recepción de los resúmenes."""

    print("[KAFKA] Escuchando confirmaciones de los FO...", flush=True)

    try:
        while not detener.is_set():
            mensajes = consumidor.poll(timeout_ms=500)

            for registros in mensajes.values():
                for mensaje in registros:
                    campos = mensaje.value.split("#")

                    if len(campos) != 3:
                        print(
                            f"[ACK] Confirmación descartada: {mensaje.value}",
                            flush=True
                        )
                        continue

                    id_peticion, tipo, id_operario = campos

                    if tipo != "RESUMEN_RECIBIDO":
                        continue

                    BD.eliminar_resumen_pendiente(
                        id_peticion,
                        id_operario
                    )

                    print(
                        f"[ACK] Resumen de la petición {id_peticion} "
                        f"confirmado por el FO {id_operario}.",
                        flush=True
                    )

    finally:
        consumidor.close()

peticiones_finalizadas = set()
bloqueo_peticiones = threading.Lock()
riegos_en_curso = {}

incidencias_cifrado = set()
clave_cambiada_en = {}
MARGEN_CAMBIO_CLAVE = 5

def registrar_riego(productor, campos):
    #guardar el caudal, el volumen y el operario que ha ordenado el riego
    id_operario, id_estacion = campos[2], campos[3]

    try:
        caudal = float(campos[4])
        volumen = float(campos[5])
        BD.actualizar_riego(campos[0], caudal, volumen)
    except ValueError:
        print(f"[ENGINE] Caudal o volumen no numerico: {campos}", flush=True)
        return   

    anterior = BD.actualizar_datos(id_estacion, caudal, volumen, id_operario)

    if anterior == "DISPONIBLE":
        print(f"[ESTACIÓN] {id_estacion} pasa a REGANDO (operario {id_operario}).", flush=True)
        enviar_estado_fo(productor, id_estacion, "REGANDO", ubicacion_de(id_estacion),
                         caudal, volumen, id_operario)

def cerrar_riego(productor, id_estacion):
    if BD.finalizar_riego(id_estacion):
        print(f"[ESTACIÓN] {id_estacion} vuelve a DISPONIBLE.", flush=True)
        enviar_estado_fo(productor, id_estacion, "DISPONIBLE", ubicacion_de(id_estacion))
    aplicar_alerta_pendiente(id_estacion, productor)    

def abrir_incidencia_cifrado(productor, id_estacion, motivo, ip="-", avisar_monitor=True):
    #Si las claves de la Central y de la WS ya no coinciden incidencia de comunicación
    #La estación pasa a ERROR_CIFRADO (no acepta riegos) y se avisa una vez
    if id_estacion in incidencias_cifrado:
        return
    incidencias_cifrado.add(id_estacion)

    print(f"[CIFRADO][ERROR] Incidencia de comunicación con {id_estacion}: {motivo}.", flush=True)
    auditoria.registrar_evento("ERROR_DESCIFRADO", id_estacion, ip,
                               f"Incidencia de comunicacion: {motivo}", nivel="ERROR")

    # Si estaba regando, la Central ya no puede seguir el riego: se da por interrumpido
    riego = riegos_en_curso.pop(id_estacion, None)
    if riego is not None:
        id_peticion, id_operario, volumen = riego
        with bloqueo_peticiones:
            peticiones_finalizadas.add(id_peticion)
        BD.finalizar_riego(id_estacion)
        enviar_evento_fo(productor, f"{id_peticion}#RIEGO_INTERRUMPIDO#{id_operario}#{id_estacion}#ERROR_CIFRADO")
        auditoria.registrar_evento("RIEGO_INTERRUMPIDO", id_estacion, ip,
                                   f"Riego {id_peticion} interrumpido por error de cifrado: {volumen} L", nivel="AVISO")

    # Solo se marca si estaba operativa (no se pisa un bloqueo, una fuga o una revocación)
    estacion = buscar_estacion(id_estacion)
    if estacion is not None and str(estacion[2]).upper() in ("DISPONIBLE", "REGANDO"):
        BD.modificar_estados(id_estacion, "ERROR_CIFRADO")
        enviar_estado_fo(productor, id_estacion, "ERROR_CIFRADO", ubicacion_de(id_estacion))

    # Si es la Central la que no puede descifrar, se avisa a la WS (Monitor -> Engine) para que lo muestre
    conexion = clientes_conectados.get(id_estacion)
    if avisar_monitor and conexion is not None:
        try:
            conexion.send(f"ERROR_CIFRADO#{id_estacion}\n".encode(FORMAT))
        except OSError:
            pass


def cerrar_incidencia_cifrado(productor, id_estacion, ip="-"):
    """Las claves vuelven a coincidir: la estación recupera el servicio."""
    if id_estacion not in incidencias_cifrado:
        return
    incidencias_cifrado.discard(id_estacion)

    estacion = buscar_estacion(id_estacion)
    if estacion is not None and str(estacion[2]).upper() == "ERROR_CIFRADO":
        BD.modificar_estados(id_estacion, "DISPONIBLE")
        enviar_estado_fo(productor, id_estacion, "DISPONIBLE", ubicacion_de(id_estacion))

    print(f"[CIFRADO] Comunicación con {id_estacion} recuperada: las claves vuelven a coincidir.", flush=True)
    auditoria.registrar_evento("CIFRADO_RECUPERADO", id_estacion, ip,
                               "Las claves vuelven a coincidir: comunicacion recuperada")

def revocar_claves(productor, id_estacion):
    if buscar_estacion(id_estacion) is None:
        return f"ERROR#Estacion {id_estacion} no existe"
    if not BD.revocar_clave(id_estacion):
        return f"ERROR#Estacion {id_estacion} no tiene clave (ya revocada o nunca autenticada)"

    print(f"[SEGURIDAD] Claves de {id_estacion} revocadas. Queda fuera de servicio (SIN_CLAVE).", flush=True)
    auditoria.registrar_evento("CLAVE_REVOCADA", "CENTRAL", "-",
                           f"Claves de {id_estacion} revocadas. Queda fuera de servicio (SIN_CLAVE)", "AVISO")
    enviar_estado_fo(productor, id_estacion, "SIN_CLAVE", ubicacion_de(id_estacion))

    #Si estaba regando, el riego se corta: el Engine ya no puede cifrar sus eventos,
    #así que es la Central quien avisa al operario
    riego = riegos_en_curso.pop(id_estacion, None)
    if riego is not None:
        id_peticion, id_operario, volumen = riego
        with bloqueo_peticiones:
            peticiones_finalizadas.add(id_peticion)
        enviar_evento_fo(productor, f"{id_peticion}#RIEGO_INTERRUMPIDO#{id_operario}#{id_estacion}#CLAVE_REVOCADA")
        print(f"[SEGURIDAD] Riego {id_peticion} de {id_estacion} interrumpido ({volumen} L suministrados).", flush=True)
        BD.cerrar_riego_bd(id_peticion, "INTERRUMPIDO", float(volumen))
        auditoria.registrar_evento("RIEGO_INTERRUMPIDO", "CENTRAL", "-",
                                   f"Riego {id_peticion} de {id_estacion} (operario {id_operario}) "
                                   f"interrumpido por revocacion de claves: {volumen} L", nivel="AVISO")
        
    #Se avisa al Monitor que debe autenticarse de nuevo para obtener claves nuevas
    conexion = clientes_conectados.get(id_estacion)
    if conexion is not None:
        try:
            conexion.send(f"CLAVE_REVOCADA#{id_estacion}\n".encode(FORMAT))
        except OSError as error:
            print(f"[SEGURIDAD] No se pudo avisar al Monitor de {id_estacion}: {error}", flush=True)

    return f"OK#Claves revocadas {id_estacion}"

def escuchar_eventos_engine(consumidor, productor, detener):
    print("[KAFKA] Escuchando eventos del Engine...", flush=True)

    try:
        while not detener.is_set():
            mensajes = consumidor.poll(timeout_ms=500)

            for registros in mensajes.values():
                for mensaje in registros:
                    # El evento llega cifrado: "WS-01#<cifrado>". Con el ID se busca su clave
                    try:
                        id_origen, _ = cifrado.separar(mensaje.value)
                        clave = BD.obtener_clave(id_origen)
                        if not clave:
                            print(f"[CIFRADO][ERROR] Evento de {id_origen} descartado: no tiene clave.", flush=True)
                            auditoria.registrar_evento("ERROR_DESCIFRADO", id_origen, "-",
                                                       "Evento de Kafka descartado: la estacion no tiene clave", nivel="ERROR")
                            continue
                        _, contenido = cifrado.descifrar(clave, mensaje.value)
                    except cifrado.ErrorCifrado as error:
                        id_error = mensaje.value.split("#")[0][:20]
                        if time.monotonic() - clave_cambiada_en.get(id_error, -MARGEN_CAMBIO_CLAVE) < MARGEN_CAMBIO_CLAVE:
                            # Evento que ya estaba en camino con la clave anterior: no es una incidencia
                            print(f"[CIFRADO] Evento de {id_error} con la clave anterior descartado "
                                  f"(cambio de clave reciente).", flush=True)
                        elif BD.obtener_clave(id_error):
                            # Es una WS con clave, pero no coincide con la de la Central: incidencia
                            abrir_incidencia_cifrado(productor, id_error,
                                                     f"la Central no puede descifrar sus eventos ({error})")
                        else:
                            print(f"[CIFRADO][ERROR] Evento descartado ({mensaje.value[:20]}...): {error}", flush=True)
                            auditoria.registrar_evento("ERROR_DESCIFRADO", id_error, "-",
                                                       f"Evento de Kafka no comprensible: {error}", nivel="ERROR")
                        continue

                    # Se ha descifrado bien: si había incidencia con esta WS, se ha resuelto
                    cerrar_incidencia_cifrado(productor, id_origen)

                    campos = contenido.split("#")

                    # Una WS solo puede enviar eventos de sí misma (su ID está en el 4º campo)
                    if len(campos) >= 4 and campos[3] != id_origen:
                        print(f"[CIFRADO][ERROR] {id_origen} envía un evento de otra estación: descartado.", flush=True)
                        auditoria.registrar_evento("MENSAJE_INVALIDO", id_origen, "-",
                                                   f"Evento sobre otra estacion ({campos[3]}) descartado", nivel="AVISO")
                        continue

                    if len(campos) < 2:
                        print(
                            f"[ENGINE] Evento descartado: Formato incorrecto: {contenido}",
                            flush=True
                        )
                        continue

                    id_peticion = campos[0]
                    tipo = campos[1]

                    if tipo == "RIEGO_INTERRUMPIDO":
                        if len(campos) != 5:
                            print(
                                f"[ENGINE] Intrrupción descartada: Formato Incorrecto: "
                                f"{contenido}",
                                flush=True
                            )
                            continue

                        auditoria.registrar_evento(
                            "RIEGO_INTERRUMPIDO",
                            campos[2],
                            "-",
                            f"Petición {id_peticion}: riego interrumpido en {campos[3]}. Motivo: {campos[4]}",
                            "AVISO"
                        )

                        print(f"[CENTRAL] {contenido}", flush=True)
                        enviar_evento_fo(productor, contenido)
                        BD.cerrar_riego_bd(id_peticion, "INTERRUMPIDO")
                        continue

                    if tipo not in ("DATOS_RIEGO", "RESUMEN_RIEGO"):
                        print(
                            f"[ENGINE] Evento desconocido: {tipo}", flush=True
                        )
                        continue

                    if len(campos) != 6:
                        print(
                            f"[ENGINE] Evento descartado: "
                            f"Formato incorrecto: {contenido}",flush=True
                        )
                        continue
                    with bloqueo_peticiones:
                        if id_peticion in peticiones_finalizadas:
                            continue
                        if tipo == "RESUMEN_RIEGO":
                            peticiones_finalizadas.add(id_peticion)

                    if tipo == "RESUMEN_RIEGO":

                        id_operario = campos[2]

                        BD.guardar_resumen_pendiente(id_peticion, id_operario, contenido)
                        try:
                            BD.cerrar_riego_bd(id_peticion, "FINALIZADO", float(campos[5]))
                        except ValueError:
                            BD.cerrar_riego_bd(id_peticion, "FINALIZADO")
                        id_estacion = campos[3]

                        estaciones = BD.devolver_estaciones()

                        estacion = next(
                            (e for e in estaciones if e[0] == id_estacion),
                            None
                        )

                        auditoria.registrar_evento(
                            "RIEGO_FINALIZADO", 
                            campos[2], 
                            "-", 
                            f"Petición {id_peticion}: riego en {id_estacion} terminado, {campos[4]} s y {campos[5]} L",
                            "INFO"
                        )

                        if estacion is not None and estacion[2] == "REGANDO":

                            BD.modificar_estados(id_estacion, "DISPONIBLE")

                            enviar_estado_fo(
                                productor,
                                id_estacion,
                                "DISPONIBLE",
                                estacion[1]
                            )


                    print(f"[ENGINE] Evento recibido: {contenido}", flush=True)
                    
                    if tipo == "DATOS_RIEGO":
                        riegos_en_curso[campos[3]] = (id_peticion, campos[2], campos[5])
                        registrar_riego(productor, campos)
                    else:
                        riegos_en_curso.pop(campos[3], None)
                        cerrar_riego(productor, campos[3])

                        
                    enviar_evento_fo(productor, contenido)
    
    finally: 
        consumidor.close()

def escuchar_alertas_api(consumidor, productor, detener):
    print("[KAFKA] Escuchando alertas de clima (api.alertas.ce)...", flush=True)
    try:
        while not detener.is_set():
            try:
                mensajes = consumidor.poll(timeout_ms=500)
            except Exception as error:
                print(f"[ALERTAS][ERROR] Kafka: {error}", flush=True)
                detener.wait(2)
                continue

            for registros in mensajes.values():
                for mensaje in registros:
                    try:
                        datos = json.loads(mensaje.value)
                        accion = datos["accion"]
                        id_estacion = datos["id_estacion"]
                        ip = datos.get("ip", "-")

                        if accion == "ALTA":
                            ciudad = datos["ciudad"]
                            temperatura = datos["temperatura"]
                            motivo = datos["motivo"]
                            nueva = BD.guardar_alerta(id_estacion, ciudad, temperatura, motivo)
                            if nueva:
                                auditoria.registrar_evento(
                                    "ALERTA_CLIMA", "WM_W", ip,
                                    f"{motivo} en {ciudad} ({temperatura} ºC) para {id_estacion}",
                                    "AVISO"
                                )
                            if nueva is not None:
                                aplicar_alerta_pendiente(id_estacion, productor)

                        elif accion == "BAJA":
                            if BD.cancelar_alerta(id_estacion):
                                auditoria.registrar_evento(
                                    "ALERTA_CANCELADA", "WM_W", ip,
                                    f"Se cancela la alerta de {id_estacion}", "INFO"
                                )
                            if BD.estado_estacion(id_estacion) == "ALERTA_CLIMA":
                                if forzar_activacion(id_estacion, productor):
                                    auditoria.registrar_evento(
                                        "RESTAURADA_CLIMA", "CENTRAL", "-",
                                        f"{id_estacion} vuelve a DISPONIBLE tras la alerta", "INFO"
                                    )
                        else:
                            print(f"[ALERTAS][AVISO] Acción desconocida: {accion}", flush=True)

                    except (ValueError, KeyError, TypeError) as error:
                        print(f"[ALERTAS][AVISO] Mensaje mal formado ({error}): {mensaje.value}", flush=True)
    finally:
        consumidor.close()

#======= ALERTAS =======#

def aplicar_alerta_pendiente(id_estacion, productor):
    alerta = BD.alerta_activa(id_estacion)
    if alerta is None:
        return False

    if BD.estado_estacion(id_estacion) != "DISPONIBLE":
        return False

    ciudad, temperatura, motivo = alerta
    if forzar_fuera_servicio(id_estacion, productor, "ALERTA_CLIMA"):
        auditoria.registrar_evento(
            "PARADA_CLIMA", "CENTRAL", "-",
            f"{id_estacion} pasa a ALERTA_CLIMA por {motivo} en {ciudad} ({temperatura} ºC)",
            "AVISO"
        )
        return True
    return False

"""MAIN"""

def main():
    config = load_central_config()

    # Dirección y API key de WM_Registry para validar los tokens de las estaciones
    try:
        config_registry = load_registry_client_config()
    except ValueError as error:
        print(f"[CENTRAL][ERROR] Configuración incorrecta: {error}")
        sys.exit(1)
    autenticacion.configurar(config_registry.registry_url, config_registry.registry_api_key)

    # Certificado y clave privada para el canal seguro (TLS) con los Monitores y el menu
    global contexto_tls
    try:
        contexto_tls = tls.contexto_servidor()
    except (ValueError, ssl.SSLError) as error:
        print(f"[CENTRAL][ERROR] No se puede preparar el canal seguro (TLS): {error}")
        sys.exit(1)
        
    print("[CENTRAL] Iniciando...")
    print(f"[CENTRAL] WM_Registry: {config_registry.registry_url}")
    print(
        f"[CENTRAL] Kafka: "
        f"{config.kafka_host}:{config.kafka_port}"
    )

    detener = threading.Event()
    consumidor = None
    consumidor_engine = None
    consumidor_nuevo_fo = None
    consumidor_confirmaciones = None
    consumidor_auditoria_api = None
    consumidor_alertas = None
    productor = None

    hilo_kafka = None
    hilo_kafka_engine = None
    hilo_nuevo_fo = None
    hilo_confirmaciones = None
    hilo_sockets = None
    hilo_kafka_engine = None
    hilo_publicador = None
    hilo_escuchar_api = None
    hilo_alertas = None
    
    """BASE DE DATOS"""

    BD.inicializar()

    try:
    
        """KAFKA"""
        consumidor = crear_consumidor_kafka(config.kafka_host, config.kafka_port, "fo.peticion_riego.ce")
        consumidor_engine = crear_consumidor_kafka(config.kafka_host, config.kafka_port, "e.eventos.ce")
        consumidor_nuevo_fo = crear_consumidor_kafka(config.kafka_host, config.kafka_port, "fo.estados.ce")
        consumidor_confirmaciones = crear_consumidor_kafka(config.kafka_host, config.kafka_port, "fo.confirmaciones.ce")
        consumidor_auditoria_api = crear_consumidor_kafka(config.kafka_host, config.kafka_port, "api.auditoria.ce")
        consumidor_alertas = crear_consumidor_kafka(config.kafka_host, config.kafka_port, "api.alertas.ce")
        productor = crear_productor_kafka(config.kafka_host, config.kafka_port)


        for estacion in BD.devolver_estaciones():
            id_estacion, ubicacion, estado = estacion[:3]
            enviar_estado_fo(productor, id_estacion, estado, ubicacion)            
        print("[CENTRAL] Conexiones Kafka creadas.")

        """SOCKETS"""
        hilo_sockets = threading.Thread(target=servidor_sockets, args=(config.socket_port, productor), daemon = True)
        hilo_sockets.start()

        #Iniciar el consumidor de solicitudes
        hilo_kafka = threading.Thread(target=escuchar_solicitudes_riego, args=(consumidor, productor, detener), daemon=True)
        hilo_kafka.start()

        hilo_kafka_engine = threading.Thread(target=escuchar_eventos_engine, args=(consumidor_engine, productor, detener), daemon=True)
        hilo_kafka_engine.start()

        hilo_nuevo_fo = threading.Thread(target=escuchar_avisos_nuevo_fo, args=(consumidor_nuevo_fo, productor, detener), daemon=True)
        hilo_nuevo_fo.start()

        hilo_confirmaciones = threading.Thread(target=escuchar_confirmaciones_fo, args=(consumidor_confirmaciones, detener),daemon=True)
        hilo_confirmaciones.start()

        hilo_publicador = threading.Thread(target=publicador_api.publicar_estado_api, args=(productor, detener), daemon=True)
        hilo_publicador.start()

        hilo_escuchar_api = threading.Thread(target=publicador_api.escuchar_auditoria_api, args=(consumidor_auditoria_api, detener), daemon=True)
        hilo_escuchar_api.start()

        hilo_alertas = threading.Thread(target=escuchar_alertas_api, args=(consumidor_alertas, productor, detener), daemon=True)
        hilo_alertas.start()

        print("[CENTRAL] Servidor iniciado.")

        while True:
            detener.wait(timeout=1)
    
    except KeyboardInterrupt:
        print("\n[CENTRAL] Cerrando...")

    finally:
        detener.set()

        if hilo_kafka is not None:
            hilo_kafka.join(timeout=3)

        if hilo_kafka_engine is not None:
            hilo_kafka_engine.join(timeout=3)

        if hilo_nuevo_fo is not None:
            hilo_nuevo_fo.join(timeout=3)

        if hilo_confirmaciones is not None:
            hilo_confirmaciones.join(timeout=3)

        if hilo_publicador is not None:
            hilo_publicador.join(timeout=3)

        if hilo_escuchar_api is not None:
            hilo_escuchar_api.join(timeout=3)

        if hilo_alertas is not None:
            hilo_alertas.join(timeout=3)

        if productor is not None:
            productor.close(timeout=5)

        print("[CENTRAL] Cerrada.")

if __name__ == "__main__":
   main()
