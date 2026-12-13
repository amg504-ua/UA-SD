import socket
import sys
import time
import threading
import base64
import os
from kafka import KafkaConsumer, KafkaProducer
from Common.config import load_engine_config
from Common import cifrado
from WM_WateringStation.Engine import engine_db

id_estacion_engine = None
estacion_identificada = threading.Event()
monitor_conectado = threading.Event()

#clave simetrica de la estacion que la da central al autenticarse
#la pasa el monitor al engine
clave_cifrado = None
bloqueo_clave = threading.Lock()
clave_recibida = threading.Event()

error_cifrado = threading.Event()
clave_correcta = None

#solo se guarda en memoria y no se escribe para mantenerla segura.
def obtener_clave():
    with bloqueo_clave:
        return clave_cifrado
"""SOCKETS"""

FORMAT = 'utf-8'
estado = "OK" #Variable que sirve para comprobar el estado, puede ser OK o FALLO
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
    return msg.strip().split("\n")

def escuchar_monitor(conn, addr):
    print(f"Monitor conectado desde {addr}")
    global monitor_conectado
    monitor_conectado.set()
    conectado = True

    global id_estacion_engine
    global clave_cifrado
    global clave_correcta

    while conectado:
        try:
            msg = recibir_msg(conn)
            #si recibe vacio el monitor ha desconectado
            if not msg:
                conectado = False
                break

            for mensaje in msg:
                if not mensaje:
                    continue
                if mensaje.startswith("CLAVE#"):
                    print(f"Mensaje del Monitor: CLAVE#{mensaje.split('#')[1]}#****")
                else:
                    print(f"Mensaje del Monitor: {mensaje}")

                #procesar las ordenens del monitor
                partes = mensaje.split("#")
                orden = partes[0]

                if orden == "CONEXION_ENGINE":
                    id_estacion = partes[1]
                    id_estacion_engine = id_estacion
                    estacion_identificada.set()
                    monitor_conectado.set()
                    print(f"Conectado con el monitor de estacion {id_estacion}")
                    send(conn, f"CONEXION_OK#{id_estacion}")

                elif orden == "CLAVE" and len(partes) == 3:
                    id_estacion = partes[1]
                    if id_estacion != id_estacion_engine:
                        send(conn, f"KO#{id_estacion}")
                        continue
                    with bloqueo_clave:
                        clave_cifrado = partes[2]
                        clave_correcta = None
                    clave_recibida.set()
                    error_cifrado.clear()
                    print(f"[ENGINE][CIFRADO] Clave simétrica recibida del Monitor: {partes[2][:6]}...", flush=True)
                    send(conn, f"CLAVE_OK#{id_estacion}")

                elif orden == "REVOCAR_CLAVE" and len(partes) == 2:
                    id_estacion = partes[1]
                    if id_estacion != id_estacion_engine:
                        send(conn, f"KO#{id_estacion}")
                        continue
                    with bloqueo_clave:
                        clave_cifrado = None
                    clave_recibida.clear()
                    error_cifrado.clear()
                    print("[ENGINE][CIFRADO] Clave REVOCADA por la Central: la estación queda fuera de servicio.", flush=True)
                    send(conn, f"REVOCAR_OK#{id_estacion}")

                elif orden == "ERROR_CIFRADO" and len(partes) == 2:
                    error_cifrado.set()
                    print("[ENGINE][CIFRADO][ERROR] La Central no puede descifrar los mensajes de esta "
                          "estación: las claves no coinciden.", flush=True)
                    send(conn, f"ERROR_CIFRADO_OK#{partes[1]}")
                elif orden == "COMPROBACION_ESTADO_WS":
                    id_estacion = partes[1]

                    if id_estacion != id_estacion_engine:
                        send(conn, f"KO#{id_estacion}")
                        continue

                    if estado != "OK":
                        send(conn, f"KO#{id_estacion}")
                    elif error_cifrado.is_set():
                        send(conn, f"ERROR_CIFRADO#{id_estacion}")
                    else:
                        send(conn, f"ESTADO_OK#{id_estacion}")
                        
                
        except (ConnectionError, OSError) as e:
            print(f"Error con el monitor: {e}")
            conectado = False
    monitor_conectado.clear()
    conn.close()

    print(
        f"[ENGINE][AVISO] Se ha perdido la conexión con el Monitor de {id_estacion_engine}", flush=True
    )

def servidor_monitor(puerto, detener):
    SERVER = socket.gethostbyname(socket.gethostname())
    ADDR = (SERVER, puerto)
    #se pone en 0.0.0.0 para escuchar en las interfaces de la red
    servidor = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    #evita el error de que ya esta en uso.
    servidor.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    servidor.settimeout(1)

    try:
        servidor.bind(("0.0.0.0", puerto))
        servidor.listen()

        while not detener.is_set():
            try:
                conn, addr = servidor.accept()
            except socket.timeout:
                continue
            except OSError:
                if detener.is_set():
                    break
                raise

            hilo = threading.Thread(
                target=escuchar_monitor,
                args=(conn, addr),
                daemon=True,
            )
            hilo.start()

    finally:
        servidor.close()
        print("[ENGINE] Servidor de sockets cerrado.", flush=True)

"""KAFKA"""

#======= PRODUCTORES =======#

def crear_productor_kafka(ip, puerto):
    return KafkaProducer(
            bootstrap_servers=f"{ip}:{puerto}",
            value_serializer=lambda mensaje: mensaje.encode("utf-8")
        )

def enviar_evento_engine(productor, mensaje):
    #como todos los mensajes pasan por esta funcion cifrando esta se cifran todos
    clave = obtener_clave()
    if not clave:
        print(f"[ENGINE][CIFRADO][ERROR] Sin clave: no se puede enviar el evento {mensaje}", flush=True)
        return
    #el id de la estacion es el cuarto campo
    mensaje_cifrado = cifrado.cifrar(clave, mensaje.split("#")[3], mensaje)

    try:
        resultado = productor.send(
            "e.eventos.ce",
            value=mensaje_cifrado
        ).get(timeout=10)

        print(
            f"[ENGINE] Evento enviado: {mensaje} "
            f"(Topic: {resultado.topic})",
            flush=True
        )
    except Exception as error:
        print(f"[ENGINE] Error enviando evento: {error}", flush=True)

#======= CONSUMIDORES =======#

def crear_consumidor_kafka(ip, puerto, id_estacion):
    return KafkaConsumer(
            "ce.ordenes.e",
            bootstrap_servers=f"{ip}:{puerto}",
            group_id=f"wm-engine-{id_estacion}",
            #group_id=f"wm-engine-{id_estacion}",
            auto_offset_reset="latest",
            enable_auto_commit=True,
            value_deserializer=lambda mensaje: mensaje.decode("utf-8")
        )
    

#funcion para simular las fugas del monitor
def menu(detener):

    global estado, clave_cifrado, clave_correcta
    
    while not detener.is_set():
        try:
            #se hace un hilo independinete para no bloquear lo demas
            orden = input("Pulsa F para fuga o R para reparar, C para cambiar la clave (simular error de cifrado) o K para restaurar la clave").strip().upper()
            
        except EOFError:
            detener.set()
            break
        
        if orden == 'F':
            estado = "KO"
            print("SE ha puesto en fuga, se le comunicara al monitor")
        elif orden == 'R':
            estado = "OK"
            print("Fuga reparada se le comunicara al monitor")
        elif orden == 'C':
            #cambio de clave en SOLO este extremo la Central sigue con su clave
            with bloqueo_clave:
                if clave_cifrado is None:
                    print("[ENGINE][CIFRADO] No hay clave que cambiar (la estación no está autenticada).")
                    continue
                if clave_correcta is None:
                    #se guarda la buena para poder restaurarla
                    clave_correcta = clave_cifrado
                clave_cifrado = base64.urlsafe_b64encode(os.urandom(32)).decode("utf-8")
            print(f"[ENGINE][CIFRADO] Clave CAMBIADA en el Engine ({clave_cifrado[:6]}...): "
                  "ya no coincide con la de la Central.", flush=True)
        elif orden == 'K':
            with bloqueo_clave:
                if clave_correcta is None:
                    print("[ENGINE][CIFRADO] La clave no se ha cambiado: no hay nada que restaurar.")
                    continue
                clave_cifrado = clave_correcta
                clave_correcta = None
            error_cifrado.clear()
            print(f"[ENGINE][CIFRADO] Clave correcta restaurada ({clave_cifrado[:6]}...).", flush=True)
    
        else:
            print("Tecla equivocada")

"""RIEGO"""

def ejecutar_riego(productor, id_peticion, id_operario, id_estacion, tiempo_riego, tiempo_inicial=0, volumen_inicial=0.0):
    global estado

    print(
        f"[ENGINE] Iniciando riego: Estación {id_estacion}, "
        f"Operario {id_operario}, Duración {tiempo_riego} s.",
        flush=True
    )

    caudal = 12
    volumen_acumulado = volumen_inicial
    tiempo_transcurrido = tiempo_inicial
    interrumpido = False
    motivo_interrupcion = None

    try:
        for segundo in range(tiempo_inicial, tiempo_riego):
            if not clave_recibida.is_set():
                interrumpido = True
                motivo_interrupcion = "CLAVE_REVOCADA"
                print("[ENGINE] Riego Interrumpido: la Central ha revocado la clave.", flush=True)
                break

            if estado != "OK":
                interrumpido = True
                motivo_interrupcion = "FUGA"
                print("[ENGINE] Riego Interrumpido por una fuga.", flush = True)
                break

            if not monitor_conectado.is_set():
                interrumpido = True
                motivo_interrupcion = "MONITOR_DESCONECTADO"
                print(
                    "[ENGINE][AVISO] Riego Interrumpido: "
                    "el Monitor está desconectado.", flush=True
                )
                break

            time.sleep(1)

            if not monitor_conectado.is_set():
                interrumpido = True
                motivo_interrupcion = "MONITOR_DESCONECTADO"
                break

            tiempo_transcurrido += 1
            volumen_acumulado += caudal / 60

            engine_db.actualizar_progreso(id_peticion, id_estacion, tiempo_transcurrido, volumen_acumulado)

            mensaje = (
                f"{id_peticion}#DATOS_RIEGO#"
                f"{id_operario}#{id_estacion}#"
                f"{caudal:.2f}#{volumen_acumulado:.2f}"
            )

            enviar_evento_engine(productor, mensaje)

        if interrumpido:
            mensaje_interrupcion = (
                f"{id_peticion}#RIEGO_INTERRUMPIDO#"
                f"{id_operario}#{id_estacion}#"
                f"{motivo_interrupcion}"
            )

            enviar_evento_engine(productor, mensaje_interrupcion)

        #tiempo_transcurrido = int(time.monotonic() - tiempo_inicio)

        resumen = (
            f"{id_peticion}#RESUMEN_RIEGO#"
            f"{id_operario}#{id_estacion}#"
            f"{tiempo_transcurrido}#{volumen_acumulado:.2f}"
        )

        enviar_evento_engine(productor, resumen)

        engine_db.finalizar_riego(id_peticion, id_estacion)

        print(
            f"[ENGINE] Riego Finalizado. "
            f"Duración: {tiempo_transcurrido} s; "
            f"Volumen: {volumen_acumulado:.2f} litros",
            flush=True
        )

    finally:
        print("[ENGINE] Estación a la espera de nuevas órdenes.", flush=True)
        
def escuchar_ordenes(consumidor, productor, detener, mi_id_estacion):
    print("\n[ENGINE] Escuchando órdenes de riego...", flush=True)

    engine_db.inicializar(mi_id_estacion)

    try:

        # Esperar a que el Monitor se conecte
        while not detener.is_set() and not monitor_conectado.wait(timeout=0.5):
            pass

        if detener.is_set():
            return
        #hay que poner que no se pueden descifrar ordenes ni nada sin la clave
        if not clave_recibida.is_set():
            print("[ENGINE][CIFRADO] Esperando la clave simétrica del Monitor...", flush=True)
        while not detener.is_set() and not clave_recibida.wait(timeout=0.5):
            pass

        if detener.is_set():
            return

        # Recuperar los riegos pendientes
        riegos_pendientes = engine_db.obtener_riegos_pendientes(mi_id_estacion)

        for riego in riegos_pendientes:
            (
                id_guardado,
                operario_guardado,
                estacion_guardada,
                tiempo_objetivo,
                tiempo_transcurrido,
                volumen_acumulado,
                estado_riego
            ) = riego

            ejecutar_riego(
                productor,
                id_guardado,
                operario_guardado,
                estacion_guardada,
                tiempo_objetivo,
                tiempo_transcurrido,
                volumen_acumulado
            )

        while not detener.is_set():
            mensajes = consumidor.poll(timeout_ms=500)

            for registros in mensajes.values():
                for mensaje in registros:
                    # La orden llega cifrada: "WS-01#<cifrado>". Si es de otra estación,
                    # se ignora SIN descifrar (no tenemos su clave)
                    try:
                        id_destino, _ = cifrado.separar(mensaje.value)
                    except cifrado.ErrorCifrado:
                        print("[ENGINE][CIFRADO][ERROR] Orden descartada: no viene cifrada.", flush=True)
                        continue
                    if id_destino != mi_id_estacion:
                        continue

                    if not obtener_clave():
                        print("[ENGINE][CIFRADO][ERROR] Orden descartada: la estación no tiene clave (revocada).", flush=True)
                        continue
                    try:
                        _, contenido = cifrado.descifrar(obtener_clave(), mensaje.value)
                    except cifrado.ErrorCifrado as error:
                        print(f"[ENGINE][CIFRADO][ERROR] No se puede descifrar la orden: {error}", flush=True)
                        error_cifrado.set()
                        continue

                    print(f"[ENGINE] Orden recibida (descifrada): {contenido}", flush=True)

                    partes = contenido.split("#")

                    if len(partes) != 5:
                        print("[ENGINE] Orden descartada: Formato Incorrecto", flush=True)
                        continue

                    id_peticion, tipo, id_operario, id_estacion, tiempo = partes

                    if tipo != "ORDEN_RIEGO":
                        print(f"[ENGINE] Tipo de orden desconocido: {tipo}", flush=True)
                        continue

                    try:
                        tiempo_riego = int(tiempo)

                        if tiempo_riego <= 0:
                            raise ValueError

                    except ValueError:
                        print("[ENGINE] Duración de riego inválida.", flush=True)
                        continue

                    if id_estacion != mi_id_estacion:
                        continue

                    #if not monitor_conectado.is_set():
                    #    print(
                    #        "[ENGINE][AVISO] Orden rechazada: el Monitor está desconectado.",
                    #        flush=True
                    #    )
                    #    continue
                    
                    engine_db.guardar_riego(id_peticion, id_operario, id_estacion, tiempo_riego)

                    riego = engine_db.obtener_riego(id_peticion, id_estacion)

                    if riego is None:
                        continue

                    (
                        id_guardado,
                        operario_guardado,
                        estacion_guardada,
                        tiempo_objetivo,
                        tiempo_transcurrido,
                        volumen_acumulado,
                        estado_riego
                    ) = riego

                    if estado_riego == "FINALIZADO":
                        continue

                    if estado_riego != "EN_CURSO":
                        continue

                    ejecutar_riego(productor, id_guardado, operario_guardado, estacion_guardada, tiempo_objetivo, tiempo_transcurrido, volumen_acumulado)

    finally:
        consumidor.close()

"""MAIN"""

def main():
    print("WM_WateringStation Engine iniciado")
    
    config = load_engine_config()

    print("[ENGINE] Iniciando...", flush=True)
    print(
        f"[ENGINE] Sockets: "
        f"{config.monitor_host}:{config.monitor_port}",
        flush=True
    )
    print(
        f"[ENGINE] Kafka: "
        f"{config.kafka_host}:{config.kafka_port}",
        flush=True
    )

    if len(sys.argv) >= 2:
        puerto = int(sys.argv[1])
    else:
        puerto =  6000

    detener = threading.Event()
    consumidor = None
    productor = None
    hilo_servidor = None
    hilo_kafka = None
    

    try:

        """SOCKETS"""
        #arrancar el servidor en hilo aparte
        hilo_servidor = threading.Thread(target=servidor_monitor, args=(puerto, detener), daemon=True)
        hilo_servidor.start()

        if not estacion_identificada.wait(timeout=60):
            raise TimeoutError(
                "El Monitor no ha enviado el ID de estación en 60 segundos."
            )

        """KAFKA"""

        consumidor = crear_consumidor_kafka(config.kafka_host, config.kafka_port, id_estacion_engine)

        productor = crear_productor_kafka(config.kafka_host, config.kafka_port)

        hilo_kafka = threading.Thread(target=escuchar_ordenes, args=(consumidor, productor, detener, id_estacion_engine), daemon=True)

        hilo_kafka.start()

        print("\n[ENGINE] Conexiones Kafka creadas.", flush=True)

        menu(detener)

    except KeyboardInterrupt:
        print("\n[ENGINE] Cerrando...", flush=True)

    finally:
        detener.set()
        if hilo_servidor is not None:
            hilo_servidor.join(timeout=2)
        if hilo_kafka is not None:
            hilo_kafka.join(timeout=3)
        if productor is not None:
            productor.close(timeout=5)
        print("[ENGINE] Cerrado.", flush=True)

if __name__ == "__main__":
    main()