import sqlite3
from datetime import datetime
from pathlib import Path
from Common.config import load_central_config

config = load_central_config()
ruta_configurada = Path(config.database_path)

if not ruta_configurada.is_absolute():
    ruta_configurada = (
        Path(__file__).resolve().parent.parent / ruta_configurada
    )

# Crear el directorio si no existe
ruta_configurada.parent.mkdir(parents=True, exist_ok=True)

# Ruta definitiva de SQLite
Ruta_BD = str(ruta_configurada)

#funciones para la base de datos
def obtener_conexion():
    #con esto se conecta a la base de datos, el time out sirve para
    #evitar bloqueos cuando dos estaciones actuen a la vez
    return sqlite3.connect(Ruta_BD, timeout=10)

#iniciaizar la base de datos y crearla si no existe
def inicializar():
    conexion = obtener_conexion()
    creador = conexion.cursor()

    #crear la tabla de estaciones de riego
    creador.execute('''
    CREATE TABLE IF NOT EXISTS WATERING_STATIONS (
            id_estacion TEXT PRIMARY KEY,
            ubicacion TEXT NOT NULL,
            estado TEXT NOT NULL,
            caudal REAL DEFAULT 0.0,
            volumen REAL DEFAULT 0.0,
            operario TEXT DEFAULT '-'
        )
    ''')
    creador.execute("PRAGMA table_info(WATERING_STATIONS)")
    columnas = {fila[1] for fila in creador.fetchall()}
    for nombre, definicion in (
        ("caudal", "REAL DEFAULT 0.0"),
        ("volumen", "REAL DEFAULT 0.0"),
        ("operario", "TEXT DEFAULT '-'"),
        ("clave_simetrica", "TEXT"),
        ("ip", "TEXT"),
    ):
        if nombre not in columnas:
            creador.execute(f"ALTER TABLE WATERING_STATIONS ADD COLUMN {nombre} {definicion}")

    # Columnas de una versión de pruebas anterior que ya no se usan
    for antigua in ("clave", "autenticada"):
        if antigua in columnas:
            creador.execute(f"ALTER TABLE WATERING_STATIONS DROP COLUMN {antigua}")

    # Al arrancar nadie está conectado. Las claves NO se borran:
    # hacen falta para descifrar los mensajes que se quedaron esperando en Kafka.
    creador.execute("UPDATE WATERING_STATIONS SET ESTADO = 'DESCONECTADA', caudal = 0.0, volumen = 0.0, operario = '-'")

    # Crear la tabla de resúmenes pendientes de confirmación
    creador.execute('''
        CREATE TABLE IF NOT EXISTS PENDING_SUMMARIES (
            id_peticion TEXT NOT NULL,
            id_operario TEXT NOT NULL,
            mensaje TEXT NOT NULL,
            PRIMARY KEY (id_peticion, id_operario)
        )
    ''')

    #crear la tabla de la auditoría
    creador.execute('''
        CREATE TABLE IF NOT EXISTS AUDITORIA (
            id_evento INTEGER PRIMARY KEY AUTOINCREMENT,
            fecha TEXT NOT NULL,
            nivel TEXT NOT NULL,
            accion TEXT NOT NULL,
            origen TEXT NOT NULL,
            ip TEXT NOT NULL DEFAULT '-',
            descripcion TEXT
        )
    ''')

    #Crear Tabla Operarios
    creador.execute('''
        CREATE TABLE IF NOT EXISTS OPERARIOS(
            id_operario TEXT PRIMARY KEY,
            ip TEXT NOT NULL DEFAULT '-',
            ultima_actividad TEXT NOT NULL
        )
    ''')

    #Crear Tabla Riegos
    creador.execute('''
        CREATE TABLE IF NOT EXISTS RIEGOS(
            id_peticion TEXT PRIMARY KEY,
            id_operario TEXT NOT NULL,
            id_estacion TEXT NOT NULL REFERENCES WATERING_STATIONS(id_estacion),
            tiempo_riego INTEGER NOT NULL DEFAULT 0,
            caudal REAL NOT NULL DEFAULT 0,
            volumen_acumulado REAL NOT NULL DEFAULT 0,
            estado TEXT NOT NULL
        )
    ''')

    creador.execute("UPDATE RIEGOS SET estado = 'INTERRUMPIDO' WHERE estado = 'EN_CURSO'")

    #Crear Tabla Alertas
    creador.execute('''
        CREATE TABLE IF NOT EXISTS ALERTAS(
            id_alerta INTEGER PRIMARY KEY AUTOINCREMENT,
            id_estacion TEXT NOT NULL REFERENCES WATERING_STATIONS(id_estacion),
            ciudad TEXT NOT NULL,
            temperatura REAL NOT NULL,
            motivo TEXT NOT NULL,
            fecha TEXT NOT NULL,
            activa INTEGER NOT NULL DEFAULT 1
        )
    ''')

    conexion.commit()
    conexion.close()
    print("[BASE DE DATOS] Inicializada.")

#Funcion para guardar las estaciones ne la bd
def guardar_estacion(id_estacion, ubicacion, estado_inicial="DISPONIBLE"):
    conexion = obtener_conexion()
    creador = conexion.cursor()

    #insertar si no existe o actualizar si ya existe
    creador.execute('''
        INSERT OR REPLACE INTO WATERING_STATIONS (id_estacion, ubicacion, estado, caudal, volumen, operario)
        VALUES (?, ?, ?, 0.0, 0.0, '-')
    ''', (id_estacion, ubicacion, estado_inicial))
    
    conexion.commit()
    conexion.close()

#funcion para modificar los estados de las maquinas
def modificar_estados(id_estacion, nuevo_estado):
    conexion = obtener_conexion()
    creador = conexion.cursor()
    
    #insertar si no existe o actualizar si ya existe
    creador.execute('''
        UPDATE WATERING_STATIONS
        SET estado = ?
        WHERE id_estacion = ?
    ''', (nuevo_estado, id_estacion))

    conexion.commit()
    conexion.close()
    print(f"[ACTUALIZACIÓN] Estado de la estación '{id_estacion}' actualizado a '{nuevo_estado}'.")

#funcion para actualizar los datos de riego
def actualizar_datos(id_estacion, caudal, volumen, operario, estado="REGANDO"):
    conexion = obtener_conexion()
    try:
        creador = conexion.cursor()
        creador.execute("SELECT estado FROM WATERING_STATIONS WHERE id_estacion = ?", (id_estacion,))
        fila = creador.fetchone()
        anterior = fila[0] if fila else None
 
        creador.execute('''
            UPDATE WATERING_STATIONS
            SET caudal = ?, volumen = ?, operario = ?, estado = 'REGANDO'
            WHERE id_estacion = ? AND estado IN ('DISPONIBLE', 'REGANDO')
        ''', (caudal, volumen, operario, id_estacion))
        actualizado = creador.rowcount > 0
        conexion.commit()
    finally:
        conexion.close()
 
    return anterior if actualizado else None


def finalizar_riego(id_estacion):
    conexion = obtener_conexion()
    try:
        creador = conexion.cursor()
        creador.execute("SELECT estado FROM WATERING_STATIONS WHERE id_estacion = ?", (id_estacion,))
        fila = creador.fetchone()
        estaba_regando = fila is not None and fila[0] == "REGANDO"
 
        creador.execute('''
            UPDATE WATERING_STATIONS
            SET caudal = 0.0, volumen = 0.0, operario = '-',
                estado = CASE WHEN estado = 'REGANDO' THEN 'DISPONIBLE' ELSE estado END
            WHERE id_estacion = ?
        ''', (id_estacion,))
        creador.execute('''
            UPDATE RIEGOS SET estado = 'INTERRUMPIDO' WHERE id_estacion = ? AND estado = 'EN_CURSO'
        ''', (id_estacion,))
        conexion.commit()
    finally:
        conexion.close()
 
    return estaba_regando

#Función para devolver las estaciones registradas
def devolver_estaciones():
    conexion = obtener_conexion()
    creador = conexion.cursor()
    creador.execute("SELECT id_estacion, ubicacion, estado, caudal, volumen, operario FROM WATERING_STATIONS")
    estaciones = creador.fetchall()
    
    conexion.close()
    return estaciones

def existe_estacion(id_estacion):
    """Comprueba si una estación ya está registrada en SQLite."""
    conexion = obtener_conexion()
    cursor = conexion.cursor()

    cursor.execute(
        "SELECT 1 FROM WATERING_STATIONS WHERE id_estacion = ?",
        (id_estacion,)
    )

    existe = cursor.fetchone() is not None
    conexion.close()

    return existe

def guardar_resumen_pendiente(id_peticion, id_operario, mensaje):
    """Guarda un resumen hasta que el FO confirme su recepción."""
    conexion = obtener_conexion()
    cursor = conexion.cursor()

    cursor.execute('''
        INSERT OR IGNORE INTO PENDING_SUMMARIES
        (id_peticion, id_operario, mensaje)
        VALUES (?, ?, ?)
    ''', (id_peticion, id_operario, mensaje))

    conexion.commit()
    conexion.close()

def devolver_resumenes_pendientes(id_operario):
    """Devuelve los resúmenes pendientes de un FO."""
    conexion = obtener_conexion()
    cursor = conexion.cursor()

    cursor.execute('''
        SELECT mensaje
        FROM PENDING_SUMMARIES
        WHERE id_operario = ?
    ''', (id_operario,))

    resumenes = cursor.fetchall()
    conexion.close()

    return [resumen[0] for resumen in resumenes]

def eliminar_resumen_pendiente(id_peticion, id_operario):
    """Elimina un resumen cuando el FO confirma su recepción."""
    conexion = obtener_conexion()
    cursor = conexion.cursor()

    cursor.execute('''
        DELETE FROM PENDING_SUMMARIES
        WHERE id_peticion = ? AND id_operario = ?
    ''', (id_peticion, id_operario))

    conexion.commit()
    conexion.close()

def registrar_autenticacion(id_estacion, ubicacion, clave, ip):
    #Guarda o actualiza la estación tras una autenticación correcta:
    #ubicación que dice el Registry, clave simétrica nueva, IP y estado DISPONIBLE.
    conexion = obtener_conexion()
    try:
        conexion.execute('''
            INSERT INTO WATERING_STATIONS (id_estacion, ubicacion, estado, clave_simetrica, ip)
            VALUES (?, ?, 'DISPONIBLE', ?, ?)
            ON CONFLICT(id_estacion) DO UPDATE SET
                ubicacion       = excluded.ubicacion,
                estado          = CASE WHEN estado = 'OUT_OF_SERVICE'
                                       THEN 'OUT_OF_SERVICE' ELSE 'DISPONIBLE' END,
                clave_simetrica = excluded.clave_simetrica,
                ip              = excluded.ip
        ''', (id_estacion, ubicacion, clave, ip))
        conexion.commit()
        fila = conexion.execute(
            "SELECT estado FROM WATERING_STATIONS WHERE id_estacion = ?", (id_estacion,)
        ).fetchone()
    finally:
        conexion.close()
    return fila[0]

def obtener_clave(id_estacion):
    #Devuelve la clave simétrica de la estación o None si no tiene.
    conexion = obtener_conexion()
    try:
        fila = conexion.execute(
            "SELECT clave_simetrica FROM WATERING_STATIONS WHERE id_estacion = ?", (id_estacion,)
        ).fetchone()
    finally:
        conexion.close()
    return fila[0] if fila else None

def revocar_clave(id_estacion):
    # Restaura las claves, se borra la clave simetrica y la ws
    #queda fuera de servicio hasta que el monitor la autentique
    conexion = obtener_conexion()
    try:
        cursor = conexion.execute('''
            UPDATE WATERING_STATIONS
               SET clave_simetrica = NULL, estado = 'SIN_CLAVE',
                   caudal = 0.0, volumen = 0.0, operario = '-'
             WHERE id_estacion = ? AND clave_simetrica IS NOT NULL
        ''', (id_estacion,))
        conexion.commit()
        return cursor.rowcount == 1
    finally:
        conexion.close()

#Función para guardar un evento en la tabla de auditoría
def registrar_evento_auditoria(fecha, nivel, accion, origen, ip, descripcion):
    conexion = obtener_conexion()
    try:
        conexion.execute('''
            INSERT INTO AUDITORIA (fecha, nivel, accion, origen, ip, descripcion)
            VALUES (?, ?, ?, ?, ?, ?)
        ''', (fecha, nivel, accion, origen, ip, descripcion))
        conexion.commit()
    finally:
        conexion.close()

def guardar_operario(id_operario, ip="-"):
    conexion = obtener_conexion()
    ultima_actividad = datetime.now().isoformat(timespec="seconds")
    try:
        conexion.execute('''
            INSERT INTO OPERARIOS (id_operario, ip, ultima_actividad) VALUES (?, ?, ?)
            ON CONFLICT(id_operario) DO UPDATE SET ip = excluded.ip, ultima_actividad = excluded.ultima_actividad
        ''', (id_operario, ip, ultima_actividad))
        conexion.commit()
    except sqlite3.Error as e:
        print(f"[BD] Error al guardar el operario {id_operario}: {e}", flush=True)
    finally:
        conexion.close()

def crear_riego(id_peticion, id_operario, id_estacion, tiempo_riego):
    conexion = obtener_conexion()
    try:
        conexion.execute('''
            INSERT OR IGNORE INTO RIEGOS (id_peticion, id_operario, id_estacion, tiempo_riego, estado) VALUES (?, ?, ?, ?, 'EN_CURSO')
        ''', (id_peticion, id_operario, id_estacion, tiempo_riego))
        conexion.commit()
    except sqlite3.Error as e:
        print(f"[BD] Error al crear el riego {id_peticion}: {e}", flush=True)    
    finally:
        conexion.close()

def actualizar_riego(id_peticion, caudal, volumen):
    conexion = obtener_conexion()
    try:
        conexion.execute('''
            UPDATE RIEGOS SET caudal = ?, volumen_acumulado = ? WHERE
            id_peticion = ? AND estado = 'EN_CURSO'
        ''', (caudal, volumen, id_peticion))
        conexion.commit()
    except sqlite3.Error as e:
        print(f"[BD] Error al actualizar el riego {id_peticion}: {e}", flush=True)    
    finally:
        conexion.close()

def cerrar_riego_bd(id_peticion, estado, volumen=None):
    conexion = obtener_conexion()
    try:
        conexion.execute('''
            UPDATE RIEGOS SET estado = ?, volumen_acumulado = COALESCE(?, volumen_acumulado) WHERE
            id_peticion = ? AND estado = 'EN_CURSO'
        ''', (estado, volumen, id_peticion))
        conexion.commit()
    except sqlite3.Error as e:
        print(f"[BD] Error al cerrar el riego {id_peticion}: {e}", flush=True)    
    finally:
        conexion.close()

#Funciones de Alertas
def guardar_alerta(id_estacion, ciudad, temperatura, motivo):
    #Guarda la alerta activa de una estación. Si ya tiene una, la actualiza.
    #Devuelve True si la alerta es nueva, False si solo se ha actualizado
    #y None si ha fallado la BD.
    conexion = obtener_conexion()
    try:
        cursor = conexion.execute('''
            UPDATE ALERTAS SET ciudad = ?, temperatura = ?, motivo = ?
            WHERE id_estacion = ? AND activa = 1
        ''', (ciudad, temperatura, motivo, id_estacion))

        nueva = cursor.rowcount == 0
        if nueva:
            fecha = datetime.now().isoformat(timespec="seconds")
            conexion.execute('''
                INSERT INTO ALERTAS (id_estacion, ciudad, temperatura, motivo, fecha, activa)
                VALUES (?, ?, ?, ?, ?, 1)
            ''', (id_estacion, ciudad, temperatura, motivo, fecha))

        conexion.commit()
        return nueva
    except sqlite3.Error as e:
        print(f"[BD] Error al guardar la alerta de {id_estacion}: {e}", flush=True)
        return None
    finally:
        conexion.close()

def cancelar_alerta(id_estacion):
    #Desactiva la alerta de una estación. Devuelve True si había alguna activa.
    conexion = obtener_conexion()
    try:
        cursor = conexion.execute('''
            UPDATE ALERTAS SET activa = 0 WHERE id_estacion = ? AND activa = 1
        ''', (id_estacion,))
        conexion.commit()
        return cursor.rowcount > 0
    except sqlite3.Error as e:
        print(f"[BD] Error al cancelar la alerta de {id_estacion}: {e}", flush=True)
        return False
    finally:
        conexion.close()

def alerta_activa(id_estacion):
    #Devuelve (ciudad, temperatura, motivo) de la alerta activa o None si no hay.
    conexion = obtener_conexion()
    try:
        return conexion.execute('''
            SELECT ciudad, temperatura, motivo FROM ALERTAS
            WHERE id_estacion = ? AND activa = 1
        ''', (id_estacion,)).fetchone()
    finally:
        conexion.close()

def estado_estacion(id_estacion):
    #Devuelve el estado de la estación o None si no existe.
    conexion = obtener_conexion()
    try:
        fila = conexion.execute(
            "SELECT estado FROM WATERING_STATIONS WHERE id_estacion = ?", (id_estacion,)
        ).fetchone()
    finally:
        conexion.close()
    return fila[0] if fila else None
