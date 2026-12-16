import requests
import time
import threading
from Common.config import load_weather_config

URL_OPENWEATHER = "https://api.openweathermap.org/data/2.5/weather"
ESTADOS_LLUVIA = ("Rain", "Drizzle", "Thunderstorm")
MENSAJE_SIN_CLIMA = "Imposible acceder al clima. Conexión con OpenWeather no disponible."

estado_previo = {}
ultimas_estaciones = {}   # última lista de estaciones recibida de la API

def leer_ciudades(path) -> dict:
    """Lee ciudades.txt (ID_ESTACION#CIUDAD) devuelve
    {id: ciudad}."""
    ciudades = {}
    try:
        with open(path, encoding="utf-8") as f:
            for linea in f:
                linea = linea.strip()
                if not linea:
                    continue
                partes = linea.split("#")
                if len(partes) == 2:
                    id_estacion, ciudad = partes
                    ciudades[id_estacion.strip()] = ciudad.strip()
    except FileNotFoundError as e:
        print(f"Fichero Inexistente: {e}")
    return ciudades

def guardar_ciudades(path, ciudades):
    try:
        with open(path, "w", encoding="utf-8") as f:
            for id_estacion, ciudad in ciudades.items():
                f.write(f"{id_estacion}#{ciudad}\n")
    except OSError as e:
        print(f"No se pudo guardar {path}: {e}")

def consultar_clima(ciudad, api_key):
    try:
        respuesta = requests.get(URL_OPENWEATHER, params={"q":ciudad, "appid":api_key, "units":"metric", "lang":"es"}, timeout=3)
    except requests.RequestException:
        return None, "OPENWEATHER_NO_DISPONIBLE"
    if respuesta.status_code == 404:
        return None, "CIUDAD_NO_ENCONTRADA"
    elif respuesta.status_code != 200:
        return None, "OPENWEATHER_NO_DISPONIBLE"

    datos = respuesta.json()
    temperatura = datos["main"]["temp"]
    descripcion = datos["weather"][0]["description"]
    llueve = datos["weather"][0]["main"] in ESTADOS_LLUVIA

    return ({"temperatura": temperatura, "descripcion": descripcion, "llueve":llueve}, None)

def evaluar_alerta(datos):
    """Devuelve "HELADA", "LLUVIA" o None si el clima es bueno."""
    if datos["temperatura"] < 0:
        return "HELADA"
    if datos["llueve"]:
        return "LLUVIA"
    return None

def cabecera(config):
    return {"X-API-Key": config.api_key_wmw}

def enviar_alerta(config, id_estacion, ciudad, temperatura, motivo):
    try:
        envio = requests.put(f"{config.api_url}/alertas/{id_estacion}",
                            json={"ciudad": ciudad, "temperatura": temperatura, "motivo": motivo}, 
                            headers=cabecera(config), timeout=3)
        return 200 <= envio.status_code < 300
    except requests.RequestException:
        return False

def cancelar_alerta(config, id_estacion):
    try:
        envio = requests.delete(f"{config.api_url}/alertas/{id_estacion}", headers=cabecera(config), timeout=3)
        return 200 <= envio.status_code < 300
    except requests.RequestException:
        return False

def enviar_clima(config, disponible, error, ciudades):
    try:
        envio = requests.put(f"{config.api_url}/clima",
                            json={"openweather_disponible": disponible, "error": error, "ciudades": ciudades}, 
                            headers=cabecera(config), timeout=3)
        return 200 <= envio.status_code < 300
    except requests.RequestException:
        return False

def obtener_estaciones_api(config):
    """Devuelve {id_estacion: ubicacion} con las estaciones que conoce API_Central, o None si no responde."""
    try:
        respuesta = requests.get(f"{config.api_url}/estaciones", timeout=3)
    except requests.RequestException:
        return None
    if not 200 <= respuesta.status_code < 300:
        return None
    estaciones = {}
    for estacion in respuesta.json().get("estaciones", []):
        if estacion.get("ubicacion"):
            estaciones[estacion["id_estacion"]] = estacion["ubicacion"]
    return estaciones

def ciudades_actuales(config):
    """Ubicación de la API para cada estación, sustituida por la del fichero si se cambió en el menú."""
    return {**ultimas_estaciones, **leer_ciudades(config.ciudades_path)}

def ciclo_clima(config):
    global ultimas_estaciones
    while True:
        estaciones_api = obtener_estaciones_api(config)
        if estaciones_api is not None:
            ultimas_estaciones = estaciones_api
        else:
            print("API_Central no responde. Uso la última lista de estaciones conocida.")
        ciudades = ciudades_actuales(config)

        lista_clima = []
        disponible, error = True, None
        consultadas = {}

        for id_estacion, ciudad in ciudades.items():
            if ciudad not in consultadas:
                clima = consultar_clima(ciudad, config.openweather_api_key)
                consultadas[ciudad] = clima
            datos, err = consultadas[ciudad]

            if err == "OPENWEATHER_NO_DISPONIBLE":
                disponible = False
                error = MENSAJE_SIN_CLIMA
                break
            elif err == "CIUDAD_NO_ENCONTRADA":
                print(f"[{id_estacion}] Ciudad '{ciudad}' no encontrada.")
                continue
            lista_clima.append({
                "id_estacion": id_estacion,
                "ciudad": ciudad,
                "temperatura": datos["temperatura"],
                "descripcion": datos["descripcion"],
                "llueve": datos["llueve"],
            })
            motivo = evaluar_alerta(datos)
            if id_estacion not in estado_previo or estado_previo[id_estacion] != motivo:
                if motivo:
                    ok = enviar_alerta(config, id_estacion, ciudad, datos["temperatura"], motivo)
                else:
                    ok = cancelar_alerta(config, id_estacion)
                if not ok:
                    print("Imposible conectar con API_Central...")
                    continue
                estado_previo[id_estacion] = motivo
                print(f"[{id_estacion}] {'ALERTA ' + motivo if motivo else 'Clima favorable'} ({ciudad}, {datos['temperatura']} ºC)")

        for id_estacion in list(estado_previo):
            if id_estacion not in ciudades and estado_previo[id_estacion]:
                if cancelar_alerta(config, id_estacion):
                    del estado_previo[id_estacion]

        if not disponible:
            print(MENSAJE_SIN_CLIMA)
            lista_clima = []
        if not enviar_clima(config, disponible, error, lista_clima):
            print("Imposible enviar el clima a API_Central.")
        time.sleep(4)

def menu(config):
    while True:
        print("Opciones")
        print("1. Ver Ciudades")
        print("2. Añadir / Cambiar Ciudad de una WS")
        print("3. Quitar cambio manual (volver a la ciudad del registro)")
        print("4. Salir")
        opcion = input("Opción: ").strip()

        match opcion:
            case "1":
                ciudades = ciudades_actuales(config)
                manuales = leer_ciudades(config.ciudades_path)
                if not ciudades:
                    print("No hay estaciones todavía (¿API_Central disponible?).")
                for id_estacion, ciudad in ciudades.items():
                    origen = " (cambiada en el menú)" if id_estacion in manuales else ""
                    print(f"  {id_estacion} -> {ciudad}{origen}")
            case "2":
                id_estacion = input("ID de la WS: ").strip()
                ciudad = input("Ciudad: ").strip()
                if not id_estacion or not ciudad or "#" in id_estacion or "#" in ciudad:
                    print("Datos no válidos (no pueden estar vacíos ni contener '#').")
                else:
                    anterior = ciudades_actuales(config).get(id_estacion)
                    manuales = leer_ciudades(config.ciudades_path)
                    manuales[id_estacion] = ciudad
                    guardar_ciudades(config.ciudades_path, manuales)
                    if anterior:
                        print(f"{id_estacion}: {anterior} -> {ciudad}")
                    else:
                        print(f"{id_estacion} añadida en {ciudad}")
            case "3":
                id_estacion = input("ID de la WS: ").strip()
                manuales = leer_ciudades(config.ciudades_path)
                if id_estacion in manuales:
                    del manuales[id_estacion]
                    guardar_ciudades(config.ciudades_path, manuales)
                    ciudad = ultimas_estaciones.get(id_estacion)
                    if ciudad:
                        print(f"{id_estacion} vuelve a su ciudad del registro: {ciudad}")
                    else:
                        print(f"{id_estacion} ya no se vigila (no está en la API).")
                else:
                    print(f"{id_estacion} no tiene ningún cambio manual.")
            case "4":
                break
            case _:
                print("Opción no válida.")

def main():
    config = load_weather_config()
    print("WM_W iniciado. Consultando el clima cada 4 segundos...")
    threading.Thread(target=ciclo_clima, args=(config,), daemon=True).start()
    menu(config)

if __name__ == "__main__":
    main()
