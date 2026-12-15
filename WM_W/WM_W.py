import requests
import time
import threading
from Common.config import load_weather_config

URL_OPENWEATHER = "https://api.openweathermap.org/data/2.5/weather"
ESTADOS_LLUVIA = ("Rain", "Drizzle", "Thunderstorm")
MENSAJE_SIN_CLIMA = "Imposible acceder al clima. Conexión con OpenWeather no disponible."

estado_previo = {}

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

def ciclo_clima(config):
    while True:
        ciudades = leer_ciudades(config.ciudades_path)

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
        print("3. Quitar WS")
        print("4. Salir")
        opcion = input("Opción: ").strip()

        match opcion:
            case "1":
                ciudades = leer_ciudades(config.ciudades_path)
                if not ciudades:
                    print("No hay estaciones configuradas.")
                for id_estacion, ciudad in ciudades.items():
                    print(f"  {id_estacion} -> {ciudad}")
            case "2":
                id_estacion = input("ID de la WS: ").strip()
                ciudad = input("Ciudad: ").strip()
                if not id_estacion or not ciudad or "#" in id_estacion or "#" in ciudad:
                    print("Datos no válidos (no pueden estar vacíos ni contener '#').")
                else:
                    ciudades = leer_ciudades(config.ciudades_path)
                    anterior = ciudades.get(id_estacion)
                    ciudades[id_estacion] = ciudad
                    guardar_ciudades(config.ciudades_path, ciudades)
                    if anterior:
                        print(f"{id_estacion}: {anterior} -> {ciudad}")
                    else:
                        print(f"{id_estacion} añadida en {ciudad}")
            case "3":
                id_estacion = input("ID de la WS a quitar: ").strip()
                ciudades = leer_ciudades(config.ciudades_path)
                if id_estacion in ciudades:
                    del ciudades[id_estacion]
                    guardar_ciudades(config.ciudades_path, ciudades)
                    print(f"{id_estacion} eliminada.")
                else:
                    print(f"No existe la estación {id_estacion}.")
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