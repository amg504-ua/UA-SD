#!/bin/bash
# Levanta operarios (WM_FO) y el módulo del tiempo (WM_W) en el PC 1.
# Uso: ./levantar_fo.sh [CANTIDAD] [INICIO]
#   ./levantar_fo.sh        -> WM_W + FO-01..FO-03
#   ./levantar_fo.sh 1 4    -> añade solo FO-04 (WM_W no se toca)

cd "$(dirname "$0")" || exit 1   # ejecutar siempre desde la raíz del proyecto

if [ ! -f .env ]; then
  echo "ERROR: no existe .env en $(pwd). Cópialo de .env.example y rellénalo."
  exit 1
fi

leer_env() {
  grep -E "^$1=" .env | tail -n 1 | cut -d= -f2- | tr -d '"' | tr -d "'" | tr -d '\r'
}

CANTIDAD=${1:-3}
INICIO=${2:-1}
FIN=$((INICIO + CANTIDAD - 1))

for VAR in KAFKA_HOST KAFKA_PORT; do
  if [ -z "$(leer_env $VAR)" ]; then
    echo "ERROR: falta $VAR en el .env"
    exit 1
  fi
done

# Release 2: IP del PC para la tabla de operarios.
# Si no está en el .env, se coge la primera IP del equipo.
FO_IP=${FO_IP:-$(leer_env FO_IP)}
if [ -z "$FO_IP" ] || [ "$FO_IP" = "-" ]; then
  FO_IP=$(hostname -I | awk '{print $1}')
fi
export FO_IP   # compose la pasa al contenedor (FO_IP: ${FO_IP:--})
echo "IP del operario: $FO_IP"

# WM_W solo se levanta al empezar desde 1 (hay una única instancia)
LEVANTAR_WMW=0
if [ "$INICIO" -eq 1 ]; then
  LEVANTAR_WMW=1
  for VAR in API_URL API_KEY_WMW OPENWEATHER_API_KEY; do
    if [ -z "$(leer_env $VAR)" ]; then
      echo "AVISO: $VAR está vacía en el .env (WM_W no podrá consultar el clima o avisar a la API)"
    fi
  done
  if [ ! -f WM_W/ciudades.txt ]; then
    echo "AVISO: no existe WM_W/ciudades.txt, se crea vacío"
    touch WM_W/ciudades.txt   # si no existe, Docker crearía una carpeta en su lugar
  fi
fi

if [ "$INICIO" -eq 1 ]; then
  echo "Limpiando operarios y WM_W anteriores..."
  docker rm -f $(docker ps -aq --filter name=fo-) 2>/dev/null
  docker rm -f wm-w-clima 2>/dev/null
fi

echo "Construyendo imágenes..."
if [ "$LEVANTAR_WMW" -eq 1 ]; then
  docker compose build wm-fo wm-w || exit 1
else
  docker compose build wm-fo || exit 1
fi

if [ "$LEVANTAR_WMW" -eq 1 ]; then
  echo "-> WM_W"
  gnome-terminal --title="WM_W" -- bash -c "docker compose run --rm --name wm-w-clima wm-w python -W ignore -u WM_W/WM_W.py; exec bash"
fi

echo "Levantando operarios FO-$(printf "%02d" $INICIO) a FO-$(printf "%02d" $FIN)..."
for i in $(seq "$INICIO" "$FIN"); do
  ID=$(printf "%02d" "$i")
  echo "-> FO-$ID"
  gnome-terminal --title="Operario-$ID" -- bash -c "FO_IP=$FO_IP docker compose run --rm --name fo-$ID wm-fo python -W ignore -u WM_FieldOperator/WM_FO.py FO-$ID; exec bash"
done

echo "¡Operarios y WM_W levantados! Revisa las nuevas ventanas."
