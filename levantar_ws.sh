#!/bin/bash
# Levanta estaciones (Engine + Monitor) en el PC 2.
# Uso: ./levantar_ws.sh [CANTIDAD] [INICIO] [UBICACION]
#   ./levantar_ws.sh               -> WS-01..WS-03 en Alicante
#   ./levantar_ws.sh 5             -> WS-01..WS-05
#   ./levantar_ws.sh 1 4           -> añade solo WS-04 (sin tocar las que ya están)
#   ./levantar_ws.sh 1 4 Madrid    -> añade WS-04 con ubicación Madrid
#
# Release 2: en cada ventana del Monitor hay que elegir
#   1 -> alta en WM_Registry (token)   y después   5 -> autenticarse en la Central.

cd "$(dirname "$0")" || exit 1   # ejecutar siempre desde la raíz del proyecto

if [ ! -f .env ]; then
  echo "ERROR: no existe .env en $(pwd). Cópialo de .env.example y rellénalo."
  exit 1
fi

# Lee una variable del .env (sin ejecutar el fichero)
leer_env() {
  grep -E "^$1=" .env | tail -n 1 | cut -d= -f2- | tr -d '"' | tr -d "'" | tr -d '\r'
}

CANTIDAD=${1:-3}
INICIO=${2:-1}
UBICACION=${3:-Alicante}
CENTRAL_HOST=${CENTRAL_HOST:-$(leer_env CENTRAL_HOST)}
CENTRAL_PORT=${CENTRAL_PORT:-$(leer_env CENTRAL_PORT)}
FIN=$((INICIO + CANTIDAD - 1))

# Comprobaciones de las variables de la R2 que necesita el Monitor
for VAR in CENTRAL_HOST CENTRAL_PORT; do
  if [ -z "${!VAR}" ]; then
    echo "ERROR: falta $VAR en el .env"
    exit 1
  fi
done
for VAR in REGISTRY_URL REGISTRY_API_KEY TLS_CERT_B64 KAFKA_HOST KAFKA_PORT; do
  if [ -z "$(leer_env $VAR)" ]; then
    echo "AVISO: $VAR está vacía en el .env (el Monitor o el Engine pueden fallar)"
  fi
done

# Solo se limpia si se empieza desde la 1 (si se añaden más, no se tumban las existentes)
if [ "$INICIO" -eq 1 ]; then
  echo "Limpiando estaciones anteriores..."
  docker rm -f $(docker ps -aq --filter name=engine-) 2>/dev/null
  docker rm -f $(docker ps -aq --filter name=monitor-) 2>/dev/null
fi

echo "Construyendo imágenes..."
docker compose build wm-engine wm-monitor || exit 1

echo "Central: $CENTRAL_HOST:$CENTRAL_PORT"
echo "Levantando estaciones WS-$(printf "%02d" $INICIO) a WS-$(printf "%02d" $FIN)..."
for i in $(seq "$INICIO" "$FIN"); do
  ID=$(printf "%02d" "$i")
  PUERTO=$((6000 + i))

  echo "-> WS-$ID (engine-$ID:$PUERTO, $UBICACION)"
  gnome-terminal --title="Engine-$ID" -- bash -c "docker compose run --rm --name engine-$ID wm-engine python -W ignore -u WM_WateringStation/Engine/WM_WS_E.py $PUERTO; exec bash"

  sleep 3   # dar tiempo a que exista el contenedor del engine antes de que el monitor lo busque

  gnome-terminal --title="Monitor-$ID" -- bash -c "docker compose run --rm --name monitor-$ID wm-monitor python -W ignore -u WM_WateringStation/Monitor/WM_WS_M.py $CENTRAL_HOST $CENTRAL_PORT engine-$ID $PUERTO WS-$ID '$UBICACION'; exec bash"
done

echo "¡Estaciones levantadas! En cada Monitor: opción 1 (Registry) y luego opción 5 (Central)."
