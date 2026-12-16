FROM node:22-slim

ENV NODE_ENV=production

WORKDIR /app

# Primero solo package.json: así Docker reutiliza la capa de "npm install"
# mientras no cambien las dependencias
COPY package.json ./
RUN npm install --omit=dev

COPY . .

# Solo documenta el puerto; el real lo dan PORT (Railway) o FRONT_PORT
EXPOSE 3000

CMD ["node", "server.js"]