const express = require("express");
const crypto = require("node:crypto");

let config;
try {
    config = require("./config");
} catch (error) {
    console.error(`[REGISTRY][ERROR] Configuración incorrecta: ${error.message}`);
    process.exit(1);
}

const bd = require("./db");
const rutaBD = bd.inicializar(config.rutaBD);

const app = express();

// El ID viaja después por el protocolo de sockets (TIPO#campo#campo),
const PATRON_ID = /^[A-Za-z0-9_-]{1,32}$/;

// En la BD solo se guarda el hash del token, nunca el token.
function hashToken(token) {
    return crypto.createHash("sha256").update(token, "utf8").digest("hex");
}

// Se comparan los hashes de los dos textos
// para que siempre tengan la misma longitud 
function iguales(a, b) {
    const hashA = crypto.createHash("sha256").update(a, "utf8").digest();
    const hashB = crypto.createHash("sha256").update(b, "utf8").digest();
    return crypto.timingSafeEqual(hashA, hashB);
}

function ahora() {
    return Math.floor(Date.now() / 1000);
}

function aIso(epoch) {
    return new Date(epoch * 1000).toISOString();
}

// Detrás del proxy de Railway, la IP real del cliente llega en X-Forwarded-For.
function ipCliente(req) {
    const reenviada = req.get("X-Forwarded-For");
    if (reenviada) {
        return reenviada.split(",")[0].trim();
    }
    return req.socket.remoteAddress;
}

function log(req, mensaje) {
    console.log(`[REGISTRY] ${mensaje} (IP: ${ipCliente(req)})`);
}

function metodoNoPermitido(req, res) {
    res.status(405).json({ error: "Método no permitido en esta ruta." });
}

// Middleware: se ejecuta antes de CUALQUIER ruta. Sin la API key correcta, 401.
app.use((req, res, next) => {
    const recibida = req.get("X-API-Key") || "";

    if (!iguales(recibida, config.apiKey)) {
        log(req, `Petición rechazada (API key incorrecta): ${req.method} ${req.path}`);
        return res.status(401).json({ error: "No autorizado: API key ausente o incorrecta." });
    }
    next();
});

// Convierte el cuerpo JSON de la petición en un objeto (req.body).
app.use(express.json());

// Alta de una WS (o renovación de su token si ya estaba dada de alta).
app.put("/api/ws/:id", (req, res) => {
    const idEstacion = req.params.id;
    if (!PATRON_ID.test(idEstacion)) {
        return res.status(400).json({ error: "ID no válido: solo letras, números, '-' y '_' (máx. 32)." });
    }

    const datos = (req.body && typeof req.body === "object" && !Array.isArray(req.body)) ? req.body : {};
    const ubicacion = String(datos.ubicacion ?? "").trim();
    if (!ubicacion || ubicacion.includes("#") || ubicacion.includes("\n")) {
        return res.status(400).json({ error: "La ubicación es obligatoria y no puede contener '#' ni saltos de línea." });
    }

    const instante = ahora();
    const token = crypto.randomBytes(32).toString("base64url");
    const expira = instante + config.tokenTtl;

    const nueva = bd.guardar(idEstacion, ubicacion, hashToken(token), expira, instante);
    log(req, `${nueva ? "Alta" : "Renovación de token"} de ${idEstacion} en '${ubicacion}'`);

    res.status(nueva ? 201 : 200).json({
        id: idEstacion,
        ubicacion,
        token,// la ÚNICA vez que el token viaja como tal
        expira,
        expira_iso: aIso(expira),
    });
});

// Listado de todas las WS registradas.
app.get("/api/ws", (req, res) => {
    const instante = ahora();
    const estaciones = bd.listar().map((estacion) => ({
        ...estacion,
        expira_iso: aIso(estacion.expira),
        token_vigente: estacion.expira > instante,
    }));

    res.status(200).json({ total: estaciones.length, estaciones });
});

// Consulta de una WS.
app.get("/api/ws/:id", (req, res) => {
    const estacion = bd.obtener(req.params.id);
    if (estacion === null) {
        return res.status(404).json({ error: `La estación ${req.params.id} no está registrada.` });
    }

    delete estacion.tokenHash;// nunca se devuelve, ni siquiera el hash
    res.status(200).json({
        ...estacion,
        expira_iso: aIso(estacion.expira),
        token_vigente: estacion.expira > ahora(),
    });
});

// Baja de una WS.
app.delete("/api/ws/:id", (req, res) => {
    if (!bd.borrar(req.params.id)) {
        return res.status(404).json({ error: `La estación ${req.params.id} no está registrada.` });
    }

    log(req, `Baja de ${req.params.id}`);
    res.status(204).end();
});

// Uso interno de WM_Central: comprueba el token que presenta una WS.
app.post("/api/ws/:id/validar", (req, res) => {
    const idEstacion = req.params.id;
    const token = (req.body && typeof req.body.token === "string") ? req.body.token : "";

    const estacion = bd.obtener(idEstacion);
    if (estacion === null) {
        log(req, `Validación fallida de ${idEstacion}: no registrada`);
        return res.status(404).json({ valido: false, motivo: "NO_REGISTRADA" });
    }

    if (!iguales(hashToken(token), estacion.tokenHash)) {
        log(req, `Validación fallida de ${idEstacion}: token incorrecto`);
        return res.status(401).json({ valido: false, motivo: "TOKEN_INVALIDO" });
    }

    if (estacion.expira <= ahora()) {
        log(req, `Validación fallida de ${idEstacion}: token caducado`);
        return res.status(401).json({ valido: false, motivo: "TOKEN_CADUCADO" });
    }

    log(req, `Validación correcta de ${idEstacion}`);
    res.status(200).json({ valido: true, ubicacion: estacion.ubicacion });
});

// Cualquier otro verbo en rutas que sí existen: 405.
app.all("/api/ws", metodoNoPermitido);
app.all("/api/ws/:id", metodoNoPermitido);
app.all("/api/ws/:id/validar", metodoNoPermitido);

// Ninguna ruta ha respondido: 404.
app.use((req, res) => {
    res.status(404).json({ error: "Recurso no encontrado." });
});

// Cualquier errorñ---+`````````````````````````````````````````````````````````````nhmjjjjjjjjjaquí
// y se responde de forma controlada, sin tumbar el servidor.
app.use((error, req, res, next) => {
    if (error.type === "entity.parse.failed") {
        return res.status(400).json({ error: "El cuerpo de la petición no es un JSON válido." });
    }

    console.error(`[REGISTRY][ERROR] ${req.method} ${req.path}: ${error.message}`);
    res.status(500).json({ error: "Error interno del Registry." });
});


app.listen(config.puerto, () => {
    console.log(`[REGISTRY] Escuchando en el puerto ${config.puerto}`);
    console.log(`[REGISTRY] Base de datos: ${rutaBD}`);
});

function cerrar() {
    console.log(`[REGISTRY] Cerrando el Registry...`);
    process.exit(0);
}
process.on("SIGINT", cerrar);
process.on("SIGTERM", cerrar);