// Base de datos SQLite del Registry: estaciones dadas de alta y sus credenciales.
// Usa el módulo SQLite que trae Node.js (node:sqlite), sin dependencias externas.

const { DatabaseSync } = require("node:sqlite");
const fs = require("node:fs");
const path = require("node:path");

let bd = null;

function inicializar(ruta) {
    const rutaAbsoluta = path.resolve(ruta);
    fs.mkdirSync(path.dirname(rutaAbsoluta), { recursive: true });

    bd = new DatabaseSync(rutaAbsoluta);
    bd.exec(`
        CREATE TABLE IF NOT EXISTS REGISTRY (
            id_estacion TEXT PRIMARY KEY,
            ubicacion   TEXT NOT NULL,
            token_hash  TEXT NOT NULL,
            expira_en   INTEGER NOT NULL,
            fecha_alta  INTEGER NOT NULL
        )
    `);
    return rutaAbsoluta;
}

// Alta de la estación o, si ya existía, renovación de su token.
// Devuelve true si es un alta nueva y false si es una renovación.
function guardar(idEstacion, ubicacion, tokenHash, expiraEn, ahora) {
    const existia = bd
        .prepare("SELECT 1 FROM REGISTRY WHERE id_estacion = ?")
        .get(idEstacion) !== undefined;

    bd.prepare(`
        INSERT INTO REGISTRY (id_estacion, ubicacion, token_hash, expira_en, fecha_alta)
        VALUES (?, ?, ?, ?, ?)
        ON CONFLICT(id_estacion) DO UPDATE SET
            ubicacion  = excluded.ubicacion,
            token_hash = excluded.token_hash,
            expira_en  = excluded.expira_en
    `).run(idEstacion, ubicacion, tokenHash, expiraEn, ahora);

    return !existia;
}

// Devuelve los datos de una estación (incluido el hash del token) o null.
function obtener(idEstacion) {
    const fila = bd.prepare(`
        SELECT id_estacion AS id, ubicacion, token_hash AS tokenHash,
               expira_en AS expira, fecha_alta AS fechaAlta
        FROM REGISTRY WHERE id_estacion = ?
    `).get(idEstacion);

    return fila === undefined ? null : { ...fila };
}

// Devuelve todas las estaciones SIN el hash del token.
function listar() {
    return bd.prepare(`
        SELECT id_estacion AS id, ubicacion, expira_en AS expira, fecha_alta AS fechaAlta
        FROM REGISTRY ORDER BY id_estacion
    `).all().map((fila) => ({ ...fila }));
}

// Borra la estación. Devuelve true si existía.
function borrar(idEstacion) {
    const resultado = bd.prepare("DELETE FROM REGISTRY WHERE id_estacion = ?").run(idEstacion);
    return resultado.changes > 0;
}

module.exports = { inicializar, guardar, obtener, listar, borrar };