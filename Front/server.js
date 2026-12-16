const express = require("express");
const path = require("node:path");

function obligatoria(nombre){
    const valor = process.env[nombre];
    if(valor === undefined || valor.trim() === ""){
        throw new Error(`Falta la variable de entorno obligatoria: ${nombre}`);
    }
    return valor.trim();
}

function leerPuerto(){
    const nombre = process.env.PORT ? "PORT" : "FRONT_PORT";
    const texto = obligatoria(nombre);
    const numero = Number(texto);
    if(!Number.isInteger(numero) || numero < 1 || numero > 65535){
        throw new Error(`La variable ${nombre} debe ser un entero entre 1 y 65535. Valor recibido: ${texto}`);
    }
    return numero;
}

let puerto;
let apiUrl;
try{
    puerto = leerPuerto();

    apiUrl = obligatoria("API_URL").replace(/\/+$/, "");
} 
catch(error){
    console.error(`[FRONT][ERROR] Configuración Incorrecta: ${error.message}`);
    process.exit(1);
}

const app = express();

app.get("/config.js", (req, res) =>{
    res.type("application/javascript");
    res.set("Cache-Control","no-store");
    res.send(`window.API_URL = ${JSON.stringify(apiUrl)};`);
});

app.use(express.static(path.join(__dirname, "public")));

app.listen(puerto, () => {
    console.log(`[FRONT] Escuchando en el puerto ${puerto}`);
    console.log(`[FRONT] API_Central: ${apiUrl}`);
});

function cerrar(){
    console.log("[FRONT] Cerrando el Front...");
    process.exit(0);
}
process.on("SIGINT", cerrar);
process.on("SIGTERM", cerrar);