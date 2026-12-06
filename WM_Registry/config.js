// Es como el config.py de python, freeze hace el objeto inmutable
// port o registry_port los pone railway, usa 4 variables
// r_port, puesto donde escucha, r pai_key, la clave que tiene que enviar
// quien use la api, token ttl tiempo de vida del token y donde se guarda el fichero sqlite
// Lee y valida la configuración del Registry desde las variables de entorno.

function obligatoria(nombre) {
    const valor = process.env[nombre];
    if (valor === undefined || valor.trim() === "") {
        throw new Error(`Falta la variable de entorno obligatoria: ${nombre}`);
    }
    return valor.trim();
}

function entero(nombre) {
    const texto = obligatoria(nombre);
    const numero = Number(texto);
    if (!Number.isInteger(numero)) {
        throw new Error(`La variable ${nombre} debe ser un número entero. Valor recibido: ${texto}`);
    }
    return numero;
}

function puerto(nombre) {
    const numero = entero(nombre);
    if (numero < 1 || numero > 65535) {
        throw new Error(`La variable ${nombre} debe estar entre 1 y 65535. Valor recibido: ${numero}`);
    }
    return numero;
}

// Railway indica en PORT el puerto en el que debe escuchar el servicio;
// En local se usa Registry_port
const config = Object.freeze({
    puerto: puerto(process.env.PORT ? "PORT" : "REGISTRY_PORT"),
    apiKey: obligatoria("REGISTRY_API_KEY"),
    rutaBD: obligatoria("REGISTRY_DB_PATH"),
    tokenTtl: entero("TOKEN_TTL"),
});

module.exports = config;