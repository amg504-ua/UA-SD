// Dirección de API_Central: la crea /config.js (server.js) antes de cargar este fichero
const API = window.API_URL;
const INTERVALO_MS = 3000;   // cada cuánto se refresca el panel
const TIMEOUT_MS = 2500;     // si la API tarda más, se da por no disponible
 
// Error con un "tipo" para que el panel sepa qué mensaje mostrar:
//  - "CAIDA":     la API no responde (contenedor parado, red, timeout)
//  - "SIN_DATOS": la API responde 503 (aún no le ha llegado la foto de la Central)
//  - "HTTP":      cualquier otro código de error (400, 404...)
class ErrorApi extends Error {
    constructor(tipo, mensaje) {
        super(mensaje);
        this.tipo = tipo;
    }
}
 
// Hace un GET a API_Central y devuelve el JSON, o lanza un ErrorApi
async function pedir(ruta) {
    let respuesta;
    try {
        respuesta = await fetch(API + ruta, { signal: AbortSignal.timeout(TIMEOUT_MS) });
    } catch (error) {
        // fetch solo falla así si no hay respuesta: API caída o timeout
        throw new ErrorApi("CAIDA", "API_Central no disponible");
    }
 
    // La API siempre responde JSON, también en los errores: {"error": "..."}
    let datos = null;
    try {
        datos = await respuesta.json();
    } catch (error) {
        datos = null;
    }
 
    if (respuesta.status === 503) {
        throw new ErrorApi("SIN_DATOS", datos?.error ?? "API_Central sin datos de la Central");
    }
    if (!respuesta.ok) {
        throw new ErrorApi("HTTP", datos?.error ?? `Error ${respuesta.status} en ${ruta}`);
    }
    return datos;
}
 
// -------------- Utilidades --------------
function formatearFecha(texto) {
    if (!texto) return "-";
    const fecha = new Date(texto);
    return isNaN(fecha) ? texto : fecha.toLocaleString("es-ES");
}
 
function mostrarConexion(tipo, texto) {
    const caja = document.getElementById("conexion");
    caja.className = `aviso aviso-${tipo}`;
    caja.textContent = texto;
}
 
function valor(resultado) {
    return resultado.status === "fulfilled" ? resultado.value : null;
}
 
async function actualizar() {
    // 1. ¿Responde la API?
    let estado;
    try {
        estado = await pedir("/estado");
    } catch (error) {
        mostrarConexion("error", "API_Central no disponible. Reintentando...");
        pintarComponentes(null, null);
        return;   // las tablas se quedan con los últimos datos que se recibieron
    }
    if (estado.ultima_actualizacion === null) {
        mostrarConexion("info", "API_Central conectada. Esperando datos de WM_Central...");
    } else if (!estado.central_disponible) {
        mostrarConexion("alerta",
            `WM_Central no responde. Datos de las ${formatearFecha(estado.ultima_actualizacion)}`);
    } else {
        mostrarConexion("ok", "Conectado");
    }
    document.getElementById("ultima-actualizacion").textContent =
        formatearFecha(estado.ultima_actualizacion);
 
    // 3. Todas las peticiones a la vez; si una falla, las demás se pintan igual
    const [estaciones, operarios, enCurso, finalizados, interrumpidos,
           alertas, clima, eventos, errores] = await Promise.allSettled([
        pedir("/estaciones"),
        pedir("/operarios"),
        pedir("/riegos"),
        pedir("/riegos?estado=FINALIZADO"),
        pedir("/riegos?estado=INTERRUMPIDO"),
        pedir("/alertas"),
        pedir("/clima"),
        pedir("/auditoria?limite=50"),
        pedir("/auditoria?nivel=ERROR&limite=20"),
    ]);
 
    // 4. Pintar cada parte del panel (estas funciones son el siguiente paso)
    pintarComponentes(estado, valor(clima));
    pintarEstaciones(valor(estaciones), valor(clima), valor(alertas));
    pintarRiegos(valor(enCurso), valor(finalizados), valor(interrumpidos));
    pintarClima(valor(clima), valor(alertas));
    pintarOperarios(valor(operarios));
    pintarErrores(valor(errores));
    pintarEventos(valor(eventos));
}
 
async function ciclo() {
    try {
        await actualizar();
    } catch (error) {
        console.error("[FRONT] Error inesperado al actualizar:", error);
    } finally {
        setTimeout(ciclo, INTERVALO_MS);
    }
}
 
ciclo();
 
// ---------- Tablas ----------
 
// Estado de la WS -> texto que se muestra y clase CSS (color)
const ESTADOS_WS = {
    DISPONIBLE:     { texto: "Disponible",                     clase: "estado-ok" },
    REGANDO:        { texto: "Regando",                        clase: "estado-regando" },
    FUGA:           { texto: "Fuga",                           clase: "estado-error" },
    AVERIADA:       { texto: "Averiada",                       clase: "estado-error" },
    ERROR_CIFRADO:  { texto: "Error de cifrado",               clase: "estado-error" },
    OUT_OF_SERVICE: { texto: "Fuera de servicio",              clase: "estado-fuera" },
    ALERTA_CLIMA:   { texto: "Fuera de servicio (clima)",      clase: "estado-fuera" },
    SIN_CLAVE:      { texto: "Fuera de servicio (sin clave)",  clase: "estado-fuera" },
    DESCONECTADA:   { texto: "Desconectada",                   clase: "estado-desconectada" },
};
 
// Crea una celda <td>. Se usa textContent y no innerHTML: si un dato trae
// etiquetas HTML (p. ej. una ubicación maliciosa), se muestran como texto
function celda(texto, clase) {
    const td = document.createElement("td");
    td.textContent = texto ?? "-";
    if (clase) {
        const etiqueta = document.createElement("span");
        etiqueta.className = `etiqueta ${clase}`;
        etiqueta.textContent = td.textContent;
        td.textContent = "";
        td.appendChild(etiqueta);
    }
    return td;
}
 
// Sustituye las filas de un <tbody>. Si no hay datos, una fila con un mensaje
function rellenarTabla(idTbody, filas, columnas, mensajeVacio) {
    const tbody = document.getElementById(idTbody);
    tbody.replaceChildren(...filas);
    if (filas.length === 0) {
        const tr = document.createElement("tr");
        const td = celda(mensajeVacio);
        td.colSpan = columnas;
        td.className = "vacio";
        tr.appendChild(td);
        tbody.appendChild(tr);
    }
}
 
// true -> "Sí", false -> "No", null (Registry caído) -> "?"
function siNo(valor) {
    return valor === null || valor === undefined ? "?" : (valor ? "Sí" : "No");
}
 
function numero(valor) {
    return typeof valor === "number" ? valor.toFixed(2) : "-";
}
 
// ---------- Estaciones y resumen ----------
 
function pintarEstaciones(datos, clima, alertas) {
    if (datos === null) return;   // la petición falló: se dejan los últimos datos
 
    // Aviso si el Registry no responde (registro y token se ven como "?")
    document.getElementById("aviso-registry")
        .classList.toggle("oculto", datos.registry_disponible);
 
    // Clima por estación, para la columna "Clima"
    const climaPorEstacion = {};
    for (const c of clima?.ciudades ?? []) {
        climaPorEstacion[c.id_estacion] = c;
    }
 
    const filas = datos.estaciones.map((ws) => {
        const estado = ESTADOS_WS[ws.estado] ?? { texto: ws.estado, clase: "estado-desconectada" };
        const c = climaPorEstacion[ws.id_estacion];
        const textoClima = c ? `${c.ciudad} · ${c.temperatura} ºC (${c.descripcion})` : "-";
 
        // Sin registro no hay token (no es lo mismo que un token caducado)
        let token = "?";
        if (ws.registrada === false) token = "Sin token";
        else if (ws.token_vigente === true) token = "Vigente";
        else if (ws.token_vigente === false) token = "Caducado";
 
        const tr = document.createElement("tr");
        tr.append(
            celda(ws.id_estacion),
            celda(ws.ubicacion),
            celda(estado.texto, estado.clase),
            celda(siNo(ws.registrada), ws.registrada ? "estado-ok" : "estado-fuera"),
            celda(ws.clave ? "Asignada" : "Sin clave", ws.clave ? "estado-ok" : "estado-fuera"),
            celda(token, ws.token_vigente ? "estado-ok" : "estado-fuera"),
            celda(formatearFecha(ws.token_expira)),
            celda(ws.operario),
            celda(numero(ws.caudal)),
            celda(numero(ws.volumen)),
            celda(ws.ip),
            celda(textoClima),
            celda(ws.alerta_activa ? "Sí" : "No", ws.alerta_activa ? "estado-fuera" : null),
        );
        return tr;
    });
    rellenarTabla("tabla-estaciones", filas, 13, "No hay estaciones");
 
    pintarResumen(datos.estaciones, alertas);
}
 
function pintarResumen(estaciones, alertas) {
    const contar = (...estados) => estaciones.filter((ws) => estados.includes(ws.estado)).length;
    document.getElementById("num-disponibles").textContent = contar("DISPONIBLE");
    document.getElementById("num-regando").textContent = contar("REGANDO");
    document.getElementById("num-error").textContent = contar("FUGA", "AVERIADA", "ERROR_CIFRADO");
    document.getElementById("num-fuera").textContent = contar("OUT_OF_SERVICE", "ALERTA_CLIMA", "SIN_CLAVE");
    document.getElementById("num-desconectadas").textContent = contar("DESCONECTADA");
    document.getElementById("num-alertas").textContent = alertas ? alertas.alertas.length : "-";
}
 
// ---------- Componentes ----------
 
// Pinta un componente: true = disponible, false = caído, null = desconocido
function pintarComponente(id, nombre, disponible) {
    const li = document.getElementById(id);
    if (disponible === null || disponible === undefined) {
        li.textContent = `${nombre}: desconocido`;
        li.className = "comp-desconocido";
    } else {
        li.textContent = `${nombre}: ${disponible ? "disponible" : "no disponible"}`;
        li.className = disponible ? "comp-ok" : "comp-error";
    }
}
 
function pintarComponentes(estado, clima) {
    // estado === null -> la API no responde: del resto no sabemos nada
    pintarComponente("comp-api", "API_Central", estado !== null);
    pintarComponente("comp-central", "WM_Central", estado?.central_disponible);
    pintarComponente("comp-registry", "WM_Registry", estado?.registry_disponible);
    pintarComponente("comp-wmw", "WM_W", clima?.wmw_disponible);
    // si WM_W no informa, no sabemos si OpenWeather responde
    pintarComponente("comp-openweather", "OpenWeather",
        clima?.wmw_disponible ? clima.openweather_disponible : null);
}
 
// ---------- Riegos ----------
 
function filaRiego(r, conCaudal) {
    const tr = document.createElement("tr");
    tr.append(celda(r.id_peticion), celda(r.id_operario), celda(r.id_estacion), celda(r.tiempo_riego));
    if (conCaudal) tr.append(celda(numero(r.caudal)));
    tr.append(
        celda(numero(r.volumen_acumulado)),
        celda(r.estado, r.estado === "INTERRUMPIDO" ? "estado-error" : (r.estado === "EN_CURSO" ? "estado-regando" : "estado-ok")),
    );
    return tr;
}
 
function pintarRiegos(enCurso, finalizados, interrumpidos) {
    if (enCurso !== null) {
        rellenarTabla("tabla-riegos", enCurso.riegos.map((r) => filaRiego(r, true)), 7, "No hay riegos en curso");
    }
    if (finalizados !== null && interrumpidos !== null) {
        const historico = [...finalizados.riegos, ...interrumpidos.riegos]
            .sort((a, b) => b.id_peticion.localeCompare(a.id_peticion))
            .slice(0, 20);
        rellenarTabla("tabla-historico", historico.map((r) => filaRiego(r, false)), 6, "Sin histórico de riegos");
    }
}
 
// ---------- Clima y alertas ----------
 
function pintarClima(clima, alertas) {
    const caja = document.getElementById("estado-clima");
    if (clima === null) {
        caja.className = "aviso aviso-info";
        caja.textContent = "Sin datos de clima";
    } else if (!clima.wmw_disponible) {
        caja.className = "aviso aviso-error";
        caja.textContent = "WM_W no disponible. Se muestran los últimos datos recibidos.";
    } else if (!clima.openweather_disponible) {
        caja.className = "aviso aviso-error";
        caja.textContent = "Imposible acceder al clima. Conexión con OpenWeather no disponible."
            + (clima.error ? ` (${clima.error})` : "");
    } else {
        caja.className = "aviso aviso-ok";
        caja.textContent = `WM_W y OpenWeather disponibles. Última consulta: ${formatearFecha(clima.ultima_actualizacion)}`;
    }
 
    if (clima !== null) {
        const filas = clima.ciudades.map((c) => {
            const tr = document.createElement("tr");
            const frio = typeof c.temperatura === "number" && c.temperatura < 0;
            tr.append(
                celda(c.id_estacion),
                celda(c.ciudad),
                celda(c.temperatura, frio ? "estado-error" : null),
                celda(c.descripcion),
                celda(c.llueve ? "Sí" : "No", c.llueve ? "estado-fuera" : null),
            );
            return tr;
        });
        rellenarTabla("tabla-clima", filas, 5, "WM_W no ha enviado ciudades");
    }
 
    if (alertas !== null) {
        const filas = alertas.alertas.map((a) => {
            const tr = document.createElement("tr");
            tr.append(
                celda(a.id_estacion),
                celda(a.ciudad),
                celda(a.motivo, "estado-fuera"),
                celda(a.temperatura),
                celda(formatearFecha(a.fecha)),
            );
            return tr;
        });
        rellenarTabla("tabla-alertas", filas, 5, "No hay alertas activas");
    }
}
 
// ---------- Operarios ----------
 
function pintarOperarios(datos) {
    if (datos === null) return;
    const filas = datos.operarios.map((o) => {
        const tr = document.createElement("tr");
        tr.append(celda(o.id_operario), celda(o.ip), celda(formatearFecha(o.ultima_actividad)));
        return tr;
    });
    rellenarTabla("tabla-operarios", filas, 3, "No hay operarios conectados");
}
 
// ---------- Auditoría ----------
 
const CLASE_NIVEL = { INFO: "estado-ok", AVISO: "estado-fuera", ERROR: "estado-error" };
 
function pintarErrores(datos) {
    if (datos === null) return;
    const filas = datos.eventos.map((e) => {
        const tr = document.createElement("tr");
        tr.append(celda(formatearFecha(e.fecha)), celda(e.accion, "estado-error"),
                  celda(e.origen), celda(e.ip), celda(e.descripcion));
        return tr;
    });
    rellenarTabla("tabla-errores", filas, 5, "Sin errores");
}
 
// Se guardan los últimos eventos para poder filtrar sin esperar al siguiente ciclo
let ultimosEventos = [];
 
function pintarEventos(datos) {
    if (datos !== null) ultimosEventos = datos.eventos;
    const nivel = document.getElementById("filtro-nivel").value;
    const filas = ultimosEventos
        .filter((e) => nivel === "" || e.nivel === nivel)
        .map((e) => {
            const tr = document.createElement("tr");
            tr.append(celda(formatearFecha(e.fecha)), celda(e.nivel, CLASE_NIVEL[e.nivel]),
                      celda(e.accion), celda(e.origen), celda(e.ip), celda(e.descripcion));
            return tr;
        });
    rellenarTabla("tabla-eventos", filas, 6, "Sin eventos");
}
 
// Al cambiar el filtro se repinta al momento con los eventos guardados
document.getElementById("filtro-nivel").addEventListener("change", () => pintarEventos(null));
 