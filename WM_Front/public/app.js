// Panel de WM_Central: pide los datos a /api (que server.js reenvía a API_Central)
// cada 2 segundos y pinta cada sección.

const INTERVALO = 2000;

async function pedir(ruta, opciones) {
  const r = await fetch('/api' + ruta, opciones);
  const datos = await r.json();
  if (!r.ok) throw new Error(datos.mensaje || `HTTP ${r.status}`);
  return datos;
}

// Crea un elemento con texto. Se usa SIEMPRE textContent (nunca innerHTML con datos de la API):
// la ubicación de una WS la escribe quien la registra y podría contener HTML o <script>.
function el(etiqueta, texto, clase) {
  const e = document.createElement(etiqueta);
  if (texto !== undefined) e.textContent = texto;
  if (clase) e.className = clase;
  return e;
}

// ---------- Iker: estaciones ----------------------------------------------------------
function pintarEstaciones(lista) {
  const cont = document.getElementById('estaciones');
  cont.replaceChildren();
  if (!lista.length) return cont.append(el('p', 'No hay estaciones', 'vacio'));

  for (const ws of lista) {
    const tarjeta = el('div', undefined, 'ws ' + ws.estado);
    tarjeta.append(el('h3', `${ws.id} · ${ws.estado.replace('_', ' ')}`));
    tarjeta.append(el('div', ws.ubicacion, 'ubicacion'));

    const datos = el('div', undefined, 'datos');
    datos.append(el('span', ws.registrada ? 'Registrada' : 'No registrada', 'etiqueta'));
    datos.append(el('span', ws.token_activo ? 'Token activo' : 'Sin token', 'etiqueta'));
    if (ws.estado === 'REGANDO') {
      datos.append(el('div', `Caudal: ${ws.caudal} L/min · Volumen: ${ws.volumen} L`));
      datos.append(el('div', `Operario: ${ws.operario} · ${ws.segundos}/${ws.duracion} s`));
    }
    tarjeta.append(datos);

    const acciones = el('div', undefined, 'acciones');
    acciones.append(boton('Bloquear', ws.id, 'BLOQUEAR'));
    acciones.append(boton('Activar', ws.id, 'ACTIVAR'));
    if (ws.token_activo) acciones.append(boton('Reset claves', ws.id, 'RESET_CLAVES', 'reset'));
    tarjeta.append(acciones);

    cont.append(tarjeta);
  }
}

function boton(texto, wsId, accion, clase) {
  const b = el('button', texto, clase);
  b.addEventListener('click', () => ordenar(wsId, accion));
  return b;
}

async function ordenar(wsId, accion) {
  if (accion === 'RESET_CLAVES' &&
      !confirm(`¿Revocar las claves de ${wsId}? Quedará fuera de servicio hasta que se reautentique.`)) {
    return;
  }
  try {
    const r = await pedir(`/ws/${encodeURIComponent(wsId)}`, {
      method: 'PUT',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ accion }),
    });
    avisar(r.mensaje);
  } catch (e) {
    avisar(`Error: ${e.message}`, true);
  }
  refrescar();
}

// ---------- Iker: operarios -----------------------------------------------------------
function pintarOperarios(lista) {
  const cont = document.getElementById('operarios');
  cont.replaceChildren();
  if (!lista.length) return cont.append(el('li', 'No hay operarios', 'vacio'));
  for (const op of lista) cont.append(el('li', `${op.id} · ${op.nombre}`));
}

// ---------- Àlex: clima, mensajes de WM_W, errores y auditoría ------------------------
// TODO Àlex: pintarClima(datos de /weather), pintarMensajes(...), pintarAuditoria(datos de /audit)
// y añadirlas a la lista TAREAS de abajo.

// ---------- Bucle de refresco ---------------------------------------------------------
const TAREAS = [
  ['/ws', pintarEstaciones],
  ['/operators', pintarOperarios],
  // ['/weather', pintarClima],              // Àlex
  // ['/audit?limite=50', pintarAuditoria],  // Àlex
];

function avisar(texto, error = false) {
  const c = document.getElementById('conexion');
  c.textContent = texto;
  c.className = error ? 'error' : '';
}

async function refrescar() {
  const resultados = await Promise.allSettled(TAREAS.map(([ruta]) => pedir(ruta)));
  let fallos = 0;
  resultados.forEach((res, i) => {
    if (res.status === 'fulfilled') TAREAS[i][1](res.value);
    else fallos++;
  });
  if (fallos === TAREAS.length) avisar('API_Central no disponible', true);
  else avisar(`Actualizado ${new Date().toLocaleTimeString()}`);
}

refrescar();
setInterval(refrescar, INTERVALO);