// Panel de WM_Central: pide los datos a /api (que server.js reenvía a API_Central)
// cada 2 segundos y pinta cada sección.

const INTERVALO = 2000;
const ESTADOS_RESUMEN = [
  ['DISPONIBLE', 'Available'],
  ['REGANDO', 'Watering'],
  ['FUGA', 'Leak'],
  ['FUERA_SERVICIO', 'Out of Service'],
  ['DESCONECTADA', 'Disconnected'],
];

let ultimasEstaciones = [];
let ultimoSistema = null;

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
  if (texto !== undefined && texto !== null) e.textContent = texto;
  if (clase) e.className = clase;
  return e;
}

// ---------- Iker + R1: estaciones y órdenes -------------------------------------------
function pintarResumenEstados(lista) {
  const cont = document.getElementById('resumen-estados');
  cont.replaceChildren();
  const cuenta = {};
  for (const ws of lista) cuenta[ws.estado] = (cuenta[ws.estado] || 0) + 1;
  for (const [clave, etiqueta] of ESTADOS_RESUMEN) {
    cont.append(el('span', `${etiqueta}: ${cuenta[clave] || 0}`, clave));
  }
}

function actualizarSelectorDestino(lista) {
  const sel = document.getElementById('destino');
  const previo = sel.value || '*';
  const opciones = [new Option('Todas las estaciones (*)', '*')];
  for (const ws of lista) opciones.push(new Option(ws.id, ws.id));
  sel.replaceChildren(...opciones);
  sel.value = [...sel.options].some(o => o.value === previo) ? previo : '*';
}

function pintarEstaciones(lista) {
  ultimasEstaciones = lista;
  pintarResumenEstados(lista);
  actualizarSelectorDestino(lista);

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
    if (ws.alerta_clima) {
      datos.append(el('span', `Alerta: ${ws.alerta_clima}`, 'etiqueta etiqueta-alerta'));
    }
    if (ws.ciudad || ws.temperatura !== null) {
      const tempTxt = ws.temperatura !== null && ws.temperatura !== undefined ? ` · ${ws.temperatura} °C` : '';
      datos.append(el('div', `Clima: ${ws.ciudad || ws.ubicacion}${tempTxt}`));
    }
    if (ws.estado === 'REGANDO') {
      datos.append(el('div', `Caudal: ${ws.caudal} L/min · Volumen: ${ws.volumen} L`));
      datos.append(el('div', `Operario: ${ws.operario} · ${ws.segundos}/${ws.duracion} s`));
    }
    tarjeta.append(datos);

    if (ws.error_comunicacion) {
      tarjeta.append(el('div', ws.error_comunicacion, 'alerta-tarjeta'));
    }

    const acciones = el('div', undefined, 'acciones');
    acciones.append(boton('Regar', () => regarEstacion(ws.id), 'btn-regar'));
    acciones.append(boton('Bloquear', () => ordenar(ws.id, 'BLOQUEAR')));
    acciones.append(boton('Activar', () => ordenar(ws.id, 'ACTIVAR')));
    if (ws.token_activo) {
      acciones.append(boton('Reset claves', () => ordenar(ws.id, 'RESET_CLAVES'), 'reset'));
    }
    tarjeta.append(acciones);

    cont.append(tarjeta);
  }
}

function boton(texto, onClick, clase) {
  const b = el('button', texto, clase);
  b.type = 'button';
  b.addEventListener('click', onClick);
  return b;
}

function mostrarAvisoOrden(texto, error = false) {
  const a = document.getElementById('aviso-orden');
  a.textContent = texto;
  a.className = error ? 'aviso-orden error' : 'aviso-orden';
}

async function regarEstacion(wsId) {
  const duracion = Number(document.getElementById('duracion').value) || 10;
  try {
    const r = await pedir('/irrigations', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ ws_id: wsId, duracion }),
    });
    mostrarAvisoOrden(r.mensaje);
  } catch (e) {
    mostrarAvisoOrden(`Error: ${e.message}`, true);
  }
  refrescar();
}

async function ordenar(wsId, accion) {
  if (accion === 'RESET_CLAVES' &&
      !confirm(`¿Revocar las claves de ${wsId}? Quedará fuera de servicio hasta que se reautentique.`)) {
    return;
  }
  try {
    const rutaWs = wsId === '*' ? '*' : encodeURIComponent(wsId);
    const r = await pedir(`/ws/${rutaWs}`, {
      method: 'PUT',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ accion }),
    });
    mostrarAvisoOrden(r.mensaje);
  } catch (e) {
    mostrarAvisoOrden(`Error: ${e.message}`, true);
  }
  refrescar();
}

// ---------- Iker + R1: operarios y altas ----------------------------------------------
function pintarOperarios(lista) {
  const cont = document.getElementById('operarios');
  cont.replaceChildren();
  if (!lista.length) return cont.append(el('li', 'No hay operarios', 'vacio'));
  for (const op of lista) cont.append(el('li', `${op.id} · ${op.nombre}`));
}

function pintarRiegos(datos) {
  const cont = document.getElementById('riegos');
  cont.replaceChildren();
  const enCurso = datos.en_curso || [];
  const historico = datos.historico || [];
  if (enCurso.length) {
    cont.append(el('div', `En curso ahora: ${enCurso.map(w => `${w.id} (${w.operario})`).join(', ')}`, 'banner-aviso'));
  }
  if (!historico.length) {
    return cont.append(el('p', 'No hay riegos registrados todavía', 'vacio'));
  }
  const wrap = el('div', undefined, 'tabla-wrap');
  const tabla = el('table');
  const thead = el('thead');
  const trh = el('tr');
  for (const h of ['Fin', 'WS', 'Operario', 's', 'L', 'Motivo']) trh.append(el('th', h));
  thead.append(trh);
  tabla.append(thead);

  const tbody = el('tbody');
  for (const r of historico) {
    const tr = el('tr');
    const hora = (r.fin || '').length >= 19 ? r.fin.slice(11) : (r.fin || '');
    tr.append(el('td', hora));
    tr.append(el('td', r.ws_id));
    tr.append(el('td', r.operator_id));
    tr.append(el('td', String(r.segundos)));
    tr.append(el('td', String(r.volumen_l)));
    tr.append(el('td', r.motivo));
    tbody.append(tr);
  }
  tabla.append(tbody);
  wrap.append(tabla);
  cont.append(wrap);
}

// ---------- Àlex: clima, mensajes de WM_W, errores y auditoría ------------------------
function pintarClima(lista) {
  const cont = document.getElementById('clima');
  cont.replaceChildren();

  if (ultimoSistema && ultimoSistema.error_clima) {
    cont.append(el('div', ultimoSistema.error_clima, 'banner-error'));
  }

  if (!lista.length) {
    return cont.append(el('p', 'No hay datos meteorológicos', 'vacio'));
  }

  const wrap = el('div', undefined, 'tabla-wrap');
  const tabla = el('table');
  const thead = el('thead');
  const trh = el('tr');
  for (const h of ['WS', 'Ciudad', 'Temp', 'Clima / Alerta', 'Estado WS']) trh.append(el('th', h));
  thead.append(trh);
  tabla.append(thead);

  const tbody = el('tbody');
  for (const c of lista) {
    const tr = el('tr');
    tr.append(el('td', c.ws_id));
    tr.append(el('td', c.ciudad || '—'));
    tr.append(el('td', c.temperatura !== null && c.temperatura !== undefined ? `${c.temperatura} °C` : '—'));

    const tdAlerta = el('td');
    if (c.alerta_clima) {
      tdAlerta.append(el('span', c.alerta_clima, 'badge badge-alerta'));
    } else if (c.temperatura !== null && c.temperatura !== undefined) {
      tdAlerta.append(el('span', 'OK', 'badge badge-ok'));
    } else {
      tdAlerta.append(el('span', 'Sin datos', 'vacio'));
    }
    tr.append(tdAlerta);
    tr.append(el('td', (c.estado_ws || '').replace('_', ' ')));
    tbody.append(tr);
  }
  tabla.append(tbody);
  wrap.append(tabla);
  cont.append(wrap);
}

function pintarMensajes(sys) {
  ultimoSistema = sys;
  const infoSys = document.getElementById('info-sistema');
  infoSys.textContent = `Sockets :${sys.puerto_sockets} · Kafka ${sys.kafka}`;

  const cont = document.getElementById('mensajes');
  cont.replaceChildren();

  // 1. Errores activos visibles (guía de corrección)
  if (sys.error_clima) {
    cont.append(el('div', sys.error_clima, 'banner-error'));
  }
  for (const ws of ultimasEstaciones) {
    if (ws.error_comunicacion) {
      cont.append(el('div', ws.error_comunicacion, 'banner-error'));
    }
    if (ws.estado === 'FUERA_SERVICIO') {
      let motivo = ws.alerta_clima ? ` (alerta ${ws.alerta_clima})` : '';
      if (ws.claves_revocadas) motivo = ' (claves revocadas: reautenticar desde su Monitor)';
      cont.append(el('div', `${ws.id} no disponible. WS fuera de servicio.${motivo}`, 'banner-aviso'));
    } else if (ws.estado === 'DESCONECTADA') {
      cont.append(el('div', `Imposible conectar con ${ws.id}. WS desconectada.`, 'banner-aviso'));
    } else if (ws.estado === 'FUGA') {
      cont.append(el('div', `Avería / fuga detectada en ${ws.id}.`, 'banner-error'));
    }
  }

  // 2. Mensajes recientes de WM_W
  const mensajesClima = sys.mensajes_clima || [];
  if (mensajesClima.length) {
    const lista = el('ul', undefined, 'lista');
    for (const m of [...mensajesClima].reverse().slice(0, 8)) {
      const li = el('li');
      const clase = m.tipo === 'ERROR' || m.tipo === 'ALERTA' ? 'badge-alerta' : (m.tipo === 'OK' ? 'badge-ok' : 'badge-info');
      li.append(el('span', m.tipo, `badge ${clase}`));
      li.append(document.createTextNode(` [${m.ts}] ${m.texto}`));
      lista.append(li);
    }
    cont.append(lista);
  }

  // 3. Consola reciente de CENTRAL
  const logs = sys.logs || [];
  const pre = el('pre', logs.join('\n') || 'Sin logs todavía', 'logs-consola');
  cont.append(pre);
  pre.scrollTop = pre.scrollHeight;
}

function pintarAuditoria(eventos) {
  const cont = document.getElementById('auditoria');
  cont.replaceChildren();
  if (!eventos.length) {
    return cont.append(el('p', 'No hay eventos de auditoría para este criterio', 'vacio'));
  }

  const wrap = el('div', undefined, 'tabla-wrap');
  const tabla = el('table');
  const thead = el('thead');
  const trh = el('tr');
  for (const h of ['Fecha y hora', 'Actor', 'IP', 'Acción', 'Descripción']) trh.append(el('th', h));
  thead.append(trh);
  tabla.append(thead);

  const tbody = el('tbody');
  for (const ev of [...eventos].reverse()) {
    const tr = el('tr');
    tr.append(el('td', ev.ts || ''));
    tr.append(el('td', ev.actor || ''));
    tr.append(el('td', ev.ip || ''));

    const tdAcc = el('td');
    const esError = ['AUTH_KO', 'ERROR', 'FUGA', 'CLAVES_RESET', 'BLOQUEO', 'ALERTA_CLIMA'].includes(ev.accion);
    const esOk = ['AUTH_OK', 'REGISTRO', 'FUGA_RESUELTA', 'ALERTA_CANCELADA', 'RIEGO_FINALIZADO'].includes(ev.accion);
    const clase = esError ? 'badge-alerta' : (esOk ? 'badge-ok' : 'badge-info');
    tdAcc.append(el('span', ev.accion || '', `badge ${clase}`));
    tr.append(tdAcc);

    tr.append(el('td', ev.descripcion || ''));
    tbody.append(tr);
  }
  tabla.append(tbody);
  wrap.append(tabla);
  cont.append(wrap);
}

function rutaAuditoria() {
  const fecha = document.getElementById('audit-fecha').value;
  return fecha ? `/audit/${encodeURIComponent(fecha)}` : '/audit?limite=50';
}

// ---------- Eventos de formularios y botones globales ---------------------------------
document.getElementById('btn-regar').addEventListener('click', () => {
  regarEstacion(document.getElementById('destino').value);
});
document.getElementById('btn-bloquear').addEventListener('click', () => {
  ordenar(document.getElementById('destino').value, 'BLOQUEAR');
});
document.getElementById('btn-activar').addEventListener('click', () => {
  ordenar(document.getElementById('destino').value, 'ACTIVAR');
});

document.getElementById('form-operario').addEventListener('submit', async (ev) => {
  ev.preventDefault();
  const idInput = document.getElementById('op-id');
  const nombreInput = document.getElementById('op-nombre');
  try {
    const r = await pedir('/operators', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ id: idInput.value.trim(), nombre: nombreInput.value.trim() }),
    });
    idInput.value = '';
    nombreInput.value = '';
    mostrarAvisoOrden(r.mensaje);
  } catch (e) {
    mostrarAvisoOrden(`Error: ${e.message}`, true);
  }
  refrescar();
});

document.getElementById('form-estacion').addEventListener('submit', async (ev) => {
  ev.preventDefault();
  const idInput = document.getElementById('ws-id');
  const ubiInput = document.getElementById('ws-ubi');
  try {
    const r = await pedir('/ws', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ id: idInput.value.trim(), ubicacion: ubiInput.value.trim() }),
    });
    idInput.value = '';
    ubiInput.value = '';
    mostrarAvisoOrden(r.mensaje);
  } catch (e) {
    mostrarAvisoOrden(`Error: ${e.message}`, true);
  }
  refrescar();
});

document.getElementById('audit-fecha').addEventListener('change', refrescar);
document.getElementById('btn-audit-hoy').addEventListener('click', () => {
  document.getElementById('audit-fecha').value = '';
  refrescar();
});

// ---------- Bucle de refresco ---------------------------------------------------------
function avisar(texto, error = false) {
  const c = document.getElementById('conexion');
  c.textContent = texto;
  c.className = error ? 'error' : '';
}

async function refrescar() {
  const tareas = [
    ['/ws', pintarEstaciones],
    ['/system', pintarMensajes],
    ['/operators', pintarOperarios],
    ['/irrigations?limite=10', pintarRiegos],
    ['/weather', pintarClima],
    [rutaAuditoria(), pintarAuditoria],
  ];
  const resultados = await Promise.allSettled(tareas.map(([ruta]) => pedir(ruta)));
  let fallos = 0;
  resultados.forEach((res, i) => {
    if (res.status === 'fulfilled') tareas[i][1](res.value);
    else fallos++;
  });
  if (fallos === tareas.length) avisar('API_Central no disponible', true);
  else avisar(`Actualizado ${new Date().toLocaleTimeString()}`);
}

refrescar();
setInterval(refrescar, INTERVALO);
