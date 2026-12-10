// WM_Front: panel web de WM_Central.
// Sirve la página (carpeta public/) y hace de intermediario con API_Central:
// el navegador pide /api/..., este servidor añade la X-API-Key y reenvía.
// Así la API_KEY nunca llega al navegador.

const express = require('express');
const path = require('path');

const PUERTO = Number(process.env.PORT || process.env.PUERTO || 3000);
const API_CENTRAL = (process.env.API_CENTRAL_URL || 'http://localhost:8080').replace(/\/$/, '');
const API_KEY = process.env.API_KEY || '';

// Qué puede pedir el navegador a través del Front. Todo lo demás se rechaza.
//  - GET de cualquier entidad (para pintar el panel).
//  - POST /ws, /operators, /irrigations (altas y riego desde Central, funcionalidad R1).
//  - PUT /ws/{id}: bloquear, activar y reset de claves (incluye * para todas).
// PUT/DELETE /weather NO: eso es solo de WM_W, que llama a la API directamente.
const ENTIDADES = /^\/(ws|operators|irrigations|weather|audit|system)(\/[^/]+)?$/;
function permitido(metodo, ruta) {
  if (metodo === 'GET') return ENTIDADES.test(ruta);
  if (metodo === 'POST') return /^\/(ws|operators|irrigations)$/.test(ruta);
  if (metodo === 'PUT') return /^\/ws\/[^/]+$/.test(ruta);
  return false;
}

const app = express();
app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

app.use('/api', async (req, res) => {
  if (!permitido(req.method, req.path)) {
    return res.status(403).json({ ok: false, mensaje: 'Operación no permitida desde el panel' });
  }
  const url = API_CENTRAL + req.originalUrl.slice('/api'.length);   // conserva ?limite=...
  const opciones = {
    method: req.method,
    headers: { 'X-API-Key': API_KEY },
    signal: AbortSignal.timeout(5000),
  };
  if (req.method !== 'GET') {
    opciones.headers['Content-Type'] = 'application/json';
    opciones.body = JSON.stringify(req.body ?? {});
  }
  try {
    const respuesta = await fetch(url, opciones);
    res.status(respuesta.status).type('application/json').send(await respuesta.text());
  } catch (e) {
    res.status(502).json({ ok: false, mensaje: `API_Central no disponible (${e.message})` });
  }
});

app.listen(PUERTO, () => {
  console.log(`[FRONT] Panel en http://0.0.0.0:${PUERTO} -> API_Central ${API_CENTRAL}`);
});