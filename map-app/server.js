const express = require('express');
const fetch = require('node-fetch');
const http = require('http');
const path = require('path');

const app = express();
const DEFAULT_PORT = Number(process.env.PORT) || 3000;
const MAX_PORT = DEFAULT_PORT + 10;

app.use(express.static(path.join(__dirname, 'public')));

// Proxy OpenFreeMap glyphs through the app so the style can use a same-origin
// glyph URL in local development and hosted previews.
app.get('/fonts/:fontstack/:range', async (req, res) => {
  const { fontstack, range } = req.params;
  const url = `https://tiles.openfreemap.org/fonts/${encodeURIComponent(fontstack)}/${range}`;
  try {
    const upstream = await fetch(url);
    if (!upstream.ok) return res.sendStatus(upstream.status);
    const buf = await upstream.buffer();
    res.setHeader('Content-Type', 'application/x-protobuf');
    res.setHeader('Cache-Control', 'public, max-age=86400');
    res.send(buf);
  } catch (err) {
    console.error('Glyph proxy error:', err.message);
    res.sendStatus(500);
  }
});

// Proxy the OpenFreeMap style JSON, replacing glyphs with our local proxy.
app.get('/api/map-style', async (req, res) => {
  try {
    const upstream = await fetch('https://tiles.openfreemap.org/styles/bright');
    if (!upstream.ok) return res.sendStatus(upstream.status);
    const style = await upstream.json();
    style.glyphs = '/fonts/{fontstack}/{range}.pbf';
    res.setHeader('Cache-Control', 'public, max-age=3600');
    res.json(style);
  } catch (err) {
    console.error('map-style error:', err.message);
    res.sendStatus(500);
  }
});

const server = http.createServer(app);

function bind(port) {
  function onError(err) {
    server.removeListener('error', onError);
    if (err.code === 'EADDRINUSE' && port < MAX_PORT) {
      console.warn(`Port ${port} is in use, trying ${port + 1}…`);
      bind(port + 1);
    } else {
      console.error('Could not start server:', err.message);
      console.error('Free it with: lsof -ti :3000 | xargs kill -9');
      process.exit(1);
    }
  }

  server.once('error', onError);
  server.listen(port, () => {
    server.removeListener('error', onError);
    console.log(`DB Delay Map running at http://localhost:${port}`);
  });
}

bind(DEFAULT_PORT);
