// backend/server.js
// Enhanced: Yahoo quoteSummary + HTML page JSON fallback for stocks.
// Save as ~/live-price-reader/backend/server.js and run: node server.js

const express = require('express');
const http = require('http');
const WebSocket = require('ws');
const fetch = require('node-fetch');
const bodyParser = require('body-parser');
const Database = require('better-sqlite3');

const DB_PATH = process.env.DB_PATH || './data.sqlite';
const PORT = process.env.PORT || 3000;

const db = new Database(DB_PATH);
db.exec(`
CREATE TABLE IF NOT EXISTS events (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  session_id TEXT,
  event_type TEXT,
  market_type TEXT,
  symbol TEXT,
  meta TEXT,
  ts INTEGER
);
`);

const lastPriceCache = new Map();

const DEFAULT_HEADERS = {
  'User-Agent': 'Mozilla/5.0 (compatible; LivePriceReader/1.0; +https://example.com)',
  'Accept': 'application/json, text/plain, */*'
};

function send(ws, msg) {
  if (ws && ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(msg));
}

function pickYahooPrice(q) {
  const candidates = [
    q && q.regularMarketPrice,
    q && q.postMarketPrice,
    q && q.preMarketPrice,
    q && q.ask,
    q && q.bid,
    q && q.regularMarketPreviousClose,
    q && q.regularMarketOpen
  ];
  for (const v of candidates) if (v !== undefined && v !== null) return v;
  return null;
}
function yahooMarketState(q) {
  if (!q) return 'UNKNOWN';
  if (q.marketState) return q.marketState;
  if (q.postMarketPrice) return 'POST';
  if (q.preMarketPrice) return 'PRE';
  return 'CLOSED';
}

const app = express();
app.use(bodyParser.json());
app.use(express.static('../frontend'));

app.post('/api/log', (req, res) => {
  try {
    const { session_id, event_type, market_type, symbol, meta, ts } = req.body || {};
    const timestamp = ts ? Math.floor(Number(ts) / 1000) : Math.floor(Date.now() / 1000);
    db.prepare('INSERT INTO events (session_id, event_type, market_type, symbol, meta, ts) VALUES (?, ?, ?, ?, ?, ?)')
      .run(session_id || null, event_type || null, market_type || null, symbol || null, meta ? JSON.stringify(meta) : null, timestamp);
    return res.json({ ok: true });
  } catch (e) {
    console.error('log error', e);
    return res.status(500).json({ error: 'log failed' });
  }
});

app.get('/api/events-recent', (req, res) => {
  try {
    const rows = db.prepare('SELECT id, session_id, event_type, market_type, symbol, meta, ts FROM events ORDER BY ts DESC LIMIT 200').all();
    return res.json({ events: rows });
  } catch (e) {
    console.error('events fetch error', e);
    return res.status(500).json({ error: 'failed' });
  }
});

app.get('/api/last-price', (req, res) => {
  const symbol = (req.query.symbol || '').toString().trim().toUpperCase();
  if (!symbol) return res.status(400).json({ error: 'missing symbol' });
  const entry = lastPriceCache.get(symbol);
  if (!entry) return res.json({ symbol, found: false });
  return res.json({ symbol: entry.symbol, price: entry.priceRaw !== undefined ? entry.priceRaw : entry.price, marketState: entry.marketState, ts: entry.ts, status: entry.status || 'CACHED', found: true });
});

const server = http.createServer(app);
const wss = new WebSocket.Server({ server });
const clients = new Map();

wss.on('connection', (ws) => {
  ws.id = Math.random().toString(36).slice(2, 9);
  clients.set(ws.id, { ws, subs: [] });
  console.log('client connected', ws.id);

  ws.on('message', async (raw) => {
    try {
      const msg = JSON.parse(raw);
      const entry = clients.get(ws.id);
      if (!entry) return;

      if (msg.type === 'subscribe') {
        const sym = (msg.symbol || '').toString().trim();
        if (!sym) { send(ws, { type: 'error', error: 'Invalid symbol' }); return; }
        if (!entry.subs.find(s => s.type === msg.marketType && s.symbol === sym)) {
          entry.subs.push({ type: msg.marketType, symbol: sym });
        }
        send(ws, { type: 'subscribed', symbol: sym });
        console.log('client', ws.id, 'subscribed', msg.marketType, sym);

        try { await fetchAndSendSingle(ws, msg.marketType, sym); } catch (e) { console.error('immediate fetch error', e); }
      } else if (msg.type === 'unsubscribe') {
        entry.subs = [];
        send(ws, { type: 'unsubscribed' });
        console.log('client', ws.id, 'unsubscribed');
      }
    } catch (e) {
      console.error('ws message parse error', e);
    }
  });

  ws.on('close', () => {
    clients.delete(ws.id);
    console.log('client disconnected', ws.id);
  });
});

// Helper: try Yahoo quote endpoint
async function tryYahooQuote(s) {
  const url = `https://query1.finance.yahoo.com/v7/finance/quote?symbols=${encodeURIComponent(s)}`;
  const r = await fetch(url, { headers: DEFAULT_HEADERS, timeout: 8000 });
  const j = await r.json();
  const q = j && j.quoteResponse && j.quoteResponse.result && j.quoteResponse.result[0];
  return { raw: j, quote: q };
}

// Helper: try Yahoo quoteSummary v10 (modules=price)
async function tryYahooQuoteSummary(s) {
  const url = `https://query2.finance.yahoo.com/v10/finance/quoteSummary/${encodeURIComponent(s)}?modules=price`;
  const r = await fetch(url, { headers: DEFAULT_HEADERS, timeout: 8000 });
  const j = await r.json();
  const price = j && j.quoteSummary && j.quoteSummary.result && j.quoteSummary.result[0] && j.quoteSummary.result[0].price;
  return { raw: j, price };
}

// Helper: fetch Yahoo finance page and extract root.App.main JSON
async function tryYahooPageExtract(s) {
  const url = `https://finance.yahoo.com/quote/${encodeURIComponent(s)}`;
  const r = await fetch(url, { headers: DEFAULT_HEADERS, timeout: 10000 });
  const text = await r.text();
  const marker = 'root.App.main';
  const idx = text.indexOf(marker);
  if (idx === -1) return { found: false };
  const start = text.indexOf('=', idx);
  if (start === -1) return { found: false };
  const sub = text.slice(start + 1);
  let open = sub.indexOf('{');
  if (open === -1) return { found: false };
  let i = open;
  let depth = 0;
  for (; i < sub.length; i++) {
    if (sub[i] === '{') depth++;
    else if (sub[i] === '}') {
      depth--;
      if (depth === 0) {
        const jsonText = sub.slice(open, i + 1);
        try {
          const parsed = JSON.parse(jsonText);
          return { found: true, parsed };
        } catch (e) {
          return { found: false };
        }
      }
    }
  }
  return { found: false };
}

async function fetchAndSendSingle(ws, marketType, symbol) {
  const sub = { type: marketType, symbol };
  try {
    if (sub.type === 'stock') {
      const raw = (sub.symbol || '').trim();
      const rawUpper = raw.toUpperCase();
      const trySymbols = rawUpper.includes('.') ? [rawUpper] : [rawUpper + '.NS', rawUpper];

      for (const s of trySymbols) {
        // 1) try quote endpoint
        try {
          const { raw: qRaw, quote: q } = await tryYahooQuote(s);
          if (q) {
            const priceVal = pickYahooPrice(q);
            const marketState = yahooMarketState(q);
            const tsSec = q.regularMarketTime || q.postMarketTime || q.preMarketTime || q.regularMarketPreviousCloseTime || Math.floor(Date.now() / 1000);
            const ts = Number(tsSec) * 1000;
            if (priceVal !== null) {
              const key = s.toUpperCase();
              const priceRaw = (q.regularMarketPriceRaw !== undefined && q.regularMarketPriceRaw !== null) ? String(q.regularMarketPriceRaw) : (q.regularMarketPrice !== undefined && q.regularMarketPrice !== null ? String(q.regularMarketPrice) : String(priceVal));
              const status = (marketState && marketState.toUpperCase().includes('CLOSED')) ? 'MARKET_CLOSED' : 'OK';
              lastPriceCache.set(key, { symbol: key, price: Number(priceVal), priceRaw, marketState, ts, status });
              lastPriceCache.set(rawUpper, { symbol: key, price: Number(priceVal), priceRaw, marketState, ts, status });
              send(ws, { type: 'price', symbol: key, price: priceRaw, marketState, ts, status });
              return;
            }
          } else {
            console.log('yahoo quote empty for', s, 'response snippet:', JSON.stringify(qRaw).slice(0, 400));
          }
        } catch (e) {
          console.log('yahoo quote error for', s, e && e.message ? e.message : e);
        }

        // 2) try quoteSummary v10
        try {
          const { raw: qsRaw, price } = await tryYahooQuoteSummary(s);
          if (price) {
            const priceVal = (price.regularMarketPrice && price.regularMarketPrice.raw !== undefined) ? price.regularMarketPrice.raw
              : (price.postMarketPrice && price.postMarketPrice.raw !== undefined) ? price.postMarketPrice.raw
              : (price.preMarketPrice && price.preMarketPrice.raw !== undefined) ? price.preMarketPrice.raw
              : (price.regularMarketPreviousClose && price.regularMarketPreviousClose.raw !== undefined) ? price.regularMarketPreviousClose.raw
              : null;
            const marketState = (price.marketState || yahooMarketState(price));
            const tsSec = (price.regularMarketTime || price.postMarketTime || price.preMarketTime || price.regularMarketPreviousCloseTime || Math.floor(Date.now() / 1000));
            const ts = Number(tsSec) * 1000;
            if (priceVal !== null) {
              const key = s.toUpperCase();
              const priceRaw = String(priceVal);
              const status = (marketState && String(marketState).toUpperCase().includes('CLOSED')) ? 'MARKET_CLOSED' : 'OK';
              lastPriceCache.set(key, { symbol: key, price: Number(priceVal), priceRaw, marketState, ts, status });
              lastPriceCache.set(rawUpper, { symbol: key, price: Number(priceVal), priceRaw, marketState, ts, status });
              send(ws, { type: 'price', symbol: key, price: priceRaw, marketState, ts, status });
              return;
            }
          } else {
            console.log('quoteSummary empty for', s, 'response snippet:', JSON.stringify(qsRaw).slice(0, 400));
          }
        } catch (e) {
          console.log('quoteSummary error for', s, e && e.message ? e.message : e);
        }

        // 3) try page HTML extraction
        try {
          const { found, parsed } = await tryYahooPageExtract(s);
          if (found && parsed) {
            let priceObj = null;
            try {
              const stores = parsed.context && parsed.context.dispatcher && parsed.context.dispatcher.stores;
              if (stores) {
                priceObj = stores.QuoteSummaryStore && stores.QuoteSummaryStore.price;
                if (!priceObj) {
                  for (const k of Object.keys(stores)) {
                    if (stores[k] && stores[k].price) { priceObj = stores[k].price; break; }
                  }
                }
              }
            } catch (e) { priceObj = null; }
            if (priceObj) {
              const priceVal = (priceObj.regularMarketPrice && priceObj.regularMarketPrice.raw !== undefined) ? priceObj.regularMarketPrice.raw
                : (priceObj.postMarketPrice && priceObj.postMarketPrice.raw !== undefined) ? priceObj.postMarketPrice.raw
                : (priceObj.preMarketPrice && priceObj.preMarketPrice.raw !== undefined) ? priceObj.preMarketPrice.raw
                : (priceObj.regularMarketPreviousClose && priceObj.regularMarketPreviousClose.raw !== undefined) ? priceObj.regularMarketPreviousClose.raw
                : null;
              const marketState = priceObj.marketState || yahooMarketState(priceObj);
              const tsSec = priceObj.regularMarketTime || priceObj.postMarketTime || priceObj.preMarketTime || priceObj.regularMarketPreviousCloseTime || Math.floor(Date.now() / 1000);
              const ts = Number(tsSec) * 1000;
              if (priceVal !== null) {
                const key = s.toUpperCase();
                const priceRaw = String(priceVal);
                const status = (marketState && String(marketState).toUpperCase().includes('CLOSED')) ? 'MARKET_CLOSED' : 'OK';
                lastPriceCache.set(key, { symbol: key, price: Number(priceVal), priceRaw, marketState, ts, status });
                lastPriceCache.set(rawUpper, { symbol: key, price: Number(priceVal), priceRaw, marketState, ts, status });
                send(ws, { type: 'price', symbol: key, price: priceRaw, marketState, ts, status });
                return;
              }
            } else {
              console.log('page JSON parsed but no price object for', s);
            }
          } else {
            console.log('page extract not found for', s);
          }
        } catch (e) {
          console.log('page extract error for', s, e && e.message ? e.message : e);
        }
      } // end for trySymbols

      // nothing found from Yahoo endpoints; fallback to cache
      const cached = lastPriceCache.get(rawUpper) || lastPriceCache.get(rawUpper + '.NS');
      if (cached) {
        send(ws, { type: 'price', symbol: cached.symbol, price: cached.priceRaw !== undefined ? cached.priceRaw : cached.price, marketState: cached.marketState || 'CACHED', ts: cached.ts, status: 'CACHED' });
        return;
      }

      // final fallback: no data
      send(ws, { type: 'error', error: 'No stock data for ' + sub.symbol, status: 'NO_DATA' });
    }

    else if (sub.type === 'currency') {
      const raw = (sub.symbol || '').replace(/\s+/g, '').toUpperCase();
      let base = raw.slice(0, 3), quote = raw.slice(3);
      if (raw.includes('/')) { [base, quote] = raw.split('/'); }
      if (!base || !quote) { send(ws, { type: 'error', error: 'Invalid currency pair ' + sub.symbol, status: 'NO_DATA' }); return; }
      const url = `https://api.exchangerate.host/latest?base=${base}&symbols=${quote}`;
      const r = await fetch(url, { headers: DEFAULT_HEADERS, timeout: 8000 });
      const j = await r.json();
      if (j && j.rates && j.rates[quote]) {
        const price = j.rates[quote];
        const ts = Date.now();
        const key = (base + quote).toUpperCase();
        const priceRaw = String(price);
        lastPriceCache.set(key, { symbol: key, price: Number(price), priceRaw, marketState: 'FX', ts, status: 'OK' });
        send(ws, { type: 'price', symbol: key, price: priceRaw, marketState: 'FX', ts, status: 'OK' });
        return;
      } else {
        console.log('FX no data for', sub.symbol, 'response snippet:', JSON.stringify(j).slice(0, 400));
        const cached = lastPriceCache.get((base + quote).toUpperCase());
        if (cached) { send(ws, { type: 'price', symbol: cached.symbol, price: cached.priceRaw !== undefined ? cached.priceRaw : cached.price, marketState: 'FX_CACHED', ts: cached.ts, status: 'CACHED' }); return; }
        send(ws, { type: 'error', error: 'No FX data for ' + sub.symbol, status: 'NO_DATA' });
      }
    }

    else if (sub.type === 'crypto') {
      const sym = (sub.symbol || '').toUpperCase();
      if (!sym) { send(ws, { type: 'error', error: 'Invalid crypto symbol', status: 'NO_DATA' }); return; }
      const url = `https://api.binance.com/api/v3/ticker/price?symbol=${sym}`;
      const r = await fetch(url, { headers: DEFAULT_HEADERS, timeout: 8000 });
      const j = await r.json();
      if (j && j.price) {
        const priceRaw = String(j.price);
        const price = parseFloat(j.price);
        const ts = Date.now();
        lastPriceCache.set(sym, { symbol: sym, price, priceRaw, marketState: 'CRYPTO', ts, status: 'OK' });
        send(ws, { type: 'price', symbol: sym, price: priceRaw, marketState: 'CRYPTO', ts, status: 'OK' });
        return;
      } else {
        console.log('Binance no data for', sym, 'response snippet:', JSON.stringify(j).slice(0, 400));
        const cached = lastPriceCache.get(sym);
        if (cached) { send(ws, { type: 'price', symbol: cached.symbol, price: cached.priceRaw !== undefined ? cached.priceRaw : cached.price, marketState: 'CRYPTO_CACHED', ts: cached.ts, status: 'CACHED' }); return; }
        send(ws, { type: 'error', error: 'No crypto data for ' + sub.symbol, status: 'NO_DATA' });
      }
    }
  } catch (e) {
    console.error('fetchAndSendSingle error for', symbol, e && e.stack ? e.stack : e);
    send(ws, { type: 'error', error: 'Internal fetch error', status: 'ERROR' });
  }
}

async function pollFeeds() {
  for (const [id, entry] of clients.entries()) {
    const { ws, subs } = entry;
    if (!subs || subs.length === 0) continue;
    for (const sub of subs) {
      try { await fetchAndSendSingle(ws, sub.type, sub.symbol); } catch (e) { console.error('pollFeeds error', e); }
    }
  }
}

const POLL_INTERVAL_MS = Number(process.env.POLL_INTERVAL_MS) || 2000;
setInterval(pollFeeds, POLL_INTERVAL_MS);

server.listen(PORT, () => console.log(`Server listening on ${PORT}`));
