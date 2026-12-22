// Cloudflare Worker: VBN GTFS-Realtime -> small JSON for the Bremen departures widget.
// Source: VBN Open Data, http://gtfsr.vbn.de/gtfsr_connect.bin (updated every 60 s).
//
// GET /?trips=539892456,539892267   -> real-time data for these trips at the stops below
// GET /?debug=1                     -> feed size, counts, sample stop/trip IDs, the most common stop-ID prefixes
// GET /?debug=1&find=694159         -> also lists stop IDs in the feed that contain this text
// GET /?feed=gtfsde&debug=1&find=de:04011 -> the same for the free gtfs.de stream (de:04011 = city of Bremen)
//
// Answer: { at, trips: { "<tripId>": { d: delay in s, t: departure (unix s) or null, x: cancelled, approx } } }
// approx = true: the feed has no entry for our stop, so the delay is that of the next stop the vehicle reaches.

const FEEDS = { vbn: "http://gtfsr.vbn.de/gtfsr_connect.bin", gtfsde: "https://realtime.gtfs.de/realtime-free.pb" }; // ?feed=gtfsde to test gtfs.de
const STOPS = ["000000694159", "000000684460"]; // Dobbenweg -> Hbf, Parkstraße -> Hbf (VBN stop IDs without "de-VBN_")
const TTL = 60;

// The departures of your stops, made each night by the GitHub Action (extract.py). Put in your own address:
const BOARD_URL = "https://raw.githubusercontent.com/c0pir/bremen-abfahrten/main/board.json?v=2";
const STATIC_ZIP = "https://download.gtfs.de/germany/nv_free/latest.zip"; // the gtfs.de timetable that matches realtime-free.pb

export default {
  async fetch(req, env, ctx) {
    const url = new URL(req.url);
    // GET /board -> next departures towards Hauptbahnhof with real-time data, for the widget
    // GET /board?plan=1 -> the same from the timetable alone: tiny, the widget's fallback
    if (url.pathname === "/board") {
      const planOnly = url.searchParams.get("plan") === "1";
      const key = new Request(url.origin + "/board?" + (planOnly ? "plan=1&" : "") + "m=" + Math.floor(Date.now() / 30000));
      const hit = await caches.default.match(key);
      if (hit) return hit;
      let res;
      try { res = json(await departures(planOnly), 200, 30); } catch (e) { res = json({ error: String(e.message || e) }, 200, 0); }
      if (res.headers.get("cache-control") !== "no-store") ctx.waitUntil(caches.default.put(key, res.clone()));
      return res;
    }
    // GET /?lookup=Dobbenweg -> the lines of stops.txt in the gtfs.de timetable that contain this name (stop_id, name, position)
    if (url.searchParams.get("lookup")) {
      const file = ["stops.txt", "routes.txt", "trips.txt"].includes(url.searchParams.get("file")) ? url.searchParams.get("file") : "stops.txt";
      try { return json(await lookup(url.searchParams.get("lookup").slice(0, 200), file), 200, 3600); }
      catch (e) { return json({ error: String(e.message || e) }, 502, 0); }
    }
    const debug = url.searchParams.has("debug");
    // GET /?feed=gtfsde&stops=ar6s,lh7,r21 -> real-time departures at these stops (gtfs.de stop codes)
    const boardStops = (url.searchParams.get("stops") || "").split(",").map(s => s.trim()).filter(Boolean).slice(0, 8);
    FIND = (url.searchParams.get("find") || "").slice(0, 20); FINDB = FIND ? new TextEncoder().encode(FIND) : null;
    const want = (url.searchParams.get("trips") || "").split(",").map(s => s.trim()).filter(Boolean).slice(0, 40);
    const feed = FEEDS[url.searchParams.get("feed")] ? url.searchParams.get("feed") : "vbn";
    const key = new Request(url.origin + "/?feed=" + feed + "&" + (boardStops.length ? "stops=" + boardStops.join(",") : debug ? "debug=1&find=" + FIND : "trips=" + want.join(",")));
    const hit = await caches.default.match(key);
    if (hit) return hit;

    const r = await fetch(FEEDS[feed], { cf: { cacheTtl: TTL, cacheEverything: true } });
    if (!r.ok) return json({ error: "feed HTTP " + r.status }, 502, 0);
    const bytes = new Uint8Array(await r.arrayBuffer());
    const res = json(boardStops.length ? board(bytes, boardStops) : decode(bytes, STOPS, new Set(want), debug), 200, TTL);
    ctx.waitUntil(caches.default.put(key, res.clone()));
    return res;
  },
};

const json = (body, status, ttl) => new Response(JSON.stringify(body), {
  status, headers: { "content-type": "application/json; charset=utf-8", "cache-control": ttl ? "public, max-age=" + ttl : "no-store", "access-control-allow-origin": "*" },
});

// ---- minimal protobuf reader (only what GTFS-RT TripUpdates need) ----
let P = 0, V = 0, LO = 0, FIND = "", FINDB = null; // position, value (exact up to 2^53), low 32 bits
function varint(b) {
  let c, s = 0; V = 0; LO = 0;
  do { c = b[P++]; if (s < 53) V += (c & 127) * 2 ** s; if (s < 32) LO = (LO | ((c & 127) << s)) >>> 0; s += 7; } while (c & 128);
}
const int32 = () => (LO | 0); // int32 fields: negatives come as 10-byte varints
function skip(b, wire) {
  if (wire === 0) varint(b); else if (wire === 1) P += 8; else if (wire === 2) { varint(b); P += V; } else if (wire === 5) P += 4; else throw new Error("wire " + wire);
}
const same = (b, from, to, t) => { if (to - from !== t.length) return false; for (let i = 0; i < t.length; i++) if (b[from + i] !== t[i]) return false; return true; };
const text = (b, from, to) => new TextDecoder().decode(b.subarray(from, to));
const ascii = (b, from, to) => { let s = ""; for (let i = from; i < to; i++) s += String.fromCharCode(b[i]); return s; };
const has = (b, from, to, n) => { outer: for (let i = from; i <= to - n.length; i++) { for (let j = 0; j < n.length; j++) if (b[i + j] !== n[j]) continue outer; return true; } return false; };

// StopTimeEvent: 1 delay (int32), 2 time (int64)
function event(b, end) {
  const e = { d: null, t: null };
  while (P < end) { varint(b); const f = V >>> 3, w = V & 7;
    if (f === 1 && w === 0) { varint(b); e.d = int32(); } else if (f === 2 && w === 0) { varint(b); e.t = V; } else skip(b, w); }
  return e;
}

function decode(b, stops, want, debug) {
  const enc = new TextEncoder(), targets = stops.map(s => enc.encode(s));
  want = [...want].map(id => ({ id, bytes: enc.encode(id) }));
  const out = { at: null, trips: {} }, now = Date.now() / 1000;
  const dbg = { bytes: b.length, entities: 0, tripUpdates: 0, matchedStops: 0, sampleStops: [], sampleTrips: [], stopPrefixes: {}, found: [], foundCount: 0, find: FIND, tripMin: null, tripMax: null };
  P = 0;
  while (P < b.length) {
    varint(b); const f = V >>> 3, w = V & 7;
    if (w !== 2) { skip(b, w); continue; }
    varint(b); const end = P + V;
    if (f === 1) { // header: 3 timestamp
      while (P < end) { varint(b); const g = V >>> 3, x = V & 7; if (g === 3 && x === 0) { varint(b); out.at = V; } else skip(b, x); }
    } else if (f === 2) { dbg.entities++; entity(b, end, targets, want, out, dbg, debug, now); }
    P = end;
  }
  if (debug) dbg.stopPrefixes = Object.fromEntries(Object.entries(dbg.stopPrefixes).sort((a, b) => b[1] - a[1]).slice(0, 20));
  return debug ? { ...out, debug: dbg, trips: Object.fromEntries(Object.entries(out.trips).slice(0, 5)) } : out;
}

function entity(b, end, targets, want, out, dbg, debug, now) {
  while (P < end) {
    varint(b); const f = V >>> 3, w = V & 7;
    if (f !== 3 || w !== 2) { skip(b, w); continue; }
    varint(b); const tuEnd = P + V; dbg.tripUpdates++;
    let i0 = 0, i1 = 0, key, cancelled = false, hit = null, next = null, tripDelay = null;
    while (P < tuEnd) {
      varint(b); const g = V >>> 3, x = V & 7;
      if (g === 1 && x === 2) { // TripDescriptor: 1 trip_id, 4 schedule_relationship (3 = CANCELED)
        varint(b); const dEnd = P + V;
        while (P < dEnd) { varint(b); const h = V >>> 3, y = V & 7;
          if (h === 1 && y === 2) { varint(b); i0 = P; i1 = P + V; P = i1; }
          else if (h === 4 && y === 0) { varint(b); cancelled = V === 3; } else skip(b, y); }
        key = want.length ? want.find(t => ends(b, i0, i1, t.bytes))?.id : undefined;
      } else if (g === 2 && x === 2) { // StopTimeUpdate: 2 arrival, 3 departure, 4 stop_id, 5 schedule_relationship (1 = SKIPPED)
        varint(b); const sEnd = P + V, from = P; let ours = false, skipped = false;
        // 1st pass: only the stop_id, compared as bytes (fast)
        while (P < sEnd) { varint(b); const h = V >>> 3, y = V & 7;
          if (h === 4 && y === 2) { varint(b); const s0 = P, s1 = P + V; ours = targets.some(t => same(b, s0, s1, t)); if (debug) { const k = ascii(b, s0, Math.min(s1, s0 + 8)); if (dbg.sampleStops.length < 8) dbg.sampleStops.push(text(b, s0, s1)); dbg.stopPrefixes[k] = (dbg.stopPrefixes[k] || 0) + 1; if (FINDB && has(b, s0, s1, FINDB)) { dbg.foundCount++; if (dbg.found.length < 20 && !dbg.found.includes(text(b, s0, s1))) dbg.found.push(text(b, s0, s1)); } } P = s1; }
          else if (h === 5 && y === 0) { varint(b); skipped = V === 1; } else skip(b, y); }
        if (ours || (key && !next)) { // 2nd pass: the times, only where needed
          P = from; let arr = null, dep = null;
          while (P < sEnd) { varint(b); const h = V >>> 3, y = V & 7;
            if ((h === 2 || h === 3) && y === 2) { varint(b); const e = event(b, P + V); if (h === 2) arr = e; else dep = e; } else skip(b, y); }
          const e = dep && (dep.d !== null || dep.t !== null) ? dep : arr;
          if (e && ours) { hit = { d: e.d, t: e.t, x: skipped }; dbg.matchedStops++; }
          else if (e && e.t && e.t >= now) next = e;
        }
        P = sEnd;
      } else if (g === 5 && x === 0) { varint(b); tripDelay = int32(); }
      else skip(b, x);
    }
    P = tuEnd;
    if (i1 <= i0) continue;
    if (debug) { const id = text(b, i0, i1), n = +id; if (dbg.sampleTrips.length < 8) dbg.sampleTrips.push(id); if (n) { dbg.tripMin = Math.min(dbg.tripMin ?? n, n); dbg.tripMax = Math.max(dbg.tripMax ?? n, n); } }
    if (hit) out.trips[key || text(b, i0, i1)] = { d: hit.d, t: hit.t, x: cancelled || hit.x, approx: false };
    else if (key) out.trips[key] = { d: next ? next.d : tripDelay, t: null, x: cancelled, approx: true };
  }
}
// the feed's trip_id ends with the wanted id, or the other way round ("20261220_19:06_de-VBN_539892456")
function ends(b, from, to, t) { const n = Math.min(to - from, t.length); for (let i = 1; i <= n; i++) if (b[to - i] !== t[t.length - i]) return false; return n > 0; }

// ---- read stops.txt out of the big timetable ZIP with HTTP range requests (only that file is downloaded) ----
async function range(from, to) {
  const r = await fetch(STATIC_ZIP, { headers: { Range: "bytes=" + from + "-" + to } });
  if (r.status !== 206) throw new Error("range request: HTTP " + r.status);
  return { bytes: new Uint8Array(await r.arrayBuffer()), total: +(r.headers.get("content-range") || "").split("/")[1] };
}
const u16 = (b, i) => b[i] | (b[i + 1] << 8), u32 = (b, i) => (b[i] | (b[i + 1] << 8) | (b[i + 2] << 16) | (b[i + 3] << 24)) >>> 0;
async function lookup(name, file = "stops.txt") {
  const head = await range(0, 0), total = head.total;
  const tail = (await range(Math.max(0, total - 65557), total - 1)).bytes;
  let e = -1; for (let i = tail.length - 22; i >= 0; i--) if (u32(tail, i) === 0x06054b50) { e = i; break; }
  if (e < 0) throw new Error("no ZIP directory");
  let cdSize = u32(tail, e + 12), cdOff = u32(tail, e + 16), count = u16(tail, e + 10);
  if (cdOff === 0xffffffff) { // ZIP64
    const loc = e - 20, z = Number(u32(tail, loc + 8)) + u32(tail, loc + 12) * 2 ** 32;
    const rec = (await range(z, z + 55)).bytes; cdSize = u32(rec, 40) + u32(rec, 44) * 2 ** 32; cdOff = u32(rec, 48) + u32(rec, 52) * 2 ** 32; count = u32(rec, 32);
  }
  const cd = (await range(cdOff, cdOff + cdSize - 1)).bytes; let p = 0, entry = null;
  for (let n = 0; n < count && p < cd.length; n++) {
    const method = u16(cd, p + 10), csize = u32(cd, p + 20), fl = u16(cd, p + 28), xl = u16(cd, p + 30), cl = u16(cd, p + 32);
    let off = u32(cd, p + 42); const fname = new TextDecoder().decode(cd.subarray(p + 46, p + 46 + fl));
    let cs = csize;
    if (off === 0xffffffff || cs === 0xffffffff) { let x = p + 46 + fl; const xe = x + xl; while (x < xe) { const id = u16(cd, x), sz = u16(cd, x + 2); if (id === 1) { let q = x + 4; if (u32(cd, p + 24) === 0xffffffff) q += 8; if (cs === 0xffffffff) { cs = u32(cd, q) + u32(cd, q + 4) * 2 ** 32; q += 8; } if (off === 0xffffffff) off = u32(cd, q) + u32(cd, q + 4) * 2 ** 32; } x += 4 + sz; } }
    if (fname === file) { entry = { method, cs, off }; break; }
    p += 46 + fl + xl + cl;
  }
  if (!entry) throw new Error(file + " not in ZIP");
  const lh = (await range(entry.off, entry.off + 29)).bytes, start = entry.off + 30 + u16(lh, 26) + u16(lh, 28);
  const r = await fetch(STATIC_ZIP, { headers: { Range: "bytes=" + start + "-" + (start + entry.cs - 1) } });
  let stream = r.body; if (entry.method === 8) stream = stream.pipeThrough(new DecompressionStream("deflate-raw"));
  // several terms, comma-separated: in trips.txt and routes.txt a term must be a whole field (an ID), in stops.txt any part of the line
  const terms = name.toLowerCase().split(",").map(t => t.trim()).filter(Boolean), exact = file !== "stops.txt";
  const match = line => { const l = line.toLowerCase(); if (!exact) return terms.some(t => l.includes(t)); const f = l.split(","); return terms.some(t => f.includes(t)); };
  const reader = stream.pipeThrough(new TextDecoderStream()).getReader(), hits = []; let header = null, rest = "";
  for (;;) { const { value, done } = await reader.read(); if (done) break; const lines = (rest + value).split("\n"); rest = lines.pop();
    for (const line of lines) { if (header === null) { header = line.trim(); continue; } if (hits.length < 40 && match(line)) hits.push(line.trim()); } }
  if (rest && hits.length < 40 && match(rest)) hits.push(rest.trim());
  return { file, header, hits };
}

// ---- departures at a few stops: { at, stops: { code: [ { trip, route, dir, t, d, x } ] } } ----
// t: predicted departure (unix s) or null, d: delay in s or null, x: cancelled or skipped
function board(b, codes, wanted = null) {
  const enc = new TextEncoder(), targets = codes.map(c => ({ c, bytes: enc.encode(c) })), out = { at: null, stops: {}, trips: {} }, now = Date.now() / 1000;
  for (const c of codes) out.stops[c] = [];
  P = 0;
  while (P < b.length) {
    varint(b); const f = V >>> 3, w = V & 7;
    if (w !== 2) { skip(b, w); continue; }
    varint(b); const end = P + V;
    if (f === 1) { while (P < end) { varint(b); const g = V >>> 3, x = V & 7; if (g === 3 && x === 0) { varint(b); out.at = V; } else skip(b, x); } }
    else if (f === 2) {
      while (P < end) {
        varint(b); const g = V >>> 3, x = V & 7;
        if (g !== 3 || x !== 2) { skip(b, x); continue; }
        varint(b); const tuEnd = P + V; let trip = null, route = null, dir = null, cancelled = false, tripDelay = null, last = null, lastSeq = -1, n = 0; const hits = [];
        while (P < tuEnd) {
          varint(b); const h = V >>> 3, y = V & 7;
          if (h === 1 && y === 2) { varint(b); const dEnd = P + V;
            while (P < dEnd) { varint(b); const k = V >>> 3, z = V & 7;
              if (k === 1 && z === 2) { varint(b); trip = text(b, P, P + V); P += V; }
              else if (k === 5 && z === 2) { varint(b); route = text(b, P, P + V); P += V; }
              else if (k === 6 && z === 0) { varint(b); dir = V; }
              else if (k === 4 && z === 0) { varint(b); cancelled = V === 3; } else skip(b, z); } }
          else if (h === 2 && y === 2) { varint(b); const sEnd = P + V, from = P; let code = null, skipped = false, seq = n++;
            while (P < sEnd) { varint(b); const k = V >>> 3, z = V & 7;
              if (k === 4 && z === 2) { varint(b); const s0 = P, s1 = P + V; const t = targets.find(t => same(b, s0, s1, t.bytes)); if (t) code = t.c; P = s1; }
              else if (k === 1 && z === 0) { varint(b); seq = V; }
              else if (k === 5 && z === 0) { varint(b); skipped = V === 1; } else skip(b, z); }
            const isWanted = wanted && trip && wanted.has(trip);
            if (code || isWanted) { P = from; let arr = null, dep = null;
              while (P < sEnd) { varint(b); const k = V >>> 3, z = V & 7; if ((k === 2 || k === 3) && z === 2) { varint(b); const e = event(b, P + V); if (k === 2) arr = e; else dep = e; } else skip(b, z); }
              const e = dep && (dep.d !== null || dep.t !== null) ? dep : arr || { d: null, t: null };
              if (code) hits.push({ code, t: e.t, d: e.d, x: skipped });
              if (isWanted && e.d !== null && seq >= lastSeq) { last = e.d; lastSeq = seq; } }
            P = sEnd; }
          else if (h === 5 && y === 0) { varint(b); tripDelay = int32(); }
          else skip(b, y);
        }
        P = tuEnd;
        if (wanted && trip && wanted.has(trip)) out.trips[trip] = { d: last ?? tripDelay, x: cancelled };
        for (const h of hits) if (h.t === null || (h.t > now - 300 && h.t < now + 3 * 3600))
          out.stops[h.code].push({ trip, route, dir, t: h.t, d: h.d ?? tripDelay, x: cancelled || h.x });
      }
    }
    P = end;
  }
  for (const c of codes) out.stops[c].sort((a, b) => (a.t ?? 0) - (b.t ?? 0));
  return out;
}

// ---- the delays of a few wanted trips, fast ----
// The gtfs.de stream has about 21 MB and 100,000 trips, and the free Workers plan allows about 10 ms of CPU per request.
// So only the trip_id of each entity is read, and the rest is jumped over unless the trip is wanted.
// codes: our stop codes. Answer: { at, trips: { id: { d, x } }, hits: Map "code|trip" -> { t, d, x } }
function delays(b, wanted, codes) {
  const enc = new TextEncoder(), targets = codes.map(c => ({ c, bytes: enc.encode(c) })), ids = new Map(), hash = (x, from, to) => { let h = to - from; for (let i = from; i < to; i++) h = (Math.imul(h, 31) + x[i]) | 0; return h; };
  for (const id of wanted) { const x = enc.encode(id), h = hash(x, 0, x.length); if (!ids.has(h)) ids.set(h, []); ids.get(h).push({ id, x }); }
  const out = { at: null, trips: {}, hits: new Map() }, n = b.length;
  let p = 0;
  const len = () => { let c = b[p++], v = c & 127, s = 7; while (c & 128) { c = b[p++]; v += (c & 127) * 2 ** s; s += 7; } return v; };
  while (p < n) {
    const tag = b[p++];
    if (tag === 0x0a) { const l = len(), end = p + l; P = p; while (P < end) { varint(b); const g = V >>> 3, x = V & 7; if (g === 3 && x === 0) { varint(b); out.at = V; } else skip(b, x); } p = end; continue; }
    if (tag !== 0x12) { P = p - 1; varint(b); skip(b, V & 7); p = P; continue; }
    const size = len(), end = p + size;
    while (p < end) {
      const f = b[p++];
      if (f !== 0x1a) { P = p - 1; varint(b); skip(b, V & 7); p = P; continue; } // 3 trip_update
      const l = len(), tuEnd = p + l;
      let q = p; // find the TripDescriptor (field 1, first in practice) and its trip_id (field 1)
      let trip = null, cancelled = false;
      while (p < tuEnd) {
        if (b[p] !== 0x0a) { P = p; varint(b); skip(b, V & 7); p = P; continue; }
        p++; const dl = len(), dEnd = p + dl;
        while (p < dEnd) {
          if (b[p] === 0x0a) { p++; const il = len(), i1 = p + il, c = ids.get(hash(b, p, i1)); if (c) trip = c.find(t => same(b, p, i1, t.x))?.id ?? null; p = i1; if (!trip) break; }
          else { P = p; varint(b); if (V === 0x20) { varint(b); cancelled = V === 3; } else skip(b, V & 7); p = P; }
        }
        break;
      }
      if (trip) { P = q; trip1(b, tuEnd, trip, cancelled, targets, out); }
      p = tuEnd;
    }
    p = end;
  }
  return out;
}
// one wanted trip: its last reported delay, and what it reports at our stops
function trip1(b, tuEnd, trip, cancelled, targets, out) {
  let tripDelay = null, last = null, lastSeq = -1, n = 0; const hits = [];
  while (P < tuEnd) {
    varint(b); const h = V >>> 3, y = V & 7;
    if (h === 2 && y === 2) { varint(b); const sEnd = P + V; let code = null, skipped = false, seq = n++, arr = null, dep = null;
      while (P < sEnd) { varint(b); const k = V >>> 3, z = V & 7;
        if (k === 4 && z === 2) { varint(b); const s0 = P, s1 = P + V, t = targets.find(t => same(b, s0, s1, t.bytes)); if (t) code = t.c; P = s1; }
        else if (k === 1 && z === 0) { varint(b); seq = V; }
        else if (k === 5 && z === 0) { varint(b); skipped = V === 1; }
        else if ((k === 2 || k === 3) && z === 2) { varint(b); const e = event(b, P + V); if (k === 2) arr = e; else dep = e; } else skip(b, z); }
      const e = dep && (dep.d !== null || dep.t !== null) ? dep : arr || { d: null, t: null };
      if (code) hits.push({ code, t: e.t, d: e.d, x: skipped });
      if (e.d !== null && seq >= lastSeq) { last = e.d; lastSeq = seq; }
      P = sEnd; }
    else if (h === 5 && y === 0) { varint(b); tripDelay = int32(); }
    else skip(b, y);
  }
  out.trips[trip] = { d: last ?? tripDelay, x: cancelled };
  const now = Date.now() / 1000;
  for (const h of hits) if (h.t === null || (h.t > now - 300 && h.t < now + 3 * 3600)) out.hits.set(h.code + "|" + trip, { t: h.t, d: h.d ?? tripDelay, x: cancelled || h.x });
}

// ---- /board: the timetable from board.json plus the delays from the gtfs.de stream ----
async function departures(planOnly = false) {
  const br = await fetch(BOARD_URL, { cf: { cacheTtl: 300, cacheEverything: true } });
  if (!br.ok) throw new Error("board.json: HTTP " + br.status);
  const bd = await br.json(), now = Date.now() / 1000;
  const codes = [...new Set(bd.stops.flatMap(s => s.platforms))];
  const soon = new Set(bd.deps.filter(x => x[6] && x[2] > now - 900 && x[2] < now + 3 * 3600).map(x => x[3]));
  let live = null, trips = {}, rtAt = null;
  if (!planOnly) try {
    const r = await fetch(FEEDS.gtfsde, { cf: { cacheTtl: 30, cacheEverything: true } });
    if (r.ok) { const b = delays(new Uint8Array(await r.arrayBuffer()), soon, codes); rtAt = b.at; live = b.hits; trips = b.trips; }
  } catch (e) { live = null; }
  const out = bd.stops.map(s => ({ name: s.name, deps: [] }));
  for (const [i, code, plan, trip, line, dest, via] of bd.deps) {
    if (!via) continue;
    // the delay at this stop, else the latest one of the trip (it holds for the stops after it)
    const e = (live && live.get(code + "|" + trip)) || (trips[trip] && typeof trips[trip].d === "number" ? trips[trip] : null), d = e && typeof e.d === "number" ? e.d : null;
    const t = d !== null ? plan + d : e && e.t ? e.t : plan;
    if (t < now - 60 || out[i].deps.length >= 12) continue; // always the next 12, however far ahead
    out[i].deps.push({ line, dest: dest.replace(/^Bremen /, ""), plan, t, d, rt: !!e, x: !!(e && e.x) });
  }
  for (const s of out) s.deps.sort((a, b) => a.t - b.t);
  return { at: Math.round(now), rt: rtAt, timetable: bd.generated, source: "gtfs.de / DELFI e.V., CC BY-SA 4.0", stops: out };
}
