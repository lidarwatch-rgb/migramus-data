// dk-realtime-do — standalone Cloudflare Worker hosting the
// DkRealtimeDO Durable Object for Reskoll: the Danish SIRI-ET
// realtime receiver (Dataudveksleren / Azure Service Bus AMQP).
// GENERATED from resrobot-web/functions/adapters/dkrealtime.js
// by generate.mjs — do not edit by hand; edit the adapter and
// regenerate.
//
// The DO is ON DEMAND (Waltti pattern): it connects to Service
// Bus only while someone is viewing Danish departures, drains
// the durable topic subscriptions into a per-stop update cache,
// checkpoints the cache to DO storage against eviction, and
// enforces a persisted per-day connected-time budget. The Pages
// project reaches it through the cross-script DK_REALTIME
// binding; without the DK_SIRI_CLIENT_SECRET secret (set by
// Petri in the dashboard, never in this repo) it serves empty
// updates and Danish boards stay timetable-only.

export const DK_RT_HOST_DEFAULT = 'sb-duvproddistribution.servicebus.windows.net';
export const DK_RT_PORT = 5671;
export const DK_RT_IDLE_MS = 180_000; // interest lapses 3 min after the last Danish board query (Waltti's WALTTI_IDLE_MS)
export const DK_RT_TICK_MS = 60_000; // upkeep alarm cadence while anything is wanted
export const DK_RT_STALE_MS = 600_000; // a message whose ResponseTimestamp is older than this is settled + dropped unparsed
export const DK_RT_PERSIST_MS = 10_000; // eviction checkpoint throttle (Waltti's WALTTI_PERSIST_MS)
export const DK_RT_LINK_CREDIT = 200; // per-subscription AMQP link credit — the drain throttle
export const DK_RT_CACHE_MAX = 20_000; // hard cap on cached updates; oldest-aimed pruned first
export const DK_RT_DAILY_BUDGET_MS = 10 * 3600_000; // connected-time budget per UTC day (~10 object-hours), leaving Waltti headroom in the shared 13,000 GB-s/day
export const DK_RT_RECONNECT_BACKOFF_MS = 30_000;
export const DK_RT_TOKEN_REFRESH_MARGIN_MS = 300_000; // re-put tokens this long before the JWT expires
// Connection/session shape mirrors AMQPNetLite's defaults (the
// library in Vejdirektoratet's sample tool): max-frame-size
// 256 KiB, channel-max 255, session windows 2048, handle-max
// 1023, and the first transfer-id on every session starting at
// uint.MaxValue - 2 (AMQPNetLite Session.Default — delivery ids
// and flow next-outgoing-id must continue from the value the
// begin declares, so the session record carries it).
const DK_RT_MAX_FRAME = 262144;
const DK_RT_CHANNEL_MAX = 255;
const DK_RT_HANDLE_MAX = 1023;
const DK_RT_FIRST_OUTGOING_ID = 4294967293; // uint.MaxValue - 2

// The Rejseplanen realtime datasets on Dataudveksleren (portal
// register, verified 2026-12-19). topic is always
// t-distribution-<id>; the subscription GUID comes from
// DK_SIRI_SUBSCRIPTIONS (only captured values — never invented).
export const DK_RT_DATASETS = [
  { id: '788', name: 'Movia' },
  { id: '785', name: 'DSB' },
  { id: '789', name: 'DSB Vores Tog' },
  { id: '801', name: 'DSB S-trains' },
  { id: '783', name: 'Midttrafik/Aarhus Letbane' },
  { id: '786', name: 'Sydtrafik' },
  { id: '787', name: 'NT' },
  { id: '790', name: 'Fynbus' },
  { id: '808', name: 'BAT' },
  { id: '799', name: 'Lokaltog Zealand' },
  { id: '800', name: 'Öresundståg/Skånetrafiken' },
];

export function dkRtDatasetById(id) {
  return DK_RT_DATASETS.find(d => d.id === String(id)) || null;
}

// Parse the DK_SIRI_SUBSCRIPTIONS config (JSON map datasetId ->
// subscription GUID) into attachable subscriptions. Only known
// datasets with a GUID-shaped value survive — a typo in the
// dashboard must degrade to "not configured", never to a wild
// attach against a subscription that is not ours.
export function dkRtParseSubscriptions(raw) {
  let map = null;
  if (raw && typeof raw === 'object') map = raw;
  else if (typeof raw === 'string' && raw.trim()) {
    try { map = JSON.parse(raw); } catch (e) { map = null; }
  }
  if (!map || typeof map !== 'object') return [];
  const out = [];
  for (const d of DK_RT_DATASETS) {
    const guid = map[d.id];
    if (typeof guid !== 'string') continue;
    if (!/^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$/.test(guid.trim())) continue;
    out.push({ dataset: d.id, name: d.name, topic: `t-distribution-${d.id}`, subscription: guid.trim() });
  }
  return out;
}

// ---------- identifiers & the board join key ----------
// GTFS stop ids in the Danish datasets are zero-padded numerics
// ('000008600626'); SIRI StopPointRefs are expected to be the
// same numbers, possibly unpadded or namespaced
// ('DK:StopPoint:8600626'). Normalise both sides the same way:
// a trailing all-digit segment, leading zeros stripped. (The
// spike measures the real match rate; over-normalising beyond
// this would risk joining the wrong stop, so nothing else is
// folded.)
export function dkRtNormaliseStopId(ref) {
  if (ref == null) return null;
  let s = String(ref).trim();
  if (!s) return null;
  if (s.includes(':')) {
    const last = s.split(':').pop();
    if (/^\d+$/.test(last)) s = last;
  }
  if (!/^\d+$/.test(s)) return null;
  return s.replace(/^0+(?=\d)/, '');
}

// Line identity for the join: SIRI PublishedLineName / LineRef
// vs the board's GTFS route_short_name. Case- and space-folded
// only — Danish line names are short public names ('5C', 'IC',
// 'A', '901') and must match exactly beyond that.
export function dkRtLineKey(line) {
  return String(line == null ? '' : line).trim().toLowerCase().replace(/\s+/g, ' ');
}

// The join key shared by the cache, the DO's /updates answer and
// buildDkDepartures: normalised stop + aimed minute + line.
// Layer 2 of the design (the timetable join) — it needs no
// agreement between SIRI and GTFS journey ids, only that both
// describe the same timetable.
export function dkRtJoinKey(stopRef, aimedMs, line) {
  const stop = dkRtNormaliseStopId(stopRef);
  if (stop == null || !Number.isFinite(aimedMs)) return null;
  return `${stop}|${Math.floor(aimedMs / 60000)}|${dkRtLineKey(line)}`;
}

// ---------- AMQP 1.0 type codec ----------
// Encoder helpers return plain byte arrays; the decoder is a
// recursive descent producing JS values (described types as
// { desc, value }, symbols as strings, maps as Map, binary as
// Uint8Array, timestamps as epoch ms numbers). Only the subset
// AMQP 1.0 + the Azure Service Bus profile uses.
function dkRtEncUint(n) {
  if (n === 0) return [0x43];
  if (n < 256) return [0x52, n];
  return [0x70, (n >>> 24) & 0xff, (n >>> 16) & 0xff, (n >>> 8) & 0xff, n & 0xff];
}
function dkRtEncUlong(n) {
  if (n === 0) return [0x44];
  if (n < 256) return [0x53, n];
  const out = [0x80];
  let v = BigInt(n);
  const bytes = [];
  for (let i = 0; i < 8; i++) { bytes.unshift(Number(v & 0xffn)); v >>= 8n; }
  return out.concat(bytes);
}
function dkRtEncVarBytes(code8, code32, bytes) {
  if (bytes.length < 256) return [code8, bytes.length, ...bytes];
  return [code32, (bytes.length >>> 24) & 0xff, (bytes.length >>> 16) & 0xff, (bytes.length >>> 8) & 0xff, bytes.length & 0xff, ...bytes];
}
function dkRtEncStr(s) { return dkRtEncVarBytes(0xa1, 0xb1, new TextEncoder().encode(String(s))); }
function dkRtEncSym(s) { return dkRtEncVarBytes(0xa3, 0xb3, new TextEncoder().encode(String(s))); }
function dkRtEncBin(bytes) { return dkRtEncVarBytes(0xa0, 0xb0, bytes); }
function dkRtEncList(items) {
  // items: array of byte arrays (already-encoded values)
  if (!items.length) return [0x45];
  const body = [];
  for (const it of items) body.push(...it);
  if (body.length + 1 < 256 && items.length < 256) return [0xc0, body.length + 1, items.length, ...body];
  return [0xd0, (body.length + 4) >>> 24 & 0xff, (body.length + 4) >>> 16 & 0xff, (body.length + 4) >>> 8 & 0xff, (body.length + 4) & 0xff,
    (items.length >>> 24) & 0xff, (items.length >>> 16) & 0xff, (items.length >>> 8) & 0xff, items.length & 0xff, ...body];
}
function dkRtEncMap(pairs) {
  // pairs: flat array of encoded key,value byte arrays
  const body = [];
  for (const p of pairs) body.push(...p);
  const count = pairs.length;
  if (body.length + 1 < 256 && count < 256) return [0xc1, body.length + 1, count, ...body];
  return [0xd1, (body.length + 4) >>> 24 & 0xff, (body.length + 4) >>> 16 & 0xff, (body.length + 4) >>> 8 & 0xff, (body.length + 4) & 0xff,
    (count >>> 24) & 0xff, (count >>> 16) & 0xff, (count >>> 8) & 0xff, count & 0xff, ...body];
}
function dkRtEncDescribed(code, valueBytes) {
  return [0x00, ...dkRtEncUlong(code), ...valueBytes];
}
// Encode one JS value (the small universe the session sends:
// null, boolean, numbers-as-uint, strings, symbols via
// { sym }, binary via Uint8Array, arrays as lists, Map as map).
export function dkRtEncodeValue(v) {
  if (v === null || v === undefined) return [0x40];
  if (v === true) return [0x41];
  if (v === false) return [0x42];
  if (typeof v === 'number') return dkRtEncUint(v);
  if (typeof v === 'string') return dkRtEncStr(v);
  if (v instanceof Uint8Array) return dkRtEncBin(v);
  if (v && v.sym !== undefined) return dkRtEncSym(v.sym);
  if (Array.isArray(v)) return dkRtEncList(v.map(dkRtEncodeValue));
  if (v instanceof Map) {
    const pairs = [];
    for (const [k, val] of v) pairs.push(dkRtEncodeValue(k), dkRtEncodeValue(val));
    return dkRtEncMap(pairs);
  }
  throw new Error('dk-amqp: unencodable value');
}

export class DkRtAmqpDecodeError extends Error {}

// Decode one value starting at bytes[off]; returns [value, nextOff].
export function dkRtDecodeValue(bytes, off = 0) {
  if (!(bytes instanceof Uint8Array)) bytes = new Uint8Array(bytes);
  const code = bytes[off];
  if (code === undefined) throw new DkRtAmqpDecodeError('amqp: truncated');
  switch (code) {
    case 0x00: { // described type
      const [desc, o1] = dkRtDecodeValue(bytes, off + 1);
      const [value, o2] = dkRtDecodeValue(bytes, o1);
      return [{ desc, value }, o2];
    }
    case 0x40: return [null, off + 1];
    case 0x41: return [true, off + 1];
    case 0x42: return [false, off + 1];
    case 0x43: return [0, off + 1];
    case 0x44: return [0, off + 1];
    case 0x45: return [[], off + 1];
    case 0x50: return [bytes[off + 1], off + 2]; // ubyte
    case 0x51: { const v = bytes[off + 1]; return [v > 127 ? v - 256 : v, off + 2]; } // byte
    case 0x52: return [bytes[off + 1], off + 2]; // smalluint
    case 0x53: return [bytes[off + 1], off + 2]; // smallulong
    case 0x54: { const v = bytes[off + 1]; return [v > 127 ? v - 256 : v, off + 2]; } // smallint
    case 0x55: { const v = bytes[off + 1]; return [v > 127 ? v - 256 : v, off + 2]; } // smalllong
    case 0x56: return [bytes[off + 1] !== 0, off + 2]; // boolean with value
    case 0x60: return [(bytes[off + 1] << 8) | bytes[off + 2], off + 3]; // ushort
    case 0x61: { const v = (bytes[off + 1] << 8) | bytes[off + 2]; return [v > 32767 ? v - 65536 : v, off + 3]; } // short
    case 0x70: return [((bytes[off + 1] << 24) | (bytes[off + 2] << 16) | (bytes[off + 3] << 8) | bytes[off + 4]) >>> 0, off + 5]; // uint
    case 0x71: return [(bytes[off + 1] << 24) | (bytes[off + 2] << 16) | (bytes[off + 3] << 8) | bytes[off + 4], off + 5]; // int
    case 0x72: { const b = new Uint8Array(4); b.set(bytes.subarray(off + 1, off + 5)); return [new DataView(b.buffer).getFloat32(0, false), off + 5]; } // float
    case 0x80: case 0x81: { // ulong / long (8 bytes)
      let v = 0n;
      for (let i = 0; i < 8; i++) v = (v << 8n) | BigInt(bytes[off + 1 + i]);
      if (code === 0x81 && v > 0x7fffffffffffffffn) v -= 0x10000000000000000n;
      return [Number(v), off + 9];
    }
    case 0x82: { const b = new Uint8Array(8); b.set(bytes.subarray(off + 1, off + 9)); return [new DataView(b.buffer).getFloat64(0, false), off + 9]; } // double
    case 0x83: { // timestamp: int64 ms since epoch
      let v = 0n;
      for (let i = 0; i < 8; i++) v = (v << 8n) | BigInt(bytes[off + 1 + i]);
      if (v > 0x7fffffffffffffffn) v -= 0x10000000000000000n;
      return [Number(v), off + 9];
    }
    case 0x98: { // uuid
      const h = [...bytes.subarray(off + 1, off + 17)].map(x => x.toString(16).padStart(2, '0')).join('');
      return [`${h.slice(0, 8)}-${h.slice(8, 12)}-${h.slice(12, 16)}-${h.slice(16, 20)}-${h.slice(20)}`, off + 17];
    }
    case 0xa0: case 0xa3: case 0xa1: { // vbin8 / sym8 / str8
      const len = bytes[off + 1];
      const slice = bytes.subarray(off + 2, off + 2 + len);
      if (code === 0xa0) return [new Uint8Array(slice), off + 2 + len];
      return [new TextDecoder('utf-8').decode(slice), off + 2 + len];
    }
    case 0xb0: case 0xb3: case 0xb1: { // vbin32 / sym32 / str32
      const len = ((bytes[off + 1] << 24) | (bytes[off + 2] << 16) | (bytes[off + 3] << 8) | bytes[off + 4]) >>> 0;
      const slice = bytes.subarray(off + 5, off + 5 + len);
      if (code === 0xb0) return [new Uint8Array(slice), off + 5 + len];
      return [new TextDecoder('utf-8').decode(slice), off + 5 + len];
    }
    case 0xc0: { // list8
      const size = bytes[off + 1]; const count = bytes[off + 2];
      const out = []; let o = off + 3;
      for (let i = 0; i < count; i++) { const [v, no] = dkRtDecodeValue(bytes, o); out.push(v); o = no; }
      if (o !== off + 2 + size) { /* tolerate: trust count */ }
      return [out, o];
    }
    case 0xd0: { // list32
      const count = ((bytes[off + 5] << 24) | (bytes[off + 6] << 16) | (bytes[off + 7] << 8) | bytes[off + 8]) >>> 0;
      const out = []; let o = off + 9;
      for (let i = 0; i < count; i++) { const [v, no] = dkRtDecodeValue(bytes, o); out.push(v); o = no; }
      return [out, o];
    }
    case 0xc1: { // map8
      const count = bytes[off + 2];
      const out = new Map(); let o = off + 3;
      for (let i = 0; i < count; i += 2) {
        const [k, o1] = dkRtDecodeValue(bytes, o);
        const [v, o2] = dkRtDecodeValue(bytes, o1);
        out.set(k, v); o = o2;
      }
      return [out, o];
    }
    case 0xd1: { // map32
      const count = ((bytes[off + 5] << 24) | (bytes[off + 6] << 16) | (bytes[off + 7] << 8) | bytes[off + 8]) >>> 0;
      const out = new Map(); let o = off + 9;
      for (let i = 0; i < count; i += 2) {
        const [k, o1] = dkRtDecodeValue(bytes, o);
        const [v, o2] = dkRtDecodeValue(bytes, o1);
        out.set(k, v); o = o2;
      }
      return [out, o];
    }
    case 0xe0: case 0xf0: // array8 / array32 — dedicated decoder below
      return dkRtDecodeArray(bytes, off);
    default:
      throw new DkRtAmqpDecodeError(`amqp: unknown type code 0x${code.toString(16)}`);
  }
}

// Arrays (used by sasl-mechanisms: an array of symbols) get a
// dedicated decoder: the element constructor follows the header
// once, then each element's bare content follows.
export function dkRtDecodeArray(bytes, off = 0) {
  if (!(bytes instanceof Uint8Array)) bytes = new Uint8Array(bytes);
  const code = bytes[off];
  if (code !== 0xe0 && code !== 0xf0) throw new DkRtAmqpDecodeError('amqp: not an array');
  const is32 = code === 0xf0;
  const count = is32
    ? ((bytes[off + 5] << 24) | (bytes[off + 6] << 16) | (bytes[off + 7] << 8) | bytes[off + 8]) >>> 0
    : bytes[off + 2];
  let o = is32 ? off + 9 : off + 3;
  const ctorStart = o;
  // Measure the constructor by decoding a synthetic zero element:
  // for symbol arrays the constructor is a single code byte.
  const ctorLen = bytes[ctorStart] === 0x00 ? 3 : 1; // described ctor (0x00 + ulong) not expected here
  const elemCode = bytes[ctorStart];
  const out = [];
  o += ctorLen;
  for (let i = 0; i < count; i++) {
    // Rebuild a standalone encoded element: ctor + content.
    // Content length depends on the ctor; decode by temporarily
    // reading with the ctor spliced at position o-ctorLen is not
    // possible in-place, so handle the two realistic cases:
    if (elemCode === 0xa3) { // sym8 content: 1-byte length + bytes
      const len = bytes[o];
      out.push(new TextDecoder('utf-8').decode(bytes.subarray(o + 1, o + 1 + len)));
      o += 1 + len;
    } else if (elemCode === 0xb3) { // sym32
      const len = ((bytes[o] << 24) | (bytes[o + 1] << 16) | (bytes[o + 2] << 8) | bytes[o + 3]) >>> 0;
      out.push(new TextDecoder('utf-8').decode(bytes.subarray(o + 4, o + 4 + len)));
      o += 4 + len;
    } else {
      throw new DkRtAmqpDecodeError(`amqp: unsupported array element code 0x${elemCode.toString(16)}`);
    }
  }
  return [out, o];
}

// ---------- AMQP frames & performatives ----------
// Frame: size(4) doff(1) type(1) channel(2) [ext header] body.
// type 0 = AMQP, type 1 = SASL. Performative descriptor codes:
// open 0x10, begin 0x11, attach 0x12, flow 0x13, transfer 0x14,
// disposition 0x15, detach 0x16, end 0x17, close 0x18; source
// 0x28, target 0x29, error 0x1d, delivery outcomes received
// 0x23 / accepted 0x24 / rejected 0x25 / released 0x26 /
// modified 0x27; message sections header 0x70,
// delivery-annotations 0x71, message-annotations 0x72,
// properties 0x73, application-properties 0x74, data 0x75,
// amqp-sequence 0x76, amqp-value 0x77, footer 0x78. SASL:
// mechanisms 0x40, init 0x41, challenge 0x42, response 0x43,
// outcome 0x44.
export const DK_RT_PERF = {
  open: 0x10, begin: 0x11, attach: 0x12, flow: 0x13, transfer: 0x14,
  disposition: 0x15, detach: 0x16, end: 0x17, close: 0x18,
  source: 0x28, target: 0x29, error: 0x1d,
  accepted: 0x24,
  msgHeader: 0x70, msgProperties: 0x73, msgAppProperties: 0x74,
  msgData: 0x75, msgValue: 0x77,
  saslMechanisms: 0x40, saslInit: 0x41, saslOutcome: 0x44,
};

function dkRtListBytes(fields) {
  // fields: array of encoded values or null; trailing nulls trimmed
  let end = fields.length;
  while (end > 0 && (fields[end - 1] === null || fields[end - 1] === undefined)) end--;
  const items = [];
  for (let i = 0; i < end; i++) items.push(fields[i] === null || fields[i] === undefined ? [0x40] : fields[i]);
  return dkRtEncList(items);
}
function dkRtPerformative(code, fields) {
  return dkRtEncDescribed(code, dkRtListBytes(fields));
}
export function dkRtFrame(channel, bodyBytes, type = 0) {
  const size = 8 + bodyBytes.length;
  return new Uint8Array([
    (size >>> 24) & 0xff, (size >>> 16) & 0xff, (size >>> 8) & 0xff, size & 0xff,
    2, type, (channel >> 8) & 0xff, channel & 0xff,
    ...bodyBytes,
  ]);
}
export function dkRtProtocolHeader(protocolId) {
  return new Uint8Array([0x41, 0x4d, 0x51, 0x50, protocolId, 1, 0, 0]); // "AMQP", id, 1.0.0
}

// Streaming frame decoder: feed bytes, get back whole frames.
// Protocol headers are NOT frames — the session peels those
// itself during the handshake stages.
export class DkRtFrameDecoder {
  constructor() { this.buf = new Uint8Array(0); }
  push(chunk) {
    if (chunk && chunk.length) {
      const merged = new Uint8Array(this.buf.length + chunk.length);
      merged.set(this.buf, 0);
      merged.set(chunk, this.buf.length);
      this.buf = merged;
    }
    const frames = [];
    for (;;) {
      const f = this.tryParse();
      if (!f) break;
      frames.push(f);
    }
    return frames;
  }
  tryParse() {
    const b = this.buf;
    if (b.length < 8) return null;
    const size = ((b[0] << 24) | (b[1] << 16) | (b[2] << 8) | b[3]) >>> 0;
    if (size < 8) throw new DkRtAmqpDecodeError('amqp: frame size < 8');
    if (b.length < size) return null;
    const doff = b[4];
    const type = b[5];
    const channel = (b[6] << 8) | b[7];
    const body = b.subarray(doff * 4, size);
    this.buf = b.subarray(size);
    if (size === 8) return { type, channel, empty: true, performative: null, payload: new Uint8Array(0) };
    // A frame whose body does not open with a described
    // performative is a bare continuation of a multi-frame
    // transfer (the performative rode the first frame; the
    // assembled message's own self-delimiting structure marks
    // completion — see DkAmqpSession).
    let perf = null;
    let used = 0;
    try {
      const [v, u] = dkRtDecodeValue(body, 0);
      if (v && typeof v.desc === 'number') { perf = v; used = u; }
    } catch (e) { /* not a performative — continuation */ }
    if (!perf) return { type, channel, empty: false, performative: null, continuation: true, payload: body };
    return { type, channel, empty: false, performative: perf, payload: body.subarray(used) };
  }
}

// Performative field access (decoded performative = { desc, value: [...] }).
export function dkRtPerfCode(frame) {
  return frame && frame.performative && typeof frame.performative.desc === 'number' ? frame.performative.desc : null;
}
export function dkRtPerfFields(frame) {
  return frame && frame.performative && Array.isArray(frame.performative.value) ? frame.performative.value : [];
}

// --- performative builders (fields per AMQP 1.0 §3.2) ---
// Open, field-for-field the AMQPNetLite connection default:
// idle-time-out is ABSENT (not 0) — AMQPNetLite's standard flow
// omits the field entirely. We advertised 300000 ms through the
// parity round (bd49179); it was the last single-variable delta
// against the known-good client while the broker still never
// answered our CBS begin, so this A/B removes the field outright
// (idleTimeOut stays settable for tests/diagnostics; a null value
// trims the trailing field in dkRtListBytes). Our own heartbeat
// sending keys off the PEER's idle-time-out (peerIdleMs), never
// off the value we advertise, so omitting it changes nothing
// locally.
export function dkRtBuildOpen({ containerId, hostname, maxFrameSize = DK_RT_MAX_FRAME, channelMax = DK_RT_CHANNEL_MAX, idleTimeOut = null }) {
  return dkRtPerformative(DK_RT_PERF.open, [
    dkRtEncStr(containerId), dkRtEncStr(hostname), dkRtEncUint(maxFrameSize), [0x60, (channelMax >> 8) & 0xff, channelMax & 0xff],
    idleTimeOut === null || idleTimeOut === undefined ? null : dkRtEncUint(idleTimeOut),
  ]);
}
// Begin, field-for-field the AMQPNetLite session default (the
// library in Vejdirektoratet's own sample tool — the known-good
// flow against this broker): remote-channel absent on the first
// begin, next-outgoing-id = uint.MaxValue - 2 (AMQPNetLite's
// deliberate wrap-exercising start value), windows 2048/2048 and
// handle-max 1023 (MaxLinksPerSession - 1) SENT EXPLICITLY.
// Our earlier begin (next-outgoing-id 1, windows 1024, no
// handle-max) was spec-legal but is the one frame the live
// broker deterministically never answered (spikes 2026-12-19:
// trace ends at cbs-begin-sent, bytesReceived frozen, no socket
// error) — parity with the proven client is the correction.
export function dkRtBuildBegin({ remoteChannel = null, nextOutgoingId = DK_RT_FIRST_OUTGOING_ID, incomingWindow = 2048, outgoingWindow = 2048, handleMax = DK_RT_HANDLE_MAX }) {
  return dkRtPerformative(DK_RT_PERF.begin, [
    remoteChannel === null ? null : [0x60, (remoteChannel >> 8) & 0xff, remoteChannel & 0xff],
    dkRtEncUint(nextOutgoingId), dkRtEncUint(incomingWindow), dkRtEncUint(outgoingWindow),
    handleMax === null ? null : dkRtEncUint(handleMax),
  ]);
}
export function dkRtBuildSource(address) {
  return dkRtEncDescribed(DK_RT_PERF.source, dkRtListBytes([dkRtEncStr(address)]));
}
export function dkRtBuildTarget(address) {
  return dkRtEncDescribed(DK_RT_PERF.target, dkRtListBytes([dkRtEncStr(address)]));
}
// Attach. settle modes are deliberately omitted (null) — the
// sample tool leaves AMQPNetLite's defaults in place too, and
// the broker's defaults (snd mixed / rcv first) accept our
// settled dispositions.
export function dkRtBuildAttach({ name, handle, role, source = null, target = null, initialDeliveryCount = null }) {
  return dkRtPerformative(DK_RT_PERF.attach, [
    dkRtEncStr(name), dkRtEncUint(handle), role ? [0x41] : [0x42], null, null, source, target,
    null, null, initialDeliveryCount === null ? null : dkRtEncUint(initialDeliveryCount),
  ]);
}
export function dkRtEncSymArray(symbols) {
  const parts = [];
  let size = 2; // count byte + constructor byte
  for (const s of symbols) {
    const b = new TextEncoder().encode(String(s));
    parts.push(b);
    size += 1 + b.length;
  }
  const out = [0xe0, size, symbols.length, 0xa3];
  for (const b of parts) out.push(b.length, ...b);
  return out;
}
export function dkRtBuildSaslMechanisms(mechanisms) {
  return dkRtEncDescribed(DK_RT_PERF.saslMechanisms, dkRtEncList([dkRtEncSymArray(mechanisms)]));
}
export function dkRtBuildSaslOutcome(code) {
  return dkRtEncDescribed(DK_RT_PERF.saslOutcome, dkRtEncList([[0x50, code & 0xff]]));
}
export function dkRtBuildFlow({ nextIncomingId, incomingWindow, nextOutgoingId, outgoingWindow, handle = null, deliveryCount = null, linkCredit = null }) {
  return dkRtPerformative(DK_RT_PERF.flow, [
    dkRtEncUint(nextIncomingId), dkRtEncUint(incomingWindow), dkRtEncUint(nextOutgoingId), dkRtEncUint(outgoingWindow),
    handle === null ? null : dkRtEncUint(handle),
    deliveryCount === null ? null : dkRtEncUint(deliveryCount),
    linkCredit === null ? null : dkRtEncUint(linkCredit),
  ]);
}
export function dkRtBuildTransfer({ handle, deliveryId, deliveryTag, settled = false, more = false }) {
  return dkRtPerformative(DK_RT_PERF.transfer, [
    dkRtEncUint(handle), dkRtEncUint(deliveryId), dkRtEncBin(deliveryTag), [0x43], // message-format 0 (uint0)
    settled ? [0x41] : null, more ? [0x41] : null,
  ]);
}
export function dkRtBuildDisposition({ roleReceiver = true, first, last = null, settled = true, stateCode = DK_RT_PERF.accepted }) {
  return dkRtPerformative(DK_RT_PERF.disposition, [
    roleReceiver ? [0x41] : [0x42], dkRtEncUint(first),
    last === null || last === first ? null : dkRtEncUint(last),
    settled ? [0x41] : [0x42],
    dkRtEncDescribed(stateCode, dkRtEncList([])),
  ]);
}
export function dkRtBuildDetach({ handle, closed = true }) {
  return dkRtPerformative(DK_RT_PERF.detach, [dkRtEncUint(handle), closed ? [0x41] : [0x42]]);
}
export function dkRtBuildEnd() { return dkRtPerformative(DK_RT_PERF.end, []); }
export function dkRtBuildClose() { return dkRtPerformative(DK_RT_PERF.close, []); }
export function dkRtBuildSaslInit({ mechanism = 'ANONYMOUS', hostname = null }) {
  // initial-response omitted: AMQPNetLite's ANONYMOUS profile
  // sends none either (spike-verify item — if the broker
  // rejects it, an empty binary response is a one-line change).
  return dkRtEncDescribed(DK_RT_PERF.saslInit, dkRtListBytes([
    dkRtEncSym(mechanism), null, hostname ? dkRtEncStr(hostname) : null,
  ]));
}

// --- AMQP message assembly/parsing (CBS + data bodies) ---
// Build a message: properties (message-id, reply-to),
// application-properties map, and one amqp-value or data body.
export function dkRtBuildMessage({ messageId = null, replyTo = null, appProps = null, value = null, data = null }) {
  const parts = [];
  if (messageId !== null || replyTo !== null) {
    const props = [null, null, null, null, null];
    if (messageId !== null) props[0] = dkRtEncodeValue(messageId);
    if (replyTo !== null) props[4] = dkRtEncodeValue(replyTo);
    parts.push(dkRtEncDescribed(DK_RT_PERF.msgProperties, dkRtListBytes(props)));
  }
  if (appProps) {
    const pairs = [];
    for (const [k, v] of appProps) pairs.push(dkRtEncStr(k), dkRtEncodeValue(v));
    parts.push(dkRtEncDescribed(DK_RT_PERF.msgAppProperties, dkRtEncMap(pairs)));
  }
  if (data !== null && data !== undefined) parts.push(dkRtEncDescribed(DK_RT_PERF.msgData, dkRtEncBin(data)));
  else if (value !== null && value !== undefined) parts.push(dkRtEncDescribed(DK_RT_PERF.msgValue, dkRtEncodeValue(value)));
  const out = [];
  for (const p of parts) out.push(...p);
  return new Uint8Array(out);
}

// Parse a message body (the bytes after a transfer performative):
// returns { properties: [...]|null, appProps: Map|null, body: Uint8Array }.
// Data sections concatenate; an amqp-value string is UTF-8-encoded
// into the body (the sample tool reads the body as bytes either way).
export function dkRtParseMessage(bytes) {
  let properties = null;
  let appProps = null;
  const chunks = [];
  let off = 0;
  while (off < bytes.length) {
    const [section, next] = dkRtDecodeValue(bytes, off);
    if (!section || typeof section.desc !== 'number') break;
    off = next;
    if (section.desc === DK_RT_PERF.msgProperties) properties = section.value;
    else if (section.desc === DK_RT_PERF.msgAppProperties) appProps = section.value;
    else if (section.desc === DK_RT_PERF.msgData && section.value instanceof Uint8Array) chunks.push(section.value);
    else if (section.desc === DK_RT_PERF.msgValue) {
      if (typeof section.value === 'string') chunks.push(new TextEncoder().encode(section.value));
      else if (section.value instanceof Uint8Array) chunks.push(section.value);
    }
    // header/annotations/footer sections are skipped by construction
  }
  let total = 0;
  for (const c of chunks) total += c.length;
  const body = new Uint8Array(total);
  let o = 0;
  for (const c of chunks) { body.set(c, o); o += c.length; }
  return { properties, appProps, body, bytesConsumed: off };
}

// ---------- Entra ID token (client credentials) ----------
// Mirrors the sample tool's GetToken exactly. The client secret
// is passed in by the DO from its env and never logged; errors
// are classified by HTTP status only — response bodies (which
// could echo request material) are never read into messages.
export async function dkRtFetchEntraToken({ tenantId, clientId, clientSecret }, fetchImpl) {
  const url = `https://login.microsoftonline.com/${encodeURIComponent(tenantId)}/oauth2/v2.0/token`;
  const form = new URLSearchParams({
    grant_type: 'client_credentials',
    client_id: clientId,
    client_secret: clientSecret,
    scope: 'https://servicebus.azure.net/.default',
  });
  let res;
  try {
    res = await fetchImpl(url, {
      method: 'POST',
      headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
      body: form.toString(),
    });
  } catch (e) {
    const err = new Error('dk-token: network error');
    err.code = 'token_network';
    throw err;
  }
  if (!res || !res.ok) {
    const err = new Error(`dk-token: HTTP ${res ? res.status : 'no response'}`);
    err.code = `token_http_${res ? res.status : 0}`;
    throw err;
  }
  let doc;
  try { doc = await res.json(); } catch (e) {
    const err = new Error('dk-token: unparseable response');
    err.code = 'token_shape';
    throw err;
  }
  const token = doc && typeof doc.access_token === 'string' ? doc.access_token : null;
  if (!token) {
    const err = new Error('dk-token: no access_token in response');
    err.code = 'token_shape';
    throw err;
  }
  // Expiry from the JWT's own exp claim (the sample reads the
  // same claim for display); expires_in is the fallback.
  let expiresAtMs = Date.now() + (Number(doc.expires_in) > 0 ? Number(doc.expires_in) * 1000 : 3600_000);
  try {
    const payload = token.split('.')[1];
    if (payload) {
      let b64 = payload.replace(/-/g, '+').replace(/_/g, '/');
      while (b64.length % 4) b64 += '=';
      const json = JSON.parse(new TextDecoder('utf-8').decode(Uint8Array.from(atob(b64), c => c.charCodeAt(0))));
      if (Number.isFinite(json.exp)) expiresAtMs = json.exp * 1000;
    }
  } catch (e) { /* keep the expires_in fallback */ }
  return { token, expiresAtMs };
}

// ---------- SIRI-ET extraction ----------
// The parser is a tolerant tag scanner, not an XML DOM: DO CPU
// is scarce, messages can carry many journeys, and the honesty
// rules only need a small, well-defined field set. Unknown
// elements are ignored; a missing optional field degrades that
// call to "no update", never to an invented time. Namespace
// prefixes are tolerated (<siri:EstimatedCall> and
// <EstimatedCall> both match). What the portal metadata promises
// (checked 2026-12-19): one XML document per message, updates
// for one or several journeys per message, data matched with
// Rejseplanen Plandata — so StopPointRefs should be Rejseplanen
// stop numbers and Aimed times the published timetable's.
function dkRtXmlDecode(s) {
  return String(s)
    .replace(/<!\[CDATA\[([\s\S]*?)\]\]>/g, '$1')
    .replace(/&#x([0-9a-fA-F]+);/g, (_, h) => String.fromCodePoint(parseInt(h, 16)))
    .replace(/&#(\d+);/g, (_, d) => String.fromCodePoint(parseInt(d, 10)))
    .replace(/&lt;/g, '<').replace(/&gt;/g, '>')
    .replace(/&quot;/g, '"').replace(/&apos;/g, "'")
    .replace(/&amp;/g, '&');
}
// First <tag>text</tag> in a chunk (prefix-tolerant), decoded.
function dkRtXmlField(chunk, tag) {
  const re = new RegExp(`<(?:[A-Za-z0-9_.-]+:)?${tag}(?:\\s[^>]*)?>([^<]*)</(?:[A-Za-z0-9_.-]+:)?${tag}>`);
  const m = re.exec(chunk);
  return m ? dkRtXmlDecode(m[1]).trim() : null;
}
function dkRtXmlTimeMs(chunk, tag) {
  const raw = dkRtXmlField(chunk, tag);
  if (!raw) return null;
  const ms = Date.parse(raw);
  return Number.isFinite(ms) ? ms : null;
}
function dkRtXmlBool(chunk, tag) {
  const raw = dkRtXmlField(chunk, tag);
  return raw === 'true' || raw === '1';
}
// Split a document into blocks that start at each open tag of
// `tag` (journeys, then calls inside a journey). Blocks run to
// the next sibling open tag or the end of the parent chunk —
// SIRI journeys/calls never nest inside themselves, so this is
// exact for well-formed feeds and harmless for odd ones.
function dkRtXmlBlocks(text, tag) {
  const re = new RegExp(`<(?:[A-Za-z0-9_.-]+:)?${tag}(?:\\s[^>]*)?>`, 'g');
  const starts = [];
  let m;
  while ((m = re.exec(text)) !== null) starts.push(m.index);
  const blocks = [];
  for (let i = 0; i < starts.length; i++) {
    blocks.push(text.slice(starts[i], i + 1 < starts.length ? starts[i + 1] : text.length));
  }
  return blocks;
}

// Cheap freshness probe used BEFORE a full parse: the DO
// settles-and-drops a message whose ResponseTimestamp is older
// than DK_RT_STALE_MS without spending CPU on its journeys.
export function dkRtSiriResponseTs(xmlText) {
  if (typeof xmlText !== 'string') return null;
  return dkRtXmlTimeMs(xmlText.slice(0, 4096), 'ResponseTimestamp');
}

// Parse one SIRI-ET document into update records (one per call
// that carries usable departure information):
//   { stop (raw StopPointRef), stopNorm, aimedMs, expectedMs,
//     cancelled, track, line, lineKey, journeyRef, destination,
//     recordedAtMs, dataset }
// expectedMs is null when the feed gives no prediction for the
// call (the update may still carry a cancellation or a platform
// change). Calls with neither an aimed time nor a cancellation
// are skipped — there is nothing honest to join.
export function parseDkSiriEt(xmlText, { dataset = null, nowMs = Date.now() } = {}) {
  const updates = [];
  if (typeof xmlText !== 'string' || !xmlText.includes('EstimatedVehicleJourney')) {
    return { responseTsMs: dkRtSiriResponseTs(xmlText), updates };
  }
  const responseTsMs = dkRtSiriResponseTs(xmlText);
  for (const journey of dkRtXmlBlocks(xmlText, 'EstimatedVehicleJourney')) {
    // Journey head: everything before the first call — carries
    // the journey-level identity, line and cancellation.
    const firstCall = journey.search(/<(?:[A-Za-z0-9_.-]+:)?(?:EstimatedCall|RecordedCall)(?:\s[^>]*)?>/);
    const head = firstCall >= 0 ? journey.slice(0, firstCall) : journey;
    const recordedAtMs = dkRtXmlTimeMs(head, 'RecordedAtTime') ?? responseTsMs ?? nowMs;
    const line = dkRtXmlField(head, 'PublishedLineName') || dkRtXmlField(head, 'LineRef') || '';
    const journeyRef = dkRtXmlField(head, 'DatedVehicleJourneyRef');
    const journeyCancelled = dkRtXmlBool(head, 'Cancellation');
    const journeyDestination = dkRtXmlField(head, 'DestinationName');
    for (const kind of ['EstimatedCall', 'RecordedCall']) {
      for (const call of dkRtXmlBlocks(journey, kind)) {
        const stop = dkRtXmlField(call, 'StopPointRef');
        if (!stop) continue;
        const aimedMs = dkRtXmlTimeMs(call, 'AimedDepartureTime') ?? dkRtXmlTimeMs(call, 'AimedArrivalTime');
        const expectedMs = dkRtXmlTimeMs(call, 'ExpectedDepartureTime') ?? dkRtXmlTimeMs(call, 'ExpectedArrivalTime')
          ?? dkRtXmlTimeMs(call, 'ActualDepartureTime') ?? dkRtXmlTimeMs(call, 'ActualArrivalTime');
        const cancelled = journeyCancelled || dkRtXmlBool(call, 'Cancellation');
        if (aimedMs === null) continue; // cannot place it on any board
        if (expectedMs === null && !cancelled) continue; // no prediction, no cancellation — nothing new
        const track = dkRtXmlField(call, 'DeparturePlatformName') || dkRtXmlField(call, 'ArrivalPlatformName');
        const destination = dkRtXmlField(call, 'DestinationName') || dkRtXmlField(call, 'DestinationDisplay') || journeyDestination;
        updates.push({
          stop,
          stopNorm: dkRtNormaliseStopId(stop),
          aimedMs,
          expectedMs,
          cancelled,
          track: track || null,
          line,
          lineKey: dkRtLineKey(line),
          journeyRef,
          destination: destination || null,
          recordedAtMs,
          dataset,
        });
      }
    }
  }
  return { responseTsMs, updates };
}

// ---------- update cache ----------
// Latest update per join key (stop|aimed minute|line). Newest
// RecordedAtTime wins; an update whose aimed time is already
// hours past never enters; the whole cache serialises to one
// JSON blob for the DO's eviction checkpoint (Waltti pattern).
export function createDkRtCache() {
  const byKey = new Map(); // joinKey -> update
  const keyOf = (u) => dkRtJoinKey(u.stop, u.aimedMs, u.line);
  return {
    ingest(update, nowMs = Date.now()) {
      if (!update || update.stopNorm == null || update.aimedMs == null) return false;
      // Outside the service window the update can never join a
      // board anyone is shown (boards span today, updates are
      // published from ~1 h before departure).
      if (update.aimedMs < nowMs - 3 * 3600_000 || update.aimedMs > nowMs + 30 * 3600_000) return false;
      const key = keyOf(update);
      if (!key) return false;
      const prev = byKey.get(key);
      if (prev && prev.recordedAtMs > update.recordedAtMs) return false; // out-of-order delivery
      byKey.set(key, update);
      if (byKey.size > DK_RT_CACHE_MAX) {
        // Prune the earliest-aimed entries — they expire first.
        const sorted = [...byKey.entries()].sort((a, b) => a[1].aimedMs - b[1].aimedMs);
        for (let i = 0; i < sorted.length && byKey.size > DK_RT_CACHE_MAX; i++) byKey.delete(sorted[i][0]);
      }
      return true;
    },
    // All live updates for one normalised stop id.
    query(stopNorm, nowMs = Date.now()) {
      const out = [];
      for (const u of byKey.values()) {
        if (u.stopNorm !== stopNorm) continue;
        if (u.aimedMs < nowMs - 15 * 60000) continue; // long departed — no board shows it
        out.push(u);
      }
      out.sort((a, b) => a.aimedMs - b.aimedMs);
      return out;
    },
    prune(nowMs = Date.now()) {
      for (const [k, u] of byKey) {
        if (u.aimedMs < nowMs - 3 * 3600_000 || u.aimedMs > nowMs + 30 * 3600_000) byKey.delete(k);
      }
    },
    size() { return byKey.size; },
    clear() { byKey.clear(); },
    serialise() { return [...byKey.values()]; },
    restore(updates, nowMs = Date.now()) {
      let n = 0;
      for (const u of updates || []) if (this.ingest(u, nowMs)) n++;
      return n;
    },
  };
}

// ---------- AMQP session ----------
// One connection, two sessions (CBS on channel 1, data on
// channel 2 — the sample tool's order), one receiver link per
// configured subscription. Transport contract mirrors Waltti's:
//   { send(Uint8Array), close(), setHandlers({ onOpen, onBytes, onClose }) }
// except the factory may return a Promise (a TLS socket connect
// is async). All protocol facts follow the sample tool (see the
// header): SASL ANONYMOUS, CBS put-token per topic with name
// amqps://<host>/<topic>, receiver source
// <topic>/subscriptions/<guid>, accept-after-parse settlement.
const DK_RT_CBS_REPLY_TO = 'http://localhost';
const DK_RT_CBS_LINK_NAME = 'ServiceBus.Cbs:receiver-link'; // the sample's receiver link name, kept verbatim

export class DkAmqpSession {
  constructor({ transportFactory, cache, host = DK_RT_HOST_DEFAULT, port = DK_RT_PORT, subscriptions = [], tokenProvider = null, containerId = 'reskoll-dk-realtime' }) {
    this.transportFactory = transportFactory;
    this.cache = cache;
    this.host = host;
    this.port = port;
    this.subscriptions = subscriptions;
    this.tokenProvider = tokenProvider;
    this.containerId = containerId;
    this.state = 'idle'; // idle | connecting | ready
    this.phase = 'none'; // sasl-header | sasl | amqp-header | amqp
    // Handshake visibility (added after the 2026-12-19 live
    // spike stalled at connect_timeout with no way to tell
    // WHERE): every completed step of the chain — socket open,
    // SASL header/mechanisms/init/outcome, AMQP header, open,
    // begins, attaches, CBS credit, put-tokens — is noted with
    // its timestamp in a small ring, and /status exposes the
    // last step, the trace and the byte counters. Steps are
    // static strings + dataset ids only: never the token, never
    // the secret.
    this.lastStep = 'none';
    this.lastStepAt = 0;
    this.trace = []; // [{ step, at }] — last 32 steps
    this.bytesReceived = 0;
    this.bytesSent = 0;
    this.lastSocketError = null; // last transport-level error text (socket/TLS), truncated
    this.transport = null;
    this.decoder = null;
    this.hdrBuf = new Uint8Array(0);
    this.connectStartedAt = 0;
    this.connectedSince = 0;
    this.nextConnectAt = 0;
    this.lastSentAt = 0;
    this.lastReceivedAt = 0;
    this.peerIdleMs = 240_000;
    this.token = null; // { value, expiresAtMs }
    this.tokenPromise = null;
    this.tokenRefreshing = false;
    // Sessions: ourCh -> { ourCh, peerCh, peerNextOut, received }
    this.sessions = new Map();
    this.cbsCh = 1;
    this.dataCh = 2;
    // Links by name: { name, kind, sessionCh, handle, peerHandle,
    //   initialDeliveryCount, received, receivedSinceFlow,
    //   sentCount, creditBase, creditLimit, dataset, topic }
    this.links = new Map();
    this.inflight = new Map(); // sessionCh|peerHandle|deliveryId -> { link, chunks: [] }
    this.openContinuation = null; // the one multi-frame delivery awaiting bare continuation frames
    this.cbsQueue = [];
    this.cbsPending = null; // { topic }
    this.cbsDone = false;
    this.cbsBeginSent = false; // CBS begin waits for the peer's open (see onAmqpReady)
    this.outDeliverySeq = 0;
    this.stats = {
      connects: 0, messagesReceived: 0, updatesIngested: 0,
      droppedStale: 0, droppedUnparseable: 0, putTokens: 0,
      lastMessageAt: 0, lastError: null,
    };
    this.datasetStats = new Map(); // dataset -> { messages, lastMessageAt }
    for (const s of subscriptions) this.datasetStats.set(s.dataset, { messages: 0, lastMessageAt: 0 });
  }
  get connected() { return this.state === 'ready'; }
  // Record one completed handshake/session step. `detail` is a
  // dataset id or a static classifier — never credential or
  // token material.
  note(step, nowMs = Date.now(), detail = null) {
    const label = detail ? `${step}:${detail}` : step;
    this.lastStep = label;
    this.lastStepAt = nowMs;
    this.trace.push({ step: label, at: nowMs });
    if (this.trace.length > 32) this.trace.splice(0, this.trace.length - 32);
  }
  sessionRec(ourCh) {
    if (!this.sessions.has(ourCh)) {
      // nextOut: the transfer-id our next outgoing transfer on
      // this session will carry. It starts where our begin
      // declares (AMQPNetLite parity) and advances mod 2^32 —
      // flow frames quote it, so it must never drift from the
      // delivery ids actually sent.
      this.sessions.set(ourCh, { ourCh, peerCh: null, peerNextOut: null, received: 0, nextOut: DK_RT_FIRST_OUTGOING_ID });
    }
    return this.sessions.get(ourCh);
  }
  sendRaw(bytes, nowMs) {
    if (!this.transport) return;
    this.transport.send(bytes);
    this.bytesSent += bytes.length;
    this.lastSentAt = nowMs != null ? nowMs : Date.now();
  }
  sendFrame(channel, bodyBytes, nowMs, frameType = 0) {
    this.sendRaw(dkRtFrame(channel, bodyBytes, frameType), nowMs);
  }
  sendPerformative(channel, code, fields, nowMs) {
    this.sendFrame(channel, dkRtPerformative(code, fields), nowMs);
  }

  ensureConnected(nowMs = Date.now()) {
    if (this.state !== 'idle') return;
    if (nowMs < this.nextConnectAt) return;
    if (!this.subscriptions.length || !this.tokenProvider) return;
    this.state = 'connecting';
    this.phase = 'sasl-header';
    this.hdrBuf = new Uint8Array(0);
    this.decoder = new DkRtFrameDecoder();
    this.sessions = new Map();
    this.links = new Map();
    this.inflight = new Map();
    this.openContinuation = null;
    this.cbsQueue = this.subscriptions.map(s => s.topic); // seeded once per connection
    this.cbsPending = null;
    this.cbsDone = false;
    this.cbsBeginSent = false;
    this.connectStartedAt = nowMs;
    this.lastSocketError = null;
    this.note('connect-start', nowMs);
    let p;
    try {
      p = this.transportFactory(this.host, this.port);
    } catch (e) {
      this.stats.lastError = 'transport_factory';
      this.lastSocketError = dkRtSocketErrorText(e);
      this.handleDrop(nowMs);
      return;
    }
    Promise.resolve(p).then((transport) => {
      if (this.state !== 'connecting' || this.transport) { try { transport.close(); } catch (e) { /* not ours */ } return; }
      this.transport = transport;
      this.note('transport-ready', Date.now());
      transport.setHandlers({
        onOpen: () => {
          // The transport fires onOpen only once the socket
          // (incl. TLS) is established — see the factory.
          this.note('socket-open', Date.now());
          try {
            this.sendRaw(dkRtProtocolHeader(3), Date.now()); // SASL header first (AMQPNetLite's flow)
            this.note('sasl-header-sent', Date.now());
          } catch (e) { this.handleDrop(Date.now()); }
        },
        onBytes: (bytes) => this.handleBytes(bytes),
        onClose: (err) => {
          if (err) this.lastSocketError = dkRtSocketErrorText(err);
          if (this.transport === transport) this.handleDrop(Date.now());
        },
      });
    }).catch((e) => {
      this.stats.lastError = 'transport_connect';
      this.lastSocketError = dkRtSocketErrorText(e);
      this.handleDrop(Date.now());
    });
  }

  // Byte pump: peels the two 8-byte protocol headers at their
  // handshake stages, then feeds the frame decoder.
  handleBytes(bytes, nowMs = Date.now()) {
    this.lastReceivedAt = nowMs;
    this.bytesReceived += bytes.length;
    let rest = bytes;
    if (this.phase === 'sasl-header' || this.phase === 'amqp-header') {
      const merged = new Uint8Array(this.hdrBuf.length + rest.length);
      merged.set(this.hdrBuf, 0);
      merged.set(rest, this.hdrBuf.length);
      if (merged.length < 8) { this.hdrBuf = merged; return; }
      const head = merged.subarray(0, 8);
      const isAmqp = head[0] === 0x41 && head[1] === 0x4d && head[2] === 0x51 && head[3] === 0x50;
      if (!isAmqp) { this.stats.lastError = 'bad_protocol_header'; this.handleDrop(nowMs); return; }
      rest = merged.subarray(8);
      this.hdrBuf = new Uint8Array(0);
      if (this.phase === 'sasl-header') { this.phase = 'sasl'; this.note('sasl-header-received', nowMs); }
      else { this.phase = 'amqp'; this.note('amqp-header-received', nowMs); this.onAmqpReady(nowMs); }
      if (!rest.length) return;
    }
    let frames;
    try { frames = this.decoder.push(rest); } catch (e) { this.stats.lastError = 'frame_decode'; this.handleDrop(nowMs); return; }
    for (const frame of frames) {
      if (frame.empty) continue; // heartbeat
      if (frame.continuation) { this.handleContinuation(frame, nowMs); continue; }
      if (frame.type === 1) this.handleSaslFrame(frame, nowMs);
      else this.handleAmqpFrame(frame, nowMs);
      if (this.state === 'idle') return; // dropped mid-batch
    }
  }

  // Bare continuation of a multi-frame transfer: append to the
  // one open slot on that channel; the delivery completes when
  // the assembled bytes parse as a whole AMQP message with a
  // body (SIRI data / CBS value are self-delimiting).
  handleContinuation(frame, nowMs) {
    const open = this.openContinuation;
    if (!open || open.sessionCh !== frame.channel) return; // unattributable — drop
    open.chunks.push(frame.payload);
    let total = 0;
    for (const c of open.chunks) total += c.length;
    const body = new Uint8Array(total);
    let o = 0;
    for (const c of open.chunks) { body.set(c, o); o += c.length; }
    let complete = false;
    try {
      const probe = dkRtParseMessage(body);
      complete = probe.bytesConsumed === body.length && probe.body.length > 0;
    } catch (e) { complete = false; }
    if (!complete) return;
    this.openContinuation = null;
    this.inflight.delete(open.key);
    if (open.link.kind === 'cbs-receiver') this.handleCbsResponse(body, nowMs);
    else if (open.link.kind === 'data-receiver') this.handleDataMessage(open.link, open.deliveryId, body, nowMs);
  }

  handleSaslFrame(frame, nowMs) {
    const code = dkRtPerfCode(frame);
    if (code === DK_RT_PERF.saslMechanisms) {
      // The mechanism list (an array of symbols) does not change
      // our answer: ANONYMOUS is the profile the guide's stack
      // uses — CBS carries the real auth.
      this.note('sasl-mechanisms', nowMs);
      try {
        this.sendFrame(0, dkRtBuildSaslInit({ hostname: this.host }), nowMs, 1); // SASL frames carry type 1
        this.note('sasl-init-sent', nowMs);
      } catch (e) { this.handleDrop(nowMs); }
    } else if (code === DK_RT_PERF.saslOutcome) {
      const fields = dkRtPerfFields(frame);
      const outcomeCode = fields.length ? fields[0] : null;
      if (outcomeCode === 0) {
        this.note('sasl-outcome-ok', nowMs);
        this.phase = 'amqp-header';
        try {
          this.sendRaw(dkRtProtocolHeader(0), nowMs);
          this.note('amqp-header-sent', nowMs);
        } catch (e) { this.handleDrop(nowMs); }
      } else {
        this.stats.lastError = `sasl_outcome_${outcomeCode}`;
        this.handleDrop(nowMs);
      }
    }
  }

  onAmqpReady(nowMs) {
    // AMQP header exchanged: send our open ONLY. The CBS
    // session's begin waits until the peer's open has been
    // received (handleAmqpFrame): AMQP 1.0 permits pipelining
    // begin with open, but the live broker never answered a
    // begin sent that way — the 2026-12-19 spike froze
    // deterministically right after the broker's open, the
    // pipelined cbs-begin unanswered (bytesReceived stuck,
    // no socket error). The data session's begin needs no
    // such gate: it is sent from pumpCbs only after every
    // put-token response, long after the peer's open.
    this.sendFrame(0, dkRtBuildOpen({ containerId: this.containerId, hostname: this.host }), nowMs);
    this.note('open-sent', nowMs);
  }

  handleAmqpFrame(frame, nowMs) {
    const code = dkRtPerfCode(frame);
    const fields = dkRtPerfFields(frame);
    if (frame.channel === 0) {
      if (code === DK_RT_PERF.open) {
        this.note('open-received', nowMs);
        const idle = fields[4];
        if (Number.isFinite(idle) && idle > 0) this.peerIdleMs = idle;
        // Peer's open is in: only NOW may the CBS session
        // begin (see onAmqpReady — a begin pipelined with our
        // open is never answered by this broker). The session
        // record must exist before the begin goes out — the
        // peer's begin reply is matched against it.
        if (!this.cbsBeginSent) {
          this.cbsBeginSent = true;
          this.sessionRec(this.cbsCh);
          try {
            this.sendFrame(this.cbsCh, dkRtBuildBegin({}), nowMs);
            this.note('cbs-begin-sent', nowMs);
          } catch (e) { this.handleDrop(nowMs); }
        }
      } else if (code === DK_RT_PERF.close) {
        this.stats.lastError = 'peer_close';
        this.handleDrop(nowMs);
      }
      return;
    }
    // Session frames: find the session by the PEER's channel.
    let rec = null;
    for (const s of this.sessions.values()) if (s.peerCh === frame.channel) rec = s;
    if (code === DK_RT_PERF.begin) {
      const remoteChannel = fields[0];
      const target = this.sessions.get(remoteChannel);
      if (target) {
        target.peerCh = frame.channel;
        target.peerNextOut = fields[1];
        rec = target;
        if (target.ourCh === this.cbsCh) { this.note('cbs-begin-received', nowMs); this.attachCbsLinks(nowMs); }
        else if (target.ourCh === this.dataCh) { this.note('data-begin-received', nowMs); this.attachDataLinks(nowMs); }
      }
      return;
    }
    if (!rec) return;
    switch (code) {
      case DK_RT_PERF.attach: {
        const name = fields[0];
        const link = this.links.get(name);
        if (!link) return;
        link.peerHandle = fields[1];
        // initial-delivery-count is attach field 9 (AMQP 1.0
        // §3.2.3) — this read field 11 (offered-capabilities)
        // until 2026-12-19, which left the count at its 0
        // default; harmless while brokers start at 0, wrong in
        // general, and it feeds the flow delivery-count math.
        if (fields[9] != null) link.initialDeliveryCount = fields[9];
        if (link.kind === 'cbs-receiver') {
          this.note('cbs-receiver-attached', nowMs);
          this.sendLinkFlow(link, 10, nowMs);
          link.ready = true;
          this.pumpCbs(nowMs);
        } else if (link.kind === 'data-receiver') {
          this.note('data-attached', nowMs, link.dataset);
          this.sendLinkFlow(link, DK_RT_LINK_CREDIT, nowMs);
          link.ready = true;
          const ds = this.datasetStats.get(link.dataset);
          if (ds) ds.attached = true;
          this.maybeReady(nowMs);
        } else if (link.kind === 'cbs-sender') {
          this.note('cbs-sender-attached', nowMs);
          link.ready = true;
          this.pumpCbs(nowMs);
        }
        return;
      }
      case DK_RT_PERF.flow: {
        // A flow about a link carries the handle the SENDER of
        // the flow assigned to it — for the peer's flows that is
        // the link's peerHandle. A flow addressed to our CBS
        // sender link is the broker granting us send credit;
        // flows about our receiver links (echo/drain) need none.
        const handle = fields[4];
        if (handle != null) {
          for (const link of this.links.values()) {
            if (link.sessionCh !== rec.ourCh || link.peerHandle !== handle) continue;
            if (link.kind === 'cbs-sender') {
              const base = fields[5] != null ? fields[5] : (link.initialDeliveryCount || 0);
              const credit = fields[6] != null ? fields[6] : 0;
              link.creditAvailable = base + credit - link.sentCount;
              if (link.creditAvailable > 0) this.note('cbs-credit', nowMs);
              this.pumpCbs(nowMs);
            }
            return;
          }
        }
        return;
      }
      case DK_RT_PERF.transfer: {
        let link = null;
        for (const l of this.links.values()) {
          if (l.sessionCh === rec.ourCh && l.peerHandle === fields[0]) { link = l; break; }
        }
        if (!link) return;
        const deliveryId = fields[1];
        const more = fields[5] === true;
        const key = `${rec.ourCh}|${fields[0]}|${deliveryId}`;
        let slot = this.inflight.get(key);
        if (!slot) { slot = { link, deliveryId, chunks: [] }; this.inflight.set(key, slot); }
        if (frame.payload && frame.payload.length) slot.chunks.push(frame.payload);
        rec.received++;
        link.received++;
        if (more) {
          // Possible bare continuations follow on this channel.
          this.openContinuation = { key, link, deliveryId, chunks: slot.chunks, sessionCh: frame.channel };
          return;
        }
        this.inflight.delete(key);
        if (this.openContinuation && this.openContinuation.key === key) this.openContinuation = null;
        let total = 0;
        for (const c of slot.chunks) total += c.length;
        const body = new Uint8Array(total);
        let o = 0;
        for (const c of slot.chunks) { body.set(c, o); o += c.length; }
        if (link.kind === 'cbs-receiver') this.handleCbsResponse(body, nowMs);
        else if (link.kind === 'data-receiver') this.handleDataMessage(link, deliveryId, body, nowMs);
        return;
      }
      case DK_RT_PERF.detach: {
        const errField = fields[2];
        this.stats.lastError = 'peer_detach';
        if (errField && errField.value && errField.value[0]) this.stats.lastError = `detach_${String(errField.value[0]).slice(0, 60)}`;
        this.handleDrop(nowMs);
        return;
      }
      case DK_RT_PERF.end: {
        this.stats.lastError = 'peer_end';
        this.handleDrop(nowMs);
        return;
      }
      default:
        return; // disposition (peer settling our sends) and anything else: no action
    }
  }

  // Flow for one of OUR receiver links: delivery-count is the
  // sender's delivery-count as we know it (initial + received),
  // link-credit the fresh allowance on top of it (AMQP §3.3).
  sendLinkFlow(link, credit, nowMs) {
    const rec = this.sessionRec(link.sessionCh);
    this.sendFrame(link.sessionCh, dkRtBuildFlow({
      nextIncomingId: (rec.peerNextOut == null ? 1 : rec.peerNextOut) + rec.received,
      incomingWindow: 2048,
      nextOutgoingId: rec.nextOut,
      outgoingWindow: 2048,
      handle: link.handle,
      deliveryCount: (link.initialDeliveryCount || 0) + link.received,
      linkCredit: credit,
    }), nowMs);
  }

  attachCbsLinks(nowMs) {
    if (this.links.has('cbs-sender')) return;
    const sender = {
      name: 'cbs-sender', kind: 'cbs-sender', sessionCh: this.cbsCh, handle: 0, peerHandle: null,
      initialDeliveryCount: 0, received: 0, receivedSinceFlow: 0, sentCount: 0, creditAvailable: 0, ready: false,
    };
    const receiver = {
      name: 'cbs-receiver', kind: 'cbs-receiver', sessionCh: this.cbsCh, handle: 1, peerHandle: null,
      initialDeliveryCount: 0, received: 0, receivedSinceFlow: 0, sentCount: 0, creditAvailable: 0, ready: false,
    };
    this.links.set(sender.name, sender);
    this.links.set(receiver.name, receiver);
    // Sender: role=false, target $cbs, source like AMQPNetLite
    // (the link name). Receiver: role=true, source $cbs, target
    // the reply-to address — both exactly as the sample builds.
    this.sendFrame(this.cbsCh, dkRtBuildAttach({
      name: sender.name, handle: sender.handle, role: false,
      source: dkRtBuildSource('cbs-sender'), target: dkRtBuildTarget('$cbs'),
    }), nowMs);
    this.sendFrame(this.cbsCh, dkRtBuildAttach({
      name: receiver.name, handle: receiver.handle, role: true,
      source: dkRtBuildSource('$cbs'), target: dkRtBuildTarget(DK_RT_CBS_REPLY_TO),
    }), nowMs);
    this.note('cbs-attach-sent', nowMs);
  }

  attachDataLinks(nowMs) {
    let handle = 0;
    for (const sub of this.subscriptions) {
      const name = `dk-${sub.dataset}`;
      if (this.links.has(name)) continue;
      const link = {
        name, kind: 'data-receiver', sessionCh: this.dataCh, handle: handle++, peerHandle: null,
        initialDeliveryCount: 0, received: 0, receivedSinceFlow: 0, sentCount: 0, creditAvailable: 0,
        ready: false, dataset: sub.dataset, topic: sub.topic,
        source: `${sub.topic}/subscriptions/${sub.subscription}`,
      };
      this.links.set(name, link);
      this.sendFrame(this.dataCh, dkRtBuildAttach({
        name, handle: link.handle, role: true,
        source: dkRtBuildSource(link.source), target: dkRtBuildTarget(name),
      }), nowMs);
    }
  }

  maybeReady(nowMs) {
    if (this.state === 'ready') return;
    for (const link of this.links.values()) {
      if (link.kind === 'data-receiver' && !link.ready) return;
    }
    if (this.subscriptions.length) {
      this.state = 'ready';
      this.connectedSince = nowMs;
      this.stats.connects++;
      this.note('ready', nowMs);
    }
  }

  // CBS put-token pump: fetch the JWT if needed, then put it
  // for one topic at a time (the broker authorises per topic —
  // the sample's name is amqps://<host>/<topic>).
  async ensureToken(nowMs) {
    if (this.token && this.token.expiresAtMs - nowMs > DK_RT_TOKEN_REFRESH_MARGIN_MS) return true;
    if (!this.tokenPromise) {
      this.tokenPromise = this.tokenProvider()
        .then((t) => { this.token = { value: t.token, expiresAtMs: t.expiresAtMs }; this.tokenPromise = null; return true; })
        .catch((e) => { this.tokenPromise = null; this.stats.lastError = (e && e.code) || 'token_failed'; return false; });
    }
    return this.tokenPromise;
  }
  pumpCbs(nowMs = Date.now()) {
    if (this.state === 'idle' || this.cbsPending) return;
    // The queue is seeded once per connection in
    // ensureConnected — never refill it here: an emptied queue
    // means every topic is authorised, not "start over".
    if (!this.cbsQueue.length) {
      if (!this.cbsDone) {
        this.cbsDone = true;
        // All topics authorised: begin the data session (the
        // session record must exist before its begin goes out —
        // the peer's begin reply is matched against it).
        this.sessionRec(this.dataCh);
        this.sendFrame(this.dataCh, dkRtBuildBegin({}), nowMs);
        this.note('data-begin-sent', nowMs);
      }
      return;
    }
    const sender = this.links.get('cbs-sender');
    const receiver = this.links.get('cbs-receiver');
    if (!sender || !receiver || !receiver.ready || !(sender.creditAvailable > 0)) return;
    this.ensureToken(nowMs).then((ok) => {
      if (!ok) { this.handleDrop(Date.now()); return; }
      if (this.state === 'idle' || this.cbsPending || !this.cbsQueue.length) return;
      const topic = this.cbsQueue[0];
      const s2 = this.links.get('cbs-sender');
      if (!s2 || !(s2.creditAvailable > 0)) return;
      const msg = dkRtBuildMessage({
        messageId: String(++this.outDeliverySeq),
        replyTo: DK_RT_CBS_REPLY_TO,
        appProps: new Map([
          ['operation', 'put-token'],
          ['type', 'jwt'],
          ['name', `amqps://${this.host}/${topic}`],
        ]),
        value: this.token.value,
      });
      const tag = new TextEncoder().encode(`cbs-${this.outDeliverySeq}`);
      // The delivery id must continue the sequence our begin
      // declared for THIS session (AMQPNetLite parity start) —
      // the broker's window math keys off it.
      const cbsRec = this.sessionRec(this.cbsCh);
      const deliveryId = cbsRec.nextOut;
      cbsRec.nextOut = (cbsRec.nextOut + 1) >>> 0;
      const perf = dkRtBuildTransfer({ handle: s2.handle, deliveryId, deliveryTag: tag, settled: false });
      const frame = new Uint8Array(perf.length + msg.length);
      frame.set(perf, 0);
      frame.set(msg, perf.length);
      try {
        this.sendFrame(this.cbsCh, frame, Date.now());
      } catch (e) { this.handleDrop(Date.now()); return; }
      this.note('put-token-sent', Date.now(), topic);
      s2.sentCount++;
      s2.creditAvailable--;
      this.cbsPending = { topic };
    });
  }
  handleCbsResponse(bodyBytes, nowMs) {
    let msg;
    try { msg = dkRtParseMessage(bodyBytes); } catch (e) { this.stats.lastError = 'cbs_unparseable'; this.handleDrop(nowMs); return; }
    const status = msg.appProps ? msg.appProps.get('status-code') : null;
    const pending = this.cbsPending;
    this.cbsPending = null;
    if (status === 200 || status === 202) {
      this.stats.putTokens++;
      this.note('put-token-ok', nowMs, pending ? pending.topic : null);
      if (pending) this.cbsQueue = this.cbsQueue.filter(t => t !== pending.topic);
      this.pumpCbs(nowMs);
    } else {
      this.stats.lastError = `cbs_status_${status}`;
      if (status === 401 || status === 403) this.token = null; // stale/invalid JWT — refetch on the next connection
      this.handleDrop(nowMs);
    }
  }

  handleDataMessage(link, deliveryId, bodyBytes, nowMs) {
    const ds = this.datasetStats.get(link.dataset);
    this.stats.messagesReceived++;
    this.stats.lastMessageAt = nowMs;
    if (ds) { ds.messages++; ds.lastMessageAt = nowMs; }
    let text = null;
    try {
      const msg = dkRtParseMessage(bodyBytes);
      text = new TextDecoder('utf-8').decode(msg.body);
    } catch (e) { text = null; }
    if (text === null) {
      this.stats.droppedUnparseable++;
    } else {
      const ts = dkRtSiriResponseTs(text);
      if (ts !== null && nowMs - ts > DK_RT_STALE_MS) {
        // Backlog from while nobody was watching: settle and
        // drop WITHOUT parsing — old predictions must never
        // resurface as fresh (design §2.2).
        this.stats.droppedStale++;
      } else {
        const { updates } = parseDkSiriEt(text, { dataset: link.dataset, nowMs });
        for (const u of updates) if (this.cache.ingest(u, nowMs)) this.stats.updatesIngested++;
      }
    }
    // Settle accepted either way: a poison or stale message must
    // not redeliver forever, and a dropped update simply leaves
    // its board rows timetable-only.
    this.sendFrame(link.sessionCh, dkRtBuildDisposition({ first: deliveryId }), nowMs);
    link.receivedSinceFlow++;
    if (link.receivedSinceFlow >= Math.floor(DK_RT_LINK_CREDIT / 2)) {
      link.receivedSinceFlow = 0;
      this.sendLinkFlow(link, DK_RT_LINK_CREDIT, nowMs);
    }
  }

  // Periodic maintenance, driven by the DO's alarm: heartbeat
  // before the peer's idle-time-out, dead-connection detection,
  // token refresh, reconnect after backoff.
  tick(nowMs = Date.now()) {
    if (this.state === 'idle') { this.ensureConnected(nowMs); return; }
    if (this.state === 'connecting' && nowMs - this.connectStartedAt > 30_000) {
      this.stats.lastError = 'connect_timeout';
      this.handleDrop(nowMs);
      return;
    }
    if (!this.transport) return;
    if (nowMs - this.lastReceivedAt > Math.max(this.peerIdleMs * 1.5, 180_000)) {
      this.stats.lastError = 'peer_silent';
      this.handleDrop(nowMs);
      return;
    }
    if (nowMs - this.lastSentAt > this.peerIdleMs / 2) {
      try { this.sendRaw(dkRtFrame(0, new Uint8Array(0)), nowMs); } catch (e) { this.handleDrop(nowMs); return; }
    }
    // Token refresh: re-put the (new) JWT for every topic while
    // the connection stays up.
    if (this.state === 'ready' && this.token && !this.tokenRefreshing
      && this.token.expiresAtMs - nowMs <= DK_RT_TOKEN_REFRESH_MARGIN_MS) {
      this.tokenRefreshing = true;
      this.ensureToken(nowMs).then((ok) => {
        this.tokenRefreshing = false;
        if (!ok) { this.handleDrop(Date.now()); return; }
        this.cbsQueue = this.subscriptions.map(s => s.topic);
        this.cbsDone = true; // data session already exists — pump only re-puts tokens
        this.pumpCbs(Date.now());
      });
    }
  }

  handleDrop(nowMs) {
    this.note('drop', nowMs, this.stats.lastError || (this.lastSocketError ? 'socket' : null));
    const t = this.transport;
    this.transport = null;
    this.state = 'idle';
    this.phase = 'none';
    this.connectedSince = 0;
    this.token = null;
    this.cbsPending = null;
    this.openContinuation = null;
    this.nextConnectAt = nowMs + DK_RT_RECONNECT_BACKOFF_MS;
    if (t) { try { t.close(); } catch (e) { /* already gone */ } }
  }
  disconnect() {
    if (this.transport && this.phase === 'amqp') {
      try { this.sendFrame(0, dkRtBuildClose()); } catch (e) { /* closing anyway */ }
    }
    const t = this.transport;
    this.transport = null;
    this.state = 'idle';
    this.phase = 'none';
    this.connectedSince = 0;
    this.openContinuation = null;
    this.nextConnectAt = 0; // deliberate stop — reconnect at once when interest returns
    if (t) { try { t.close(); } catch (e) { /* already gone */ } }
  }
  status() {
    const datasets = {};
    for (const [id, s] of this.datasetStats) {
      datasets[id] = {
        attached: Boolean(s.attached),
        messages: s.messages,
        lastMessageAt: s.lastMessageAt ? new Date(s.lastMessageAt).toISOString() : null,
      };
    }
    return {
      state: this.state,
      connected: this.connected,
      // Handshake visibility: where the chain stands right now
      // (phase + last completed step + how long ago), the recent
      // step trace, byte counters (0 received after 30 s with a
      // sent header = the broker/socket never answered), and the
      // last raw transport error when the socket layer gave one.
      phase: this.phase,
      lastStep: this.lastStep,
      lastStepAt: this.lastStepAt ? new Date(this.lastStepAt).toISOString() : null,
      lastStepAgeMs: this.lastStepAt ? Date.now() - this.lastStepAt : null,
      trace: this.trace.map(t => ({ step: t.step, at: new Date(t.at).toISOString() })),
      bytesReceived: this.bytesReceived,
      bytesSent: this.bytesSent,
      // Transport-level truth (see dkRtTcpTransportFactory):
      // rawChunks/rawChunkBytes count socket chunks at the
      // reader, before the session sees them. raw ahead of
      // bytesReceived = our pump lost bytes; raw frozen WITH
      // bytesReceived while writesResolved advances = the
      // broker is genuinely silent. Null when the transport
      // exposes no stats (unit-test fakes).
      rawChunks: this.transport && this.transport.stats ? this.transport.stats.chunks : null,
      rawChunkBytes: this.transport && this.transport.stats ? this.transport.stats.chunkBytes : null,
      rawLastChunkAt: this.transport && this.transport.stats && this.transport.stats.lastChunkAt
        ? new Date(this.transport.stats.lastChunkAt).toISOString() : null,
      rawLastChunkSize: this.transport && this.transport.stats ? this.transport.stats.lastChunkSize : null,
      writesResolved: this.transport && this.transport.stats ? this.transport.stats.writesResolved : null,
      writesRejected: this.transport && this.transport.stats ? this.transport.stats.writesRejected : null,
      lastWriteError: this.transport && this.transport.stats ? this.transport.stats.lastWriteError : null,
      lastSocketError: this.lastSocketError,
      messagesReceived: this.stats.messagesReceived,
      updatesIngested: this.stats.updatesIngested,
      droppedStale: this.stats.droppedStale,
      droppedUnparseable: this.stats.droppedUnparseable,
      putTokens: this.stats.putTokens,
      connects: this.stats.connects,
      lastMessageAt: this.stats.lastMessageAt ? new Date(this.stats.lastMessageAt).toISOString() : null,
      lastError: this.stats.lastError,
      tokenExpiresAt: this.token ? new Date(this.token.expiresAtMs).toISOString() : null,
      datasets,
    };
  }
}

// ---------- TCP transport (cloudflare:sockets) ----------
// Outbound TLS socket to Service Bus on 5671. The import is
// dynamic and lazy so this module loads unchanged in Node
// tests (which always inject a fake transport) and in the
// Pages bundle (where the factory is never invoked — the Pages
// side only uses the client helper at the bottom).
//
// HARDENED 2026-12-19 after the first live spike stalled in
// connect_timeout with zero bytes received and no error
// anywhere: the original factory fired onOpen in a microtask
// without ever looking at `socket.opened`, so a failed or
// never-completing TLS handshake was indistinguishable from a
// silent broker, and the SASL header could be written into a
// socket that was not established. Now:
//   * onOpen fires only when `socket.opened` resolves (TCP +
//     TLS established, per the Workers sockets docs);
//   * an `opened` rejection, a read-loop error, a write error
//     or a `closed` rejection is passed to onClose(err) so the
//     session can surface it on /status as lastSocketError;
//   * inbound bytes that arrive before setHandlers are
//     buffered, never dropped (the read loop starts at once).
// Error text is truncated and stripped of anything that is not
// a socket-layer message; it can contain the host name (public)
// but never credentials — the secret never reaches this layer.
export function dkRtSocketErrorText(err) {
  if (!err) return null;
  const raw = (err && err.message) || String(err);
  return String(raw).replace(/\s+/g, ' ').slice(0, 120) || null;
}

export async function dkRtTcpTransportFactory(host, port) {
  const { connect } = await import('cloudflare:sockets');
  const socket = connect({ hostname: host, port }, { secureTransport: 'on', allowHalfOpen: false });
  const writer = socket.writable.getWriter();
  const reader = socket.readable.getReader();
  // Raw wire counters, kept HERE at the reader loop — below the
  // session's own byte counting — so /status can separate three
  // worlds that looked identical from outside (spikes
  // 2026-12-19): the broker never sent (raw frozen too), the
  // bytes arrived but the session lost them (raw ahead of the
  // session counters), or our writes never landed (writes
  // unresolved/rejected). Static numbers only, never payload.
  const stats = {
    chunks: 0, chunkBytes: 0, lastChunkAt: 0, lastChunkSize: 0,
    writesResolved: 0, writesRejected: 0, lastWriteError: null,
  };
  let handlers = null;
  let closed = false;
  let openedOk = false;
  let openFired = false;
  let pendingClose; // undefined = still open; otherwise the close error (or null)
  const pendingBytes = [];
  const fireOpen = () => {
    if (closed || openFired || !openedOk || !handlers) return;
    openFired = true;
    handlers.onOpen();
  };
  const fireClose = (err) => {
    if (closed) return;
    closed = true;
    if (handlers) handlers.onClose(err || null);
    else pendingClose = err || null; // delivered by setHandlers
  };
  Promise.resolve(socket.opened).then(
    () => { openedOk = true; fireOpen(); },
    (err) => { fireClose(err); },
  );
  // `closed` rejecting is another error channel; observing it
  // here also keeps it from surfacing as an unhandled rejection.
  Promise.resolve(socket.closed).then(() => fireClose(null), (err) => fireClose(err));
  (async () => {
    let readError = null;
    try {
      for (;;) {
        const { done, value } = await reader.read();
        if (done) break;
        if (value) {
          stats.chunks++;
          stats.chunkBytes += value.length;
          stats.lastChunkAt = Date.now();
          stats.lastChunkSize = value.length;
          if (handlers) handlers.onBytes(value);
          else pendingBytes.push(value);
        }
      }
    } catch (e) { readError = e; }
    fireClose(readError);
  })();
  return {
    send(bytes) {
      // Writes are queued by the stream; a failed write is a
      // socket error like any other and closes with its reason.
      // Resolution is counted so /status can prove a frame (the
      // CBS begin, say) actually went out on the wire rather
      // than sitting in a queue behind a stuck writer.
      writer.write(bytes).then(
        () => { stats.writesResolved++; },
        (err) => { stats.writesRejected++; stats.lastWriteError = dkRtSocketErrorText(err); fireClose(err); },
      );
    },
    stats,
    close() {
      try { socket.close(); } catch (e) { /* already gone */ }
      fireClose(null);
    },
    setHandlers(h) {
      handlers = h;
      if (pendingClose !== undefined) { h.onClose(pendingClose); return; }
      fireOpen();
      for (const value of pendingBytes.splice(0)) h.onBytes(value);
    },
  };
}

// ---------- Durable Object ----------
// One global instance ('dk-global') holds the AMQP connection
// and the update cache. ON DEMAND, like Waltti: a Danish board
// query (/updates?stop=…) registers interest in that stop, the
// connection lives while queries keep arriving, and everything
// stands down DK_RT_IDLE_MS after the last one — an idle DO
// burns no quota. The cache and interest are checkpointed to
// DO storage and restored on construction (the Waltti eviction
// lesson: the platform reclaims connection-less objects within
// seconds, so nothing may live only in memory). Quota
// guardrails live HERE, not in callers (the routes are public):
// a persisted per-UTC-day connected-time budget disconnects and
// refuses past DK_RT_DAILY_BUDGET_MS, and the cache is capped.
export class DkRealtimeDO {
  constructor(state, env) {
    this.state = state;
    this.env = env || {};
    this.cache = createDkRtCache();
    this.subscriptions = dkRtParseSubscriptions(this.env.DK_SIRI_SUBSCRIPTIONS);
    this.configured = Boolean(
      this.env.DK_SIRI_CLIENT_SECRET && this.env.DK_SIRI_TENANT_ID && this.env.DK_SIRI_CLIENT_ID
      && this.subscriptions.length,
    );
    this.session = new DkAmqpSession({
      cache: this.cache,
      host: this.env.DK_SIRI_HOST || DK_RT_HOST_DEFAULT,
      subscriptions: this.subscriptions,
      transportFactory: this.env.DK_RT_TRANSPORT_FACTORY || dkRtTcpTransportFactory,
      tokenProvider: this.configured
        ? () => dkRtFetchEntraToken({
          tenantId: this.env.DK_SIRI_TENANT_ID,
          clientId: this.env.DK_SIRI_CLIENT_ID,
          clientSecret: this.env.DK_SIRI_CLIENT_SECRET,
        }, this.env.DK_RT_FETCH_IMPL || fetch)
        : null,
    });
    this.interest = new Map(); // normalised stop id -> ms of the last query that asked for it
    this.nextAlarmAt = 0;
    this.lastPersistAt = 0;
    this.budget = { day: dkRtUtcDay(Date.now()), connectedMs: 0, budgetTripped: false };
    this.budgetMarkAt = 0; // ms when connected-time accrual was last folded into budget
    this.stats = { startedAt: Date.now(), fetches: 0, alarms: 0 };
    this.restored = { updates: 0, stops: 0 };
    this.ready = this.restorePersisted();
  }
  storageKv() {
    const s = this.state && this.state.storage;
    return s && typeof s.get === 'function' && typeof s.put === 'function' ? s : null;
  }
  async restorePersisted() {
    const kv = this.storageKv();
    if (!kv) return;
    const now = Date.now();
    try {
      const savedInterest = await kv.get('dk:interest');
      if (Array.isArray(savedInterest)) {
        for (const [stop, seen] of savedInterest) {
          if (typeof stop === 'string' && Number.isFinite(seen) && now - seen <= DK_RT_IDLE_MS) {
            this.interest.set(stop, seen);
            this.restored.stops++;
          }
        }
      }
      const savedCache = await kv.get('dk:cache');
      if (savedCache && Array.isArray(savedCache.updates)) {
        this.restored.updates = this.cache.restore(savedCache.updates, now);
      }
      const savedBudget = await kv.get('dk:budget');
      if (savedBudget && savedBudget.day === dkRtUtcDay(now)) {
        this.budget = {
          day: savedBudget.day,
          connectedMs: Number(savedBudget.connectedMs) || 0,
          budgetTripped: Boolean(savedBudget.budgetTripped),
        };
      }
    } catch (e) { /* best-effort — in-memory behaviour is the fallback */ }
  }
  persistInterest() {
    const kv = this.storageKv();
    if (!kv) return;
    try {
      const p = kv.put('dk:interest', [...this.interest.entries()]);
      if (p && typeof p.catch === 'function') p.catch(() => {});
    } catch (e) { /* best-effort */ }
  }
  async persistAll(nowMs, force = false) {
    const kv = this.storageKv();
    if (!kv) return;
    if (!force && nowMs - this.lastPersistAt < DK_RT_PERSIST_MS) return;
    this.lastPersistAt = nowMs;
    try {
      await kv.put('dk:cache', { savedAt: nowMs, updates: this.cache.serialise() });
      await kv.put('dk:budget', this.budget);
    } catch (e) { /* best-effort */ }
  }
  // Fold elapsed connected time into the day budget; returns
  // false when the budget is exhausted (the caller must stand
  // the connection down until the next UTC day).
  accrueBudget(nowMs) {
    const day = dkRtUtcDay(nowMs);
    if (day !== this.budget.day) {
      this.budget = { day, connectedMs: 0, budgetTripped: false };
      this.budgetMarkAt = this.session.connectedSince || nowMs;
    }
    if (this.session.connected && this.session.connectedSince) {
      const from = Math.max(this.budgetMarkAt || this.session.connectedSince, this.session.connectedSince);
      if (nowMs > from) this.budget.connectedMs += nowMs - from;
      this.budgetMarkAt = nowMs;
    } else {
      this.budgetMarkAt = nowMs;
    }
    if (this.budget.connectedMs >= DK_RT_DAILY_BUDGET_MS) this.budget.budgetTripped = true;
    return !this.budget.budgetTripped;
  }
  wantedStops(nowMs) {
    const out = [];
    for (const [stop, seen] of this.interest) {
      if (nowMs - seen <= DK_RT_IDLE_MS) out.push(stop);
      else this.interest.delete(stop);
    }
    return out;
  }
  // Point the session at the current interest: connect while
  // anything is wanted (and the day budget allows), disconnect
  // when nothing is — or when the budget is spent.
  applyInterest(nowMs) {
    const wanted = this.wantedStops(nowMs);
    if (!this.configured) return;
    if (!wanted.length) {
      if (this.session.state !== 'idle') this.session.disconnect();
      return;
    }
    if (!this.accrueBudget(nowMs)) {
      if (this.session.state !== 'idle') this.session.disconnect();
      return;
    }
    this.session.ensureConnected(nowMs);
  }
  async armAlarm(nowMs) {
    if (!this.interest.size) return;
    const want = nowMs + DK_RT_TICK_MS;
    if (this.nextAlarmAt > nowMs && this.nextAlarmAt <= want) return;
    try {
      await this.state.storage.setAlarm(want);
      this.nextAlarmAt = want;
    } catch (e) { /* best-effort; queries still work */ }
  }
  async fetch(request) {
    const url = new URL(request.url);
    const now = Date.now();
    this.stats.fetches++;
    await this.ready;
    if (url.pathname === '/updates') {
      const stopNorm = dkRtNormaliseStopId(url.searchParams.get('stop'));
      if (stopNorm) {
        this.interest.set(stopNorm, now);
        this.persistInterest();
      }
      this.applyInterest(now);
      await this.persistAll(now);
      await this.armAlarm(now);
      const st = this.session.status();
      return new Response(JSON.stringify({
        configured: this.configured,
        connected: st.connected,
        stop: stopNorm,
        updates: stopNorm ? this.cache.query(stopNorm, now) : [],
        updatedAt: st.lastMessageAt,
        datasets: st.datasets,
      }), { headers: { 'Content-Type': 'application/json' } });
    }
    if (url.pathname === '/status') {
      this.accrueBudget(now);
      return new Response(JSON.stringify({
        configured: this.configured,
        secretConfigured: Boolean(this.env.DK_SIRI_CLIENT_SECRET),
        tenantConfigured: Boolean(this.env.DK_SIRI_TENANT_ID),
        clientConfigured: Boolean(this.env.DK_SIRI_CLIENT_ID),
        subscriptions: this.subscriptions.map(s => ({ dataset: s.dataset, name: s.name, topic: s.topic })),
        session: this.session.status(),
        cached: this.cache.size(),
        restored: this.restored,
        interest: [...this.interest.entries()].map(([stop, seen]) => ({
          stop, lastQuerySecAgo: Math.max(0, Math.round((now - seen) / 1000)),
        })),
        budget: {
          day: this.budget.day,
          connectedHours: Math.round(this.budget.connectedMs / 360000) / 10,
          budgetHours: DK_RT_DAILY_BUDGET_MS / 3600000,
          tripped: this.budget.budgetTripped,
        },
        usage: { since: new Date(this.stats.startedAt).toISOString(), fetches: this.stats.fetches, alarms: this.stats.alarms },
      }), { headers: { 'Content-Type': 'application/json' } });
    }
    return new Response('Not found', { status: 404 });
  }
  async alarm() {
    await this.ready;
    const now = Date.now();
    this.stats.alarms++;
    this.nextAlarmAt = 0;
    this.cache.prune(now);
    this.applyInterest(now);
    if (this.session.state !== 'idle') this.session.tick(now);
    await this.persistAll(now, true);
    if (this.interest.size) {
      this.persistInterest();
      await this.armAlarm(now);
    }
  }
}

export function dkRtUtcDay(ms) {
  return new Date(ms).toISOString().slice(0, 10);
}

// ---------- Pages-side client (used by rejseplanen.js) ----------
// Ask the DO for the updates of up to four board stops and fold
// them into a Map keyed by dkRtJoinKey. Any failure — no
// binding, DO unreachable, malformed answer — returns null and
// the board stays timetable-only: the join is strictly an
// enhancement, never a dependency.
export async function fetchDkRealtimeUpdates(env, stopIds) {
  const ns = env && env.DK_REALTIME;
  if (!ns || !Array.isArray(stopIds) || !stopIds.length) return null;
  let stub;
  try {
    stub = typeof ns.getByName === 'function'
      ? ns.getByName('dk-global')
      : ns.get(ns.idFromName('dk-global'));
  } catch (e) { return null; }
  const byKey = new Map();
  let any = false;
  for (const stopId of stopIds.slice(0, 4)) {
    try {
      const res = await stub.fetch(`https://dk-realtime.internal/updates?stop=${encodeURIComponent(stopId)}`);
      if (!res || !res.ok) continue;
      const doc = await res.json();
      if (!doc || !Array.isArray(doc.updates)) continue;
      any = true;
      for (const u of doc.updates) {
        const key = dkRtJoinKey(u.stop, u.aimedMs, u.line);
        if (!key) continue;
        const prev = byKey.get(key);
        if (!prev || (u.recordedAtMs || 0) >= (prev.recordedAtMs || 0)) byKey.set(key, u);
      }
    } catch (e) { /* one stop failing must not sink the board */ }
  }
  return any ? byKey : null;
}

// ---------- standalone host stub (added for this Worker only) ----------
// The Pages project reaches the class through its DK_REALTIME
// Durable Object binding. This fetch handler additionally exposes
// the DO's own /status and /updates surfaces on the worker's
// public URL (the waltti-do diagnosis lesson: there must be a
// way to tell a dead DO from a broken binding from outside).
// Read-only: both routes only forward to the one global DO
// instance.
export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === '/status' || url.pathname === '/updates') {
      try {
        const ns = env && env.DK_REALTIME;
        if (!ns) return new Response('{"error":"DK_REALTIME binding missing on dk-realtime-do"}', { status: 500, headers: { 'Content-Type': 'application/json' } });
        const stub = typeof ns.getByName === 'function'
          ? ns.getByName('dk-global')
          : ns.get(ns.idFromName('dk-global'));
        return await stub.fetch(request);
      } catch (e) {
        return new Response(JSON.stringify({ error: String((e && e.message) || e) }), { status: 502, headers: { 'Content-Type': 'application/json' } });
      }
    }
    return new Response('dk-realtime-do ok', {
      headers: { 'Content-Type': 'text/plain; charset=utf-8' },
    });
  },
};
