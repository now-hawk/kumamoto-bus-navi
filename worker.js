// くまもとバス4社横断ナビ リアルタイム中継
// 公式GTFS Realtime (TripUpdate) を20秒キャッシュしてJSONで返す。
// 利用者ごとに公式サーバーへアクセスさせないための緩衝。

const FEEDS = {
  sanko: 'https://km.bus-vision.jp/realtime/sankobus_trip_update.bin',
  toshi: 'https://km.bus-vision.jp/realtime/toshibus_trip_update.bin',
  dentetsu: 'https://km.bus-vision.jp/realtime/dentetsu_trip_update.bin',
  kuma: 'https://km.bus-vision.jp/realtime/kumabus_trip_update.bin',
};

let cache = { at: 0, body: null };

// ---- 最小protobufパーサ ----
function readVarint(buf, pos) {
  let result = 0n, shift = 0n;
  while (pos < buf.length) {
    const b = buf[pos++];
    result |= BigInt(b & 0x7f) << shift;
    if (!(b & 0x80)) break;
    shift += 7n;
  }
  return [result, pos];
}
function* fields(buf, start, end) {
  let pos = start;
  while (pos < end) {
    const [tag, p1] = readVarint(buf, pos); pos = p1;
    const num = Number(tag >> 3n), wire = Number(tag & 7n);
    if (wire === 0) {
      const [v, p2] = readVarint(buf, pos); pos = p2;
      yield [num, wire, v];
    } else if (wire === 2) {
      const [len, p2] = readVarint(buf, pos); pos = p2;
      const l = Number(len);
      yield [num, wire, buf.subarray(pos, pos + l)];
      pos += l;
    } else if (wire === 5) { pos += 4; }
    else if (wire === 1) { pos += 8; }
    else break;
  }
}
const dec = new TextDecoder();
function parseStopTimeEvent(buf) {
  let delay = null, time = null;
  for (const [num, wire, v] of fields(buf, 0, buf.length)) {
    if (num === 1 && wire === 0) delay = Number(BigInt.asIntN(32, v));
    if (num === 2 && wire === 0) time = Number(v);
  }
  return { delay, time };
}
function parseTripUpdate(buf) {
  let tripId = null;
  const stops = {};
  let lastDelay = null;
  for (const [num, wire, v] of fields(buf, 0, buf.length)) {
    if (num === 1 && wire === 2) { // TripDescriptor
      for (const [n2, w2, v2] of fields(v, 0, v.length)) {
        if (n2 === 1 && w2 === 2) tripId = dec.decode(v2);
      }
    } else if (num === 2 && wire === 2) { // StopTimeUpdate
      let stopId = null, arr = null, dep = null;
      for (const [n2, w2, v2] of fields(v, 0, v.length)) {
        if (n2 === 2 && w2 === 2) arr = parseStopTimeEvent(v2);
        if (n2 === 3 && w2 === 2) dep = parseStopTimeEvent(v2);
        if (n2 === 4 && w2 === 2) stopId = dec.decode(v2);
      }
      const d = (dep && dep.delay !== null) ? dep.delay
        : (arr && arr.delay !== null) ? arr.delay : null;
      if (stopId && d !== null) stops[stopId] = d;
      if (d !== null) lastDelay = d;
    }
  }
  if (!tripId) return null;
  return [tripId, { delay: lastDelay, stops }];
}
function parseFeed(buf) {
  const trips = {};
  for (const [num, wire, v] of fields(buf, 0, buf.length)) {
    if (num !== 2 || wire !== 2) continue; // entity
    for (const [n2, w2, v2] of fields(v, 0, v.length)) {
      if (n2 === 3 && w2 === 2) { // trip_update
        const r = parseTripUpdate(v2);
        if (r) trips[r[0]] = r[1];
      }
    }
  }
  return trips;
}

async function buildBody() {
  const out = { updated: new Date().toISOString(), agencies: {} };
  await Promise.all(Object.entries(FEEDS).map(async ([key, url]) => {
    try {
      const res = await fetch(url, { cf: { cacheTtl: 20 } });
      if (!res.ok) throw new Error(String(res.status));
      const buf = new Uint8Array(await res.arrayBuffer());
      out.agencies[key] = parseFeed(buf);
    } catch (e) {
      out.agencies[key] = {};
    }
  }));
  return JSON.stringify(out);
}

export default {
  async fetch(request) {
    const now = Date.now();
    if (!cache.body || now - cache.at > 20000) {
      cache = { at: now, body: await buildBody() };
    }
    return new Response(cache.body, {
      headers: {
        'Content-Type': 'application/json; charset=utf-8',
        'Access-Control-Allow-Origin': '*',
        'Cache-Control': 'public, max-age=15',
      },
    });
  },
};
