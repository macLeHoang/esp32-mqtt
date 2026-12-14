// Ký và kiểm chữ ký webhook theo tài liệu Tingee:
//   x-signature = hex(HMAC_SHA512(secret, `${x-request-timestamp}:${raw body}`))
//   x-request-timestamp có dạng yyyyMMddHHmmssSSS theo giờ UTC+7.
import crypto from 'node:crypto';

const VN_OFFSET_MS = 7 * 60 * 60 * 1000;

export function sign(secret, timestamp, rawBody) {
  return crypto.createHmac('sha512', secret).update(`${timestamp}:${rawBody}`).digest('hex');
}

export function verify(secret, timestamp, rawBody, signature) {
  if (!timestamp || !signature || !/^[0-9a-fA-F]+$/.test(signature)) return false;
  const expected = Buffer.from(sign(secret, timestamp, rawBody), 'hex');
  const received = Buffer.from(signature, 'hex');
  return received.length === expected.length && crypto.timingSafeEqual(received, expected);
}

function pad(n, width = 2) {
  return String(n).padStart(width, '0');
}

function vnParts(date) {
  const d = new Date(date.getTime() + VN_OFFSET_MS);
  return {
    y: d.getUTCFullYear(), mo: pad(d.getUTCMonth() + 1), d: pad(d.getUTCDate()),
    h: pad(d.getUTCHours()), mi: pad(d.getUTCMinutes()), s: pad(d.getUTCSeconds()),
    ms: pad(d.getUTCMilliseconds(), 3),
  };
}

// yyyyMMddHHmmssSSS (UTC+7) cho header x-request-timestamp
export function formatRequestTimestamp(date = new Date()) {
  const p = vnParts(date);
  return `${p.y}${p.mo}${p.d}${p.h}${p.mi}${p.s}${p.ms}`;
}

// yyyyMMddHHmmss (UTC+7) cho trường transactionDate
export function formatTransactionDate(date = new Date()) {
  const p = vnParts(date);
  return `${p.y}${p.mo}${p.d}${p.h}${p.mi}${p.s}`;
}

export function parseVnTimestamp(value) {
  const m = /^(\d{4})(\d{2})(\d{2})(\d{2})(\d{2})(\d{2})(\d{3})?$/.exec(String(value ?? ''));
  if (!m) return null;
  const [, y, mo, d, h, mi, s, ms = '0'] = m;
  const utc = Date.UTC(+y, +mo - 1, +d, +h, +mi, +s, +ms) - VN_OFFSET_MS;
  return Number.isFinite(utc) ? new Date(utc) : null;
}

// "20261213100211" -> "2026-12-13 10:02:11" để ESP32 in ra cho dễ đọc
export function prettyTransactionDate(value) {
  const m = /^(\d{4})(\d{2})(\d{2})(\d{2})(\d{2})(\d{2})$/.exec(String(value ?? ''));
  return m ? `${m[1]}-${m[2]}-${m[3]} ${m[4]}:${m[5]}:${m[6]}` : String(value ?? '');
}
