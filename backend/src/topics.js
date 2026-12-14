// MAC: 12 ký tự hex in hoa, không dấu phân cách. Dùng làm device_id và MQTT client id.
export const MAC_RE = /^[0-9A-F]{12}$/;

// qr_name nằm trong tên topic, nên chỉ cho phép ký tự an toàn.
// Chặn '/', '+', '#', khoảng trắng và ký tự điều khiển để không chèn được wildcard.
export const QR_RE = /^[A-Z0-9_-]{1,32}$/;

export function normalizeMac(input) {
  return String(input ?? '').replace(/[:\-\s]/g, '').toUpperCase();
}

export function normalizeQr(input) {
  return String(input ?? '').trim().toUpperCase();
}

export function topicsFor(qrName, mac) {
  return {
    control: `qr/${qrName}/${mac}/control`,
    data: `qr/${qrName}/${mac}/data`,
    response: `qr/${qrName}/${mac}/response`,
    status: `devices/${mac}/status`,
    config: `devices/${mac}/config`,
  };
}

// Phân tích topic nhận được để biết thuộc thiết bị nào, loại gì.
export function parseTopic(topic) {
  const p = topic.split('/');
  if (p.length === 3 && p[0] === 'devices') return { mac: p[1], kind: p[2] };
  if (p.length === 4 && p[0] === 'qr') return { qrName: p[1], mac: p[2], kind: p[3] };
  return null;
}
