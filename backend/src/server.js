import express from 'express';
import mqtt from 'mqtt';
import crypto from 'node:crypto';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { config } from './config.js';
import { openDb } from './db.js';
import { MAC_RE, QR_RE, normalizeMac, normalizeQr, topicsFor, parseTopic } from './topics.js';
import * as tingee from './tingee.js';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const db = openDb(config.dbPath);
const nowIso = () => new Date().toISOString();
const epoch = () => Math.floor(Date.now() / 1000);
const str = (v, max) => (v == null ? null : String(v).slice(0, max));

function safeEqual(a, b) {
  const x = Buffer.from(String(a ?? ''));
  const y = Buffer.from(String(b ?? ''));
  return x.length === y.length && crypto.timingSafeEqual(x, y);
}

// ---------------------------------------------------------------------------
// Luồng sự kiện cho dashboard (Server-Sent Events) + log ra stdout
// ---------------------------------------------------------------------------
const sseClients = new Set();
const recentEvents = [];

function emit(kind, data) {
  const evt = { ts: nowIso(), kind, ...data };
  recentEvents.push(evt);
  if (recentEvents.length > 300) recentEvents.shift();
  const line = `data: ${JSON.stringify(evt)}\n\n`;
  for (const res of sseClients) res.write(line);
  const text = evt.message ?? `${evt.topic ?? ''} ${typeof evt.payload === 'string' ? evt.payload : JSON.stringify(evt.payload ?? '')}`;
  console.log(`[${kind}] ${text}`);
}

// ---------------------------------------------------------------------------
// Truy vấn DB
// ---------------------------------------------------------------------------
const q = {
  getDevice: db.prepare('SELECT * FROM devices WHERE device_id = ?'),
  getDeviceByVa: db.prepare('SELECT * FROM devices WHERE va_account = ?'),
  listDevices: db.prepare('SELECT * FROM devices ORDER BY registered_at'),
  insertDevice: db.prepare(`
    INSERT INTO devices (device_id, mac, name, qr_name, va_account, mqtt_client_id, mqtt_username,
      topics, config_version, firmware_version, hardware, registered_at, updated_at)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?, ?)
    ON CONFLICT(device_id) DO NOTHING`),
  touchRegistration: db.prepare(`
    UPDATE devices SET firmware_version = COALESCE(?, firmware_version),
      hardware = COALESCE(?, hardware), updated_at = ? WHERE device_id = ?`),
  updateConfig: db.prepare(`
    UPDATE devices SET qr_name = ?, name = ?, topics = ?, config_version = ?, updated_at = ?
    WHERE device_id = ?`),
  setStatus: db.prepare(`
    UPDATE devices SET online = ?, last_seen = COALESCE(?, last_seen), last_status = ?,
      firmware_version = COALESCE(?, firmware_version) WHERE device_id = ?`),
  touchSeen: db.prepare('UPDATE devices SET online = 1, last_seen = ? WHERE device_id = ?'),
  setApplied: db.prepare('UPDATE devices SET applied_config_version = ? WHERE device_id = ?'),
  deleteDevice: db.prepare('DELETE FROM devices WHERE device_id = ?'),
  insertTxn: db.prepare(`
    INSERT INTO transactions (transaction_code, device_id, va_account, amount, content, bank,
      transaction_date, raw, received_at)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(transaction_code) DO NOTHING`),
  setTxnCmd: db.prepare('UPDATE transactions SET cmd_id = ? WHERE transaction_code = ?'),
  listTxns: db.prepare(`
    SELECT t.*, c.status AS cmd_status, c.attempts AS cmd_attempts, c.acked_at AS cmd_acked_at
    FROM transactions t LEFT JOIN commands c ON c.cmd_id = t.cmd_id
    ORDER BY t.id DESC LIMIT ?`),
  insertCmd: db.prepare(`
    INSERT INTO commands (cmd_id, device_id, type, payload, status, attempts, expires_at, created_at)
    VALUES (?, ?, ?, ?, 'pending', 0, ?, ?)`),
  getCmd: db.prepare('SELECT * FROM commands WHERE cmd_id = ?'),
  listCmds: db.prepare('SELECT * FROM commands WHERE device_id = ? ORDER BY created_at DESC LIMIT ?'),
  markAttempt: db.prepare('UPDATE commands SET attempts = attempts + 1, last_sent_at = ? WHERE cmd_id = ?'),
  markSent: db.prepare("UPDATE commands SET status = 'sent' WHERE cmd_id = ? AND status = 'pending'"),
  markAcked: db.prepare("UPDATE commands SET status = 'acked', acked_at = ?, ack = ? WHERE cmd_id = ?"),
  markStatus: db.prepare('UPDATE commands SET status = ? WHERE cmd_id = ?'),
};

function deviceView(d) {
  return {
    device_id: d.device_id,
    mac: d.mac,
    name: d.name,
    qr_name: d.qr_name,
    va_account: d.va_account,
    mqtt_client_id: d.mqtt_client_id,
    mqtt_username: d.mqtt_username,
    topics: JSON.parse(d.topics),
    config_version: d.config_version,
    applied_config_version: d.applied_config_version,
    firmware_version: d.firmware_version,
    hardware: d.hardware,
    online: Boolean(d.online),
    last_seen: d.last_seen,
    last_status: d.last_status ? JSON.parse(d.last_status) : null,
    disabled: Boolean(d.disabled),
    registered_at: d.registered_at,
    updated_at: d.updated_at,
  };
}

function configMessage(d) {
  return {
    type: 'config',
    device_id: d.device_id,
    name: d.name,
    qr_name: d.qr_name,
    va_account: d.va_account,
    config_version: d.config_version,
    topics: JSON.parse(d.topics),
    issued_at: epoch(),
  };
}

// ---------------------------------------------------------------------------
// MQTT
// ---------------------------------------------------------------------------
let mqttConnected = false;
const bus = mqtt.connect(config.mqttUrl, {
  username: config.mqttBackendUser,
  password: config.mqttBackendPass,
  clientId: `backend-${crypto.randomBytes(4).toString('hex')}`,
  clean: true,
  reconnectPeriod: 2000,
  connectTimeout: 5000,
});

bus.on('connect', () => {
  mqttConnected = true;
  emit('system', { message: 'Backend đã kết nối MQTT broker' });
  bus.subscribe(['devices/+/status', 'qr/+/+/response', 'qr/+/+/data'], { qos: 1 });
});
bus.on('close', () => {
  if (mqttConnected) emit('system', { level: 'warn', message: 'Backend mất kết nối MQTT, đang thử lại' });
  mqttConnected = false;
});
bus.on('error', (err) => console.error('[mqtt] error:', err.message));
bus.on('message', onMqttMessage);

function publish(topic, obj, opts = {}) {
  const payload = obj === null ? '' : JSON.stringify(obj);
  return new Promise((resolve, reject) => {
    bus.publish(topic, payload, { qos: 1, retain: false, ...opts }, (err) => (err ? reject(err) : resolve()));
  });
}

function publishConfig(device) {
  const msg = configMessage(device);
  const topic = JSON.parse(device.topics).config;
  emit('mqtt_out', { topic, payload: msg, retained: true });
  publish(topic, msg, { retain: true }).catch((err) => emit('system', { level: 'error', message: `Publish config lỗi: ${err.message}` }));
}

function markSeen(device) {
  q.touchSeen.run(nowIso(), device.device_id);
  if (!device.online) emit('device', { device_id: device.device_id, message: `Máy ${device.device_id} online` });
}

function onMqttMessage(topic, buf, packet) {
  const info = parseTopic(topic);
  if (!info) return;
  const text = buf.toString('utf8');
  let body = null;
  if (text) {
    try { body = JSON.parse(text); } catch { body = null; }
  }
  emit('mqtt_in', { topic, payload: body ?? text, retained: packet.retain });

  const device = q.getDevice.get(info.mac);
  if (!device) return;

  if (info.kind === 'status') {
    if (!body) return;
    const online = body.online === true;
    // Tin retained nhận lúc backend vừa subscribe là trạng thái cũ: không cập nhật last_seen.
    const seen = online && !packet.retain ? nowIso() : null;
    q.setStatus.run(online ? 1 : 0, seen, text, body.fw ?? null, device.device_id);
    if (Boolean(device.online) !== online) {
      emit('device', {
        device_id: device.device_id,
        level: online ? 'info' : 'warn',
        message: `Máy ${device.device_id} ${online ? 'online' : `offline (${body.reason ?? 'status'})`}`,
      });
    }
    return;
  }

  if (info.kind === 'response') {
    markSeen(device);
    if (!body) return;
    if (body.type === 'config.ack') {
      q.setApplied.run(Number(body.config_version) || null, device.device_id);
      emit('device', { device_id: device.device_id, message: `Máy ${device.device_id} đã áp dụng config v${body.config_version}` });
      return;
    }
    if (body.cmd_id) {
      const cmd = q.getCmd.get(String(body.cmd_id));
      if (!cmd || cmd.device_id !== device.device_id) return;
      if (cmd.status !== 'acked') {
        q.markAcked.run(nowIso(), text, cmd.cmd_id);
        emit('command', { device_id: device.device_id, cmd_id: cmd.cmd_id, message: `Máy ${device.device_id} xác nhận ${cmd.type} ${cmd.cmd_id} (${body.status})` });
      }
    }
    return;
  }

  if (info.kind === 'data') markSeen(device);
}

// ---------------------------------------------------------------------------
// Lệnh gửi xuống ESP32 (có cmd_id, hạn dùng, gửi lại khi chưa có ack)
// ---------------------------------------------------------------------------
function createCommand(device, type, fields) {
  const prefix = type === 'payment.success' ? 'pay' : 'cmd';
  const cmdId = `${prefix}_${crypto.randomBytes(6).toString('hex')}`;
  const expiresAt = epoch() + config.commandTtlSec;
  const payload = { type, cmd_id: cmdId, ...fields, issued_at: epoch(), expires_at: expiresAt };
  q.insertCmd.run(cmdId, device.device_id, type, JSON.stringify(payload), expiresAt, nowIso());
  sendCommand(cmdId);
  return payload;
}

function sendCommand(cmdId) {
  const cmd = q.getCmd.get(cmdId);
  const device = cmd && q.getDevice.get(cmd.device_id);
  if (!device) return;
  // Luôn lấy topic hiện tại của máy, phòng khi QR vừa đổi.
  const topic = JSON.parse(device.topics).control;
  const payload = JSON.parse(cmd.payload);
  q.markAttempt.run(nowIso(), cmdId);
  emit('mqtt_out', { topic, payload, attempt: cmd.attempts + 1 });
  publish(topic, payload)
    .then(() => q.markSent.run(cmdId))
    .catch((err) => emit('system', { level: 'error', message: `Publish lệnh ${cmdId} lỗi: ${err.message}` }));
}

setInterval(() => {
  const now = epoch();
  const expired = db.prepare("SELECT cmd_id FROM commands WHERE status IN ('pending','sent') AND expires_at < ?").all(now);
  for (const c of expired) {
    q.markStatus.run('expired', c.cmd_id);
    emit('command', { level: 'warn', cmd_id: c.cmd_id, message: `Lệnh ${c.cmd_id} hết hạn mà chưa có ack` });
  }
  // Chỉ gửi lại khi máy đang online. Máy offline thì broker đã giữ tin trong persistent session.
  const cutoff = new Date(Date.now() - config.retryAfterSec * 1000).toISOString();
  const due = db.prepare(`
    SELECT c.cmd_id, c.attempts FROM commands c JOIN devices d ON d.device_id = c.device_id
    WHERE c.status IN ('pending','sent') AND d.online = 1 AND c.last_sent_at < ?`).all(cutoff);
  for (const c of due) {
    if (c.attempts >= config.maxAttempts) {
      q.markStatus.run('failed', c.cmd_id);
      emit('command', { level: 'error', cmd_id: c.cmd_id, message: `Lệnh ${c.cmd_id} thất bại sau ${c.attempts} lần gửi` });
    } else {
      emit('command', { level: 'warn', cmd_id: c.cmd_id, message: `Chưa có ack cho ${c.cmd_id}, gửi lại lần ${c.attempts + 1}` });
      sendCommand(c.cmd_id);
    }
  }
}, 3000).unref();

setInterval(() => {
  const cutoff = new Date(Date.now() - config.offlineAfterSec * 1000).toISOString();
  const stale = db.prepare('SELECT device_id FROM devices WHERE online = 1 AND (last_seen IS NULL OR last_seen < ?)').all(cutoff);
  for (const d of stale) {
    db.prepare('UPDATE devices SET online = 0 WHERE device_id = ?').run(d.device_id);
    emit('device', { level: 'warn', device_id: d.device_id, message: `Máy ${d.device_id} offline (quá ${config.offlineAfterSec}s không có heartbeat)` });
  }
}, 10000).unref();

// ---------------------------------------------------------------------------
// Webhook Tingee
// ---------------------------------------------------------------------------
function handleTingeeWebhook(req, res) {
  const raw = Buffer.isBuffer(req.body) ? req.body.toString('utf8') : '';
  const ts = req.get('x-request-timestamp');
  const sig = req.get('x-signature');

  if (!tingee.verify(config.tingeeSecret, ts, raw, sig)) {
    emit('webhook', { level: 'error', message: 'Webhook bị từ chối: sai chữ ký x-signature' });
    return res.status(401).json({ code: '401', message: 'Invalid signature' });
  }
  const sentAt = tingee.parseVnTimestamp(ts);
  if (!sentAt || Math.abs(Date.now() - sentAt.getTime()) > config.webhookMaxSkewSec * 1000) {
    emit('webhook', { level: 'error', message: `Webhook bị từ chối: timestamp ${ts} quá cũ` });
    return res.status(401).json({ code: '401', message: 'Stale timestamp' });
  }

  let body;
  try { body = JSON.parse(raw); } catch {
    return res.status(400).json({ code: '400', message: 'Invalid JSON' });
  }
  const code = typeof body.transactionCode === 'string' ? body.transactionCode.trim() : '';
  const amount = Number(body.amount);
  if (!code || !Number.isFinite(amount) || amount <= 0) {
    return res.status(400).json({ code: '400', message: 'Missing transactionCode or amount' });
  }
  if (body.type && body.type !== 'credit') {
    emit('webhook', { message: `Bỏ qua giao dịch ${code} loại ${body.type}` });
    return res.json({ code: '00', message: 'Ignored (not credit)' });
  }

  const va = body.vaAccountNumber ? String(body.vaAccountNumber) : null;
  const device = va ? q.getDeviceByVa.get(va) : null;

  // Lưu trước. transaction_code UNIQUE nên webhook gửi lại sẽ không tạo bản ghi thứ hai.
  const ins = q.insertTxn.run(code, device?.device_id ?? null, va, Math.round(amount), str(body.content, 200),
    str(body.bank, 64), str(body.transactionDate, 20), raw, nowIso());
  if (ins.changes === 0) {
    emit('webhook', { level: 'warn', message: `Webhook trùng ${code}, đã xử lý trước đó nên bỏ qua` });
    return res.json({ code: '00', message: 'Duplicate ignored' });
  }
  emit('webhook', { message: `Nhận giao dịch ${code}: +${Math.round(amount)}đ vào ${va}` });

  if (!device) {
    emit('webhook', { level: 'warn', message: `Không có máy nào gắn với VA ${va}` });
    return res.json({ code: '00', message: 'Success (no device)' });
  }
  if (device.disabled) {
    emit('webhook', { level: 'warn', message: `Máy ${device.device_id} đang bị khoá, không gửi thông báo` });
    return res.json({ code: '00', message: 'Success (device disabled)' });
  }

  try {
    const cmd = createCommand(device, 'payment.success', {
      transaction_code: code,
      amount: Math.round(amount),
      content: str(body.content, 120) ?? '',
      bank: str(body.bank, 32) ?? '',
      va_account: device.va_account,
      paid_at: tingee.prettyTransactionDate(body.transactionDate),
    });
    q.setTxnCmd.run(cmd.cmd_id, code);
  } catch (err) {
    emit('system', { level: 'error', message: `Không tạo được lệnh báo tiền: ${err.message}` });
  }
  return res.json({ code: '00', message: 'Success' });
}

// ---------------------------------------------------------------------------
// HTTP API
// ---------------------------------------------------------------------------
const app = express();
app.disable('x-powered-by');

// Webhook cần body gốc (chưa parse) để kiểm chữ ký, nên khai báo trước express.json().
app.post('/api/webhooks/tingee', express.raw({ type: '*/*', limit: '64kb' }), handleTingeeWebhook);
app.use(express.json({ limit: '64kb' }));
app.use(express.static(path.join(__dirname, '..', 'public')));

app.get('/api/health', (req, res) => res.json({ ok: true, mqtt_connected: mqttConnected, simulator: config.simulatorEnabled }));

app.post('/api/devices/register', (req, res) => {
  if (!safeEqual(req.get('x-provision-token'), config.provisionToken)) {
    emit('http', { level: 'error', message: 'Từ chối đăng ký: sai hoặc thiếu X-Provision-Token' });
    return res.status(401).json({ error: 'invalid_provision_token' });
  }
  const mac = normalizeMac(req.body?.mac);
  if (!MAC_RE.test(mac)) return res.status(400).json({ error: 'invalid_mac', message: 'mac phải gồm 12 ký tự hex' });

  let qr = null;
  if (req.body?.qr_name != null && req.body.qr_name !== '') {
    qr = normalizeQr(req.body.qr_name);
    if (!QR_RE.test(qr)) return res.status(400).json({ error: 'invalid_qr_name', message: 'qr_name chỉ gồm A-Z, 0-9, _ và -, tối đa 32 ký tự' });
  }
  const fw = str(req.body?.firmware_version, 32);
  const hw = str(req.body?.hardware, 32);
  const now = nowIso();

  let device = q.getDevice.get(mac);
  let created = false;
  if (!device) {
    const qrName = qr ?? `QR_${mac.slice(-4)}`;
    const r = q.insertDevice.run(mac, mac, `ESP32 ${mac.slice(-4)}`, qrName, `VA${mac}`, mac,
      config.mqttDeviceUser, JSON.stringify(topicsFor(qrName, mac)), fw, hw, now, now);
    created = r.changes === 1;
  } else {
    if (device.disabled) return res.status(403).json({ error: 'device_disabled' });
    q.touchRegistration.run(fw, hw, now, mac);
    if (qr && qr !== device.qr_name) {
      q.updateConfig.run(qr, device.name, JSON.stringify(topicsFor(qr, mac)), device.config_version + 1, now, mac);
    }
  }
  device = q.getDevice.get(mac);
  emit('http', { device_id: mac, message: created ? `Đăng ký máy mới ${mac}` : `Máy ${mac} đăng ký lại, dùng bản ghi cũ` });
  publishConfig(device);

  const topics = JSON.parse(device.topics);
  res.json({
    device_id: device.device_id,
    created,
    qr_name: device.qr_name,
    va_account: device.va_account,
    broker: config.publicMqttHost,
    port: config.publicMqttPort,
    tls: false,
    config_version: device.config_version,
    mqtt: {
      client_id: device.mqtt_client_id,
      username: config.mqttDeviceUser,
      password: config.mqttDevicePass,
    },
    topics,
  });
});

app.get('/api/devices', (req, res) => res.json(q.listDevices.all().map(deviceView)));

function findDevice(req, res) {
  const d = q.getDevice.get(normalizeMac(req.params.id));
  if (!d) res.status(404).json({ error: 'device_not_found' });
  return d;
}

app.get('/api/devices/:id', (req, res) => {
  const d = findDevice(req, res);
  if (d) res.json({ ...deviceView(d), commands: q.listCmds.all(d.device_id, 20) });
});

app.patch('/api/devices/:id', (req, res) => {
  const d = findDevice(req, res);
  if (!d) return;
  let qrName = d.qr_name;
  let name = d.name;
  if (req.body?.qr_name !== undefined) {
    qrName = normalizeQr(req.body.qr_name);
    if (!QR_RE.test(qrName)) return res.status(400).json({ error: 'invalid_qr_name', message: 'qr_name chỉ gồm A-Z, 0-9, _ và -, tối đa 32 ký tự' });
  }
  if (req.body?.name !== undefined) name = String(req.body.name).slice(0, 64);
  const qrChanged = qrName !== d.qr_name;
  const version = qrChanged || name !== d.name ? d.config_version + 1 : d.config_version;
  q.updateConfig.run(qrName, name, JSON.stringify(topicsFor(qrName, d.mac)), version, nowIso(), d.device_id);
  const updated = q.getDevice.get(d.device_id);
  if (qrChanged) emit('device', { device_id: d.device_id, message: `Đổi QR máy ${d.device_id}: ${d.qr_name} → ${qrName} (config v${version})` });
  publishConfig(updated);
  res.json(deviceView(updated));
});

app.post('/api/devices/:id/commands', (req, res) => {
  const d = findDevice(req, res);
  if (!d) return;
  const type = String(req.body?.type ?? '');
  if (!['display', 'ping'].includes(type)) return res.status(400).json({ error: 'invalid_type', message: 'type phải là display hoặc ping' });
  const cmd = createCommand(d, type, { text: String(req.body?.text ?? '').slice(0, 200) });
  res.status(202).json(cmd);
});

app.delete('/api/devices/:id', (req, res) => {
  const d = findDevice(req, res);
  if (!d) return;
  const topics = JSON.parse(d.topics);
  // Xoá tin retained để máy (hoặc máy khác dùng lại MAC) không nhận cấu hình cũ.
  publish(topics.config, null, { retain: true }).catch(() => {});
  publish(topics.status, null, { retain: true }).catch(() => {});
  q.deleteDevice.run(d.device_id);
  emit('device', { device_id: d.device_id, level: 'warn', message: `Đã xoá máy ${d.device_id}` });
  res.status(204).end();
});

app.get('/api/transactions', (req, res) => {
  const limit = Math.min(Number(req.query.limit) || 50, 500);
  res.json(q.listTxns.all(limit).map(({ raw, ...t }) => t));
});

app.get('/api/events', (req, res) => {
  res.set({ 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache', Connection: 'keep-alive' });
  res.flushHeaders();
  for (const e of recentEvents.slice(-100)) res.write(`data: ${JSON.stringify(e)}\n\n`);
  sseClients.add(res);
  const ping = setInterval(() => res.write(': ping\n\n'), 20000);
  req.on('close', () => {
    clearInterval(ping);
    sseClients.delete(res);
  });
});

// Giả lập Tingee: tạo payload giống Tingee, ký HMAC rồi POST vào chính webhook ở trên.
if (config.simulatorEnabled) {
  app.post('/api/sim/tingee', async (req, res) => {
    const b = req.body ?? {};
    const now = new Date();
    const payload = {
      clientId: 'sim-tingee',
      transactionCode: b.transaction_code || `SIM${tingee.formatTransactionDate(now)}${crypto.randomBytes(2).toString('hex').toUpperCase()}`,
      amount: Number(b.amount ?? 50000),
      content: String(b.content ?? 'Thanh toan test'),
      bank: 'SIMBANK',
      accountNumber: '0123456789',
      vaAccountNumber: String(b.va_account ?? ''),
      transactionDate: tingee.formatTransactionDate(now),
      type: 'credit',
      additionalData: [],
    };
    const raw = JSON.stringify(payload);
    const tsDate = b.tamper === 'stale_timestamp' ? new Date(now.getTime() - 10 * 60 * 1000) : now;
    const ts = tingee.formatRequestTimestamp(tsDate);
    const secret = b.tamper === 'bad_signature' ? 'wrong-secret' : config.tingeeSecret;
    const r = await fetch(`http://127.0.0.1:${config.port}/api/webhooks/tingee`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        'x-request-id': crypto.randomUUID(),
        'x-request-timestamp': ts,
        'x-signature': tingee.sign(secret, ts, raw),
      },
      body: raw,
    });
    const webhookResponse = await r.json().catch(() => null);
    res.json({ sent: payload, webhook_status: r.status, webhook_response: webhookResponse });
  });
}

const server = app.listen(config.port, () => {
  emit('system', { message: `Backend chạy ở cổng ${config.port}. MQTT công khai cho ESP32: ${config.publicMqttHost}:${config.publicMqttPort}` });
});

function shutdown() {
  server.close();
  bus.end(false, () => process.exit(0));
  setTimeout(() => process.exit(0), 3000).unref();
}
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);
