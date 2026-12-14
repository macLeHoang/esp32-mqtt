// Test tích hợp chạy trên stack Docker đang chạy (docker compose up -d).
// Dùng client MQTT giả lập ESP32 để kiểm luồng: đăng ký → topic động → webhook → MQTT → ack.
// Chạy: cd backend && npm test
import { test, before, after } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import mqtt from 'mqtt';

function loadEnv() {
  const file = new URL('../../.env', import.meta.url);
  const out = {};
  for (const line of fs.readFileSync(file, 'utf8').split(/\r?\n/)) {
    const m = /^\s*([A-Z0-9_]+)\s*=\s*(.*)\s*$/.exec(line);
    if (m) out[m[1]] = m[2];
  }
  return out;
}

const env = loadEnv();
const BASE = process.env.BASE_URL ?? `http://localhost:${env.HTTP_PORT ?? 3000}`;
const MQTT_URL = process.env.MQTT_URL ?? `mqtt://localhost:${env.MQTT_PORT ?? 1883}`;
const RETRY_AFTER_SEC = Number(env.RETRY_AFTER_SEC ?? 10);
const MAC_A = 'AA00000000A1';
const MAC_B = 'AA00000000B2';
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function http(method, path, body, headers = {}) {
  const r = await fetch(BASE + path, {
    method,
    headers: { 'content-type': 'application/json', ...headers },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  const text = await r.text();
  let json = null;
  try { json = text ? JSON.parse(text) : null; } catch { json = text; }
  return { status: r.status, body: json };
}

const register = (mac, extra = {}, token = env.PROVISION_TOKEN) =>
  http('POST', '/api/devices/register', { mac, firmware_version: 'test', hardware: 'SIM', ...extra },
    token === null ? {} : { 'x-provision-token': token });
const simulate = (body) => http('POST', '/api/sim/tingee', body);

async function until(fn, { timeout = 5000, interval = 150, label = 'điều kiện' } = {}) {
  const end = Date.now() + timeout;
  let last;
  while (Date.now() < end) {
    last = await fn();
    if (last) return last;
    await sleep(interval);
  }
  throw new Error(`Hết thời gian chờ: ${label}`);
}

async function getDevice(mac) {
  return (await http('GET', `/api/devices/${mac}`)).body;
}

async function txnByCode(code) {
  const list = (await http('GET', '/api/transactions?limit=500')).body;
  return list.filter((t) => t.transaction_code === code);
}

// Kết nối MQTT và trả về mã lỗi CONNACK nếu bị từ chối.
function connectExpectRefused(opts) {
  return new Promise((resolve, reject) => {
    const c = mqtt.connect(MQTT_URL, { reconnectPeriod: 0, connectTimeout: 4000, ...opts });
    c.once('connect', () => { c.end(true); reject(new Error('Broker cho phép kết nối, đáng lẽ phải từ chối')); });
    c.once('error', (err) => { c.end(true); resolve(err.code); });
  });
}

// Client MQTT đóng vai ESP32: client id = MAC, persistent session, LWT, tự ack lệnh.
class SimDevice {
  constructor(mac) {
    this.mac = mac;
    this.messages = [];
    this.waiters = [];
    this.autoAck = true;
    this.config = null;
  }

  async connect({ clean = false } = {}) {
    this.client = mqtt.connect(MQTT_URL, {
      clientId: this.mac,
      username: 'device',
      password: env.MQTT_DEVICE_PASS,
      clean,
      reconnectPeriod: 0,
      will: { topic: `devices/${this.mac}/status`, payload: JSON.stringify({ online: false, reason: 'lwt' }), qos: 1, retain: true },
    });
    this.client.on('message', (topic, buf, packet) => this.onMessage(topic, buf, packet));
    await new Promise((resolve, reject) => {
      this.client.once('connect', resolve);
      this.client.once('error', reject);
    });
    await this.pub(`devices/${this.mac}/status`, { online: true, fw: 'sim' }, { retain: true });
  }

  onMessage(topic, buf, packet) {
    const text = buf.toString();
    let body = null;
    try { body = JSON.parse(text); } catch { /* không phải JSON */ }
    const msg = { topic, body, retain: packet.retain };
    this.messages.push(msg);
    if (topic === `devices/${this.mac}/config` && body) this.config = body;
    if (this.autoAck && body?.cmd_id && this.config) {
      this.pub(this.config.topics.response, { cmd_id: body.cmd_id, status: 'done' }).catch(() => {});
    }
    for (const w of [...this.waiters]) {
      if (w.pred(msg)) {
        this.waiters.splice(this.waiters.indexOf(w), 1);
        clearTimeout(w.timer);
        w.resolve(msg);
      }
    }
  }

  waitFor(pred, { from = 0, timeout = 5000, label = 'tin nhắn' } = {}) {
    const found = this.messages.slice(from).find(pred);
    if (found) return Promise.resolve(found);
    return new Promise((resolve, reject) => {
      const w = { pred, resolve };
      w.timer = setTimeout(() => {
        this.waiters.splice(this.waiters.indexOf(w), 1);
        reject(new Error(`${this.mac}: không nhận được ${label} trong ${timeout}ms`));
      }, timeout);
      this.waiters.push(w);
    });
  }

  sub(topic) {
    return new Promise((resolve, reject) =>
      this.client.subscribe(topic, { qos: 1 }, (err, granted) => (err ? reject(err) : resolve(granted))));
  }

  unsub(topic) {
    return new Promise((resolve, reject) => this.client.unsubscribe(topic, (err) => (err ? reject(err) : resolve())));
  }

  pub(topic, obj, opts = {}) {
    return new Promise((resolve, reject) =>
      this.client.publish(topic, JSON.stringify(obj), { qos: 1, ...opts }, (err) => (err ? reject(err) : resolve())));
  }

  end() {
    return new Promise((resolve) => (this.client ? this.client.end(false, {}, resolve) : resolve()));
  }

  kill() {
    // Đóng socket đột ngột (giống mất điện / mất Wi-Fi) để broker phát LWT.
    this.client.stream.destroy();
    this.client.end(true);
  }
}

// Client backend để quan sát những gì thực sự đi qua broker.
async function observer(topics) {
  const c = mqtt.connect(MQTT_URL, { username: 'backend', password: env.MQTT_BACKEND_PASS, reconnectPeriod: 0 });
  await new Promise((resolve, reject) => { c.once('connect', resolve); c.once('error', reject); });
  const seen = [];
  c.on('message', (topic, buf, packet) => { if (!packet.retain) seen.push({ topic, text: buf.toString() }); });
  await new Promise((resolve) => c.subscribe(topics, { qos: 1 }, resolve));
  return { seen, end: () => c.end(true) };
}

async function wipeSession(mac) {
  const c = mqtt.connect(MQTT_URL, { clientId: mac, username: 'device', password: env.MQTT_DEVICE_PASS, clean: true, reconnectPeriod: 0 });
  await new Promise((resolve) => { c.once('connect', resolve); c.once('error', resolve); });
  await new Promise((resolve) => c.end(false, {}, resolve));
}

const devA = new SimDevice(MAC_A);
const devB = new SimDevice(MAC_B);
let regA;
let regB;

before(async () => {
  const health = await http('GET', '/api/health');
  assert.equal(health.status, 200, 'Backend chưa chạy. Hãy chạy docker compose up -d trước.');
  assert.equal(health.body.mqtt_connected, true, 'Backend chưa kết nối MQTT');
  for (const mac of [MAC_A, MAC_B]) {
    await http('DELETE', `/api/devices/${mac}`);
    await wipeSession(mac);
  }
});

after(async () => {
  await devA.end();
  await devB.end();
  for (const mac of [MAC_A, MAC_B]) {
    await http('DELETE', `/api/devices/${mac}`);
    await wipeSession(mac);
  }
});

test('1. Broker từ chối kết nối ẩn danh và sai mật khẩu', async () => {
  const anon = await connectExpectRefused({ clientId: 'anon-test' });
  assert.ok([4, 5, 134, 135].includes(anon), `mã lỗi ẩn danh: ${anon}`);
  const wrong = await connectExpectRefused({ clientId: 'wrong-pass', username: 'device', password: 'sai-mat-khau' });
  assert.ok([4, 5, 134, 135].includes(wrong), `mã lỗi sai mật khẩu: ${wrong}`);
});

test('2. Đăng ký bị từ chối khi thiếu token, sai token, MAC sai, qr_name chứa wildcard', async () => {
  assert.equal((await register(MAC_A, {}, null)).status, 401);
  assert.equal((await register(MAC_A, {}, 'sai-token')).status, 401);
  assert.equal((await register('XYZ123')).body.error, 'invalid_mac');
  assert.equal((await register(MAC_A, { qr_name: 'A/#' })).body.error, 'invalid_qr_name');
  assert.equal((await register(MAC_A, { qr_name: 'A+B' })).body.error, 'invalid_qr_name');
  assert.equal((await getDevice(MAC_A)).error, 'device_not_found', 'không được tạo bản ghi khi request bị từ chối');
});

test('3. Đăng ký idempotent: gọi hai lần cùng MAC chỉ có một bản ghi', async () => {
  const first = await register(MAC_A);
  assert.equal(first.status, 200);
  assert.equal(first.body.created, true);
  assert.equal(first.body.device_id, MAC_A);
  assert.equal(first.body.topics.control, `qr/QR_00A1/${MAC_A}/control`);
  assert.equal(first.body.mqtt.client_id, MAC_A);

  // Gửi MAC dạng chữ thường có dấu ':' để kiểm chuẩn hoá
  const second = await register('aa:00:00:00:00:a1');
  assert.equal(second.status, 200);
  assert.equal(second.body.created, false);
  assert.equal(second.body.config_version, first.body.config_version);

  const all = (await http('GET', '/api/devices')).body.filter((d) => d.mac === MAC_A);
  assert.equal(all.length, 1);
  regA = second.body;
  devA.config = { topics: regA.topics };
});

test('4. ESP32 nhận config retained với topic do backend cấp', async () => {
  await devA.connect();
  const mark = devA.messages.length;
  await devA.sub(regA.topics.config);
  const cfg = await devA.waitFor((m) => m.topic === regA.topics.config, { from: mark, label: 'config retained' });
  assert.equal(cfg.retain, true);
  assert.equal(cfg.body.qr_name, 'QR_00A1');
  assert.equal(cfg.body.topics.control, regA.topics.control);
  const granted = await devA.sub(regA.topics.control);
  assert.equal(granted[0].qos, 1);
  await until(async () => (await getDevice(MAC_A)).online, { label: 'backend thấy máy A online' });
});

test('5. Biến động số dư: webhook hợp lệ → ESP32 nhận payment.success → ack → backend ghi nhận', async () => {
  const mark = devA.messages.length;
  const r = await simulate({ va_account: regA.va_account, amount: 50000, content: 'Thanh toan don 42' });
  assert.equal(r.status, 200);
  assert.equal(r.body.webhook_status, 200);
  assert.equal(r.body.webhook_response.code, '00');
  const code = r.body.sent.transactionCode;

  const msg = await devA.waitFor((m) => m.topic === regA.topics.control && m.body?.transaction_code === code,
    { from: mark, label: 'payment.success' });
  assert.equal(msg.body.type, 'payment.success');
  assert.equal(msg.body.amount, 50000);
  assert.equal(msg.body.content, 'Thanh toan don 42');
  assert.match(msg.body.cmd_id, /^pay_/);
  assert.ok(msg.body.expires_at > Date.now() / 1000);

  const [txn] = await until(async () => {
    const t = await txnByCode(code);
    return t[0]?.cmd_status === 'acked' && t;
  }, { label: 'giao dịch được ack' });
  assert.equal(txn.device_id, MAC_A);
  assert.equal(txn.amount, 50000);
});

test('6. Webhook gửi lại cùng transactionCode: một giao dịch, ESP32 nhận đúng một lần', async () => {
  const code = `DUP${Date.now()}`;
  const mark = devA.messages.length;
  const first = await simulate({ va_account: regA.va_account, amount: 20000, transaction_code: code });
  assert.equal(first.body.webhook_response.message, 'Success');
  const second = await simulate({ va_account: regA.va_account, amount: 20000, transaction_code: code });
  assert.equal(second.body.webhook_status, 200, 'webhook trùng vẫn phải trả 200 để Tingee ngừng gửi lại');
  assert.equal(second.body.webhook_response.message, 'Duplicate ignored');

  await devA.waitFor((m) => m.body?.transaction_code === code, { from: mark, label: 'payment' });
  await sleep(1500);
  const delivered = devA.messages.slice(mark).filter((m) => m.body?.transaction_code === code);
  assert.equal(delivered.length, 1);
  assert.equal((await txnByCode(code)).length, 1);
});

test('7. Webhook sai chữ ký hoặc timestamp cũ bị từ chối, không ghi giao dịch', async () => {
  const before = (await http('GET', '/api/transactions?limit=500')).body.length;
  const bad = await simulate({ va_account: regA.va_account, amount: 999000, tamper: 'bad_signature' });
  assert.equal(bad.body.webhook_status, 401);
  const stale = await simulate({ va_account: regA.va_account, amount: 999000, tamper: 'stale_timestamp' });
  assert.equal(stale.body.webhook_status, 401);
  const noHeaders = await http('POST', '/api/webhooks/tingee', { transactionCode: 'X', amount: 1 });
  assert.equal(noHeaders.status, 401);
  const after = (await http('GET', '/api/transactions?limit=500')).body.length;
  assert.equal(after, before);
});

test('8. VA không thuộc máy nào: vẫn trả 00, lưu giao dịch, không gửi lệnh', async () => {
  const r = await simulate({ va_account: 'VA_KHONG_TON_TAI', amount: 10000 });
  assert.equal(r.body.webhook_status, 200);
  assert.equal(r.body.webhook_response.code, '00');
  const [t] = await txnByCode(r.body.sent.transactionCode);
  assert.equal(t.device_id, null);
  assert.equal(t.cmd_id, null);
});

test('9. ACL: máy A không đọc được topic của máy B và không giả được lệnh báo tiền', async () => {
  regB = (await register(MAC_B)).body;
  devB.config = { topics: regB.topics };
  await devB.connect();
  await devB.sub(regB.topics.config);
  await devB.sub(regB.topics.control);

  // Mosquitto acl_file kiểm quyền đọc lúc giao tin, không phải lúc SUBSCRIBE,
  // nên ở đây kiểm điều quan trọng: máy A không NHẬN được gì của máy B.
  const fromA = devA.messages.length;
  await devA.sub(regB.topics.control);
  await devA.sub(regB.topics.config);
  await devA.sub('qr/#');
  await devA.sub('devices/#');
  const r = await simulate({ va_account: regB.va_account, amount: 40000 });
  const code = r.body.sent.transactionCode;
  await devB.waitFor((m) => m.body?.transaction_code === code, { label: 'máy B nhận tiền của B' });
  await sleep(1000);
  const leakedToA = devA.messages.slice(fromA).filter((m) => m.topic.includes(MAC_B));
  assert.deepEqual(leakedToA, [], 'máy A không được nhận tin (kể cả retained) của máy B');
  for (const t of [regB.topics.control, regB.topics.config, 'qr/#', 'devices/#']) await devA.unsub(t);

  const obs = await observer(['qr/+/+/control', `devices/${MAC_B}/status`]);
  await devA.pub(regA.topics.control, { type: 'payment.success', cmd_id: 'fake_1', amount: 1000000 });
  await devA.pub(regB.topics.control, { type: 'payment.success', cmd_id: 'fake_2', amount: 1000000 });
  await devA.pub(`devices/${MAC_B}/status`, { online: false, reason: 'spoof' });
  await sleep(1500);
  obs.end();
  const leaked = obs.seen.filter((m) => m.text.includes('fake_') || m.text.includes('spoof'));
  assert.deepEqual(leaked, [], 'broker không được chuyển tiếp tin giả');
});

test('10. Đổi QR: máy nhận config mới, chuyển sang topic mới, thanh toán đi topic mới', async () => {
  const oldTopics = regA.topics;
  const obs = await observer([oldTopics.control]);
  const mark = devA.messages.length;

  const patched = await http('PATCH', `/api/devices/${MAC_A}`, { qr_name: 'machine_01' });
  assert.equal(patched.status, 200);
  assert.equal(patched.body.qr_name, 'MACHINE_01');
  const newControl = `qr/MACHINE_01/${MAC_A}/control`;

  const cfg = await devA.waitFor((m) => m.topic === oldTopics.config && m.body?.config_version === regA.config_version + 1,
    { from: mark, label: 'config mới' });
  assert.equal(cfg.body.topics.control, newControl);

  // Làm giống firmware: subscribe topic mới trước, bỏ topic cũ sau, rồi ack config.
  await devA.sub(newControl);
  await devA.unsub(oldTopics.control);
  await devA.pub(cfg.body.topics.response, { type: 'config.ack', config_version: cfg.body.config_version });
  await until(async () => (await getDevice(MAC_A)).applied_config_version === cfg.body.config_version,
    { label: 'backend ghi nhận config đã áp dụng' });

  const from = devA.messages.length;
  const r = await simulate({ va_account: regA.va_account, amount: 30000 });
  const msg = await devA.waitFor((m) => m.body?.transaction_code === r.body.sent.transactionCode, { from, label: 'payment trên topic mới' });
  assert.equal(msg.topic, newControl);
  await sleep(500);
  obs.end();
  assert.equal(obs.seen.length, 0, 'không còn gì publish lên topic cũ');

  const bad = await http('PATCH', `/api/devices/${MAC_A}`, { qr_name: 'BAD/#' });
  assert.equal(bad.status, 400);
  regA = { ...regA, topics: cfg.body.topics, config_version: cfg.body.config_version };
});

test('11. Máy offline: tin QoS 1 được broker giữ và giao khi máy kết nối lại', async () => {
  await devA.end(); // ngắt kết nối nhưng giữ persistent session
  const r = await simulate({ va_account: regA.va_account, amount: 70000, content: 'Luc may offline' });
  assert.equal(r.body.webhook_status, 200);
  await sleep(500);

  const from = devA.messages.length;
  await devA.connect({ clean: false }); // không subscribe lại: subscription nằm trong session
  const msg = await devA.waitFor((m) => m.body?.transaction_code === r.body.sent.transactionCode,
    { from, timeout: 8000, label: 'payment giữ trong lúc offline' });
  assert.equal(msg.body.amount, 70000);
});

test('12. LWT: máy mất kết nối đột ngột thì backend đánh dấu offline', async () => {
  await until(async () => (await getDevice(MAC_B)).online, { label: 'máy B online' });
  devB.kill();
  await until(async () => (await getDevice(MAC_B)).online === false, { timeout: 8000, label: 'máy B offline qua LWT' });
  const d = await getDevice(MAC_B);
  assert.equal(d.last_status.reason, 'lwt');
});

test('13. Chưa có ack thì backend gửi lại cùng cmd_id, máy nhận bản trùng và bỏ qua được', { timeout: RETRY_AFTER_SEC * 1000 + 30000 }, async () => {
  devB.messages = [];
  devB.autoAck = false;
  await devB.connect({ clean: false });
  await until(async () => (await getDevice(MAC_B)).online, { label: 'máy B online lại' });

  const r = await simulate({ va_account: regB.va_account, amount: 15000 });
  const code = r.body.sent.transactionCode;
  const first = await devB.waitFor((m) => m.body?.transaction_code === code, { label: 'lần gửi 1' });
  const firstIdx = devB.messages.indexOf(first);
  const second = await devB.waitFor((m) => m.body?.transaction_code === code,
    { from: firstIdx + 1, timeout: RETRY_AFTER_SEC * 1000 + 10000, label: 'lần gửi lại' });
  assert.equal(second.body.cmd_id, first.body.cmd_id, 'gửi lại phải giữ nguyên cmd_id để máy chống trùng');

  await devB.pub(regB.topics.response, { cmd_id: first.body.cmd_id, status: 'done' });
  const [t] = await until(async () => {
    const list = await txnByCode(code);
    return list[0]?.cmd_status === 'acked' && list;
  }, { label: 'ack sau khi gửi lại' });
  assert.ok(t.cmd_attempts >= 2);
  devB.autoAck = true;
});

test('14. Lệnh hiển thị từ dashboard chỉ tới đúng máy', async () => {
  const fromA = devA.messages.length;
  const fromB = devB.messages.length;
  const r = await http('POST', `/api/devices/${MAC_A}/commands`, { type: 'display', text: 'Xin chao' });
  assert.equal(r.status, 202);
  const msg = await devA.waitFor((m) => m.body?.cmd_id === r.body.cmd_id, { from: fromA, label: 'lệnh display' });
  assert.equal(msg.body.text, 'Xin chao');
  await sleep(500);
  assert.equal(devB.messages.slice(fromB).filter((m) => m.body?.cmd_id === r.body.cmd_id).length, 0);
});
