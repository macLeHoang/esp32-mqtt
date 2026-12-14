function env(name, fallback) {
  const value = process.env[name] ?? fallback;
  if (value === undefined || value === '') {
    throw new Error(`Thiếu biến môi trường ${name}`);
  }
  return value;
}

export const config = {
  port: Number(env('PORT', '3000')),
  mqttUrl: env('MQTT_URL', 'mqtt://localhost:1883'),
  mqttBackendUser: env('MQTT_BACKEND_USER', 'backend'),
  mqttBackendPass: env('MQTT_BACKEND_PASS'),
  mqttDeviceUser: env('MQTT_DEVICE_USER', 'device'),
  mqttDevicePass: env('MQTT_DEVICE_PASS'),
  publicMqttHost: env('PUBLIC_MQTT_HOST'),
  publicMqttPort: Number(env('PUBLIC_MQTT_PORT', '1883')),
  provisionToken: env('PROVISION_TOKEN'),
  tingeeSecret: env('TINGEE_SECRET'),
  simulatorEnabled: env('SIMULATOR_ENABLED', 'false') === 'true',
  dbPath: env('DB_PATH', './data/app.db'),
  // Lệnh (ví dụ báo tiền) hết hạn sau bao lâu thì ESP32 không phát nữa
  commandTtlSec: Number(env('COMMAND_TTL_SEC', '300')),
  // Gửi lại lệnh chưa có ack sau bao nhiêu giây, tối đa bao nhiêu lần
  retryAfterSec: Number(env('RETRY_AFTER_SEC', '10')),
  maxAttempts: Number(env('MAX_ATTEMPTS', '5')),
  // Không nhận heartbeat quá bấy nhiêu giây thì coi là offline
  offlineAfterSec: Number(env('OFFLINE_AFTER_SEC', '90')),
  // Webhook có timestamp lệch quá bấy nhiêu giây bị từ chối
  webhookMaxSkewSec: Number(env('WEBHOOK_MAX_SKEW_SEC', '300')),
};
