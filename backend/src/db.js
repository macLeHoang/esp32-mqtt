import { DatabaseSync } from 'node:sqlite';
import fs from 'node:fs';
import path from 'node:path';

// Migration đánh số tăng dần. Chỉ thêm migration mới, không sửa migration cũ.
const MIGRATIONS = [
  {
    version: 1,
    name: 'init devices, transactions, commands',
    sql: `
      CREATE TABLE devices (
        device_id              TEXT PRIMARY KEY,           -- = MAC
        mac                    TEXT NOT NULL UNIQUE,
        name                   TEXT,
        qr_name                TEXT NOT NULL,
        va_account             TEXT NOT NULL UNIQUE,       -- tài khoản ảo (giả lập) gắn với máy
        mqtt_client_id         TEXT NOT NULL UNIQUE,
        mqtt_username          TEXT NOT NULL,              -- tham chiếu credential, không lưu mật khẩu
        topics                 TEXT NOT NULL,              -- JSON topic mapping
        config_version         INTEGER NOT NULL DEFAULT 1,
        applied_config_version INTEGER,                    -- version ESP32 đã ack
        firmware_version       TEXT,
        hardware               TEXT,
        online                 INTEGER NOT NULL DEFAULT 0,
        last_seen              TEXT,
        last_status            TEXT,
        disabled               INTEGER NOT NULL DEFAULT 0,
        registered_at          TEXT NOT NULL,
        updated_at             TEXT NOT NULL
      );

      CREATE TABLE transactions (
        id               INTEGER PRIMARY KEY AUTOINCREMENT,
        transaction_code TEXT NOT NULL UNIQUE,             -- khoá chống trùng webhook
        device_id        TEXT REFERENCES devices(device_id) ON DELETE SET NULL,
        va_account       TEXT,
        amount           INTEGER NOT NULL,
        content          TEXT,
        bank             TEXT,
        transaction_date TEXT,
        cmd_id           TEXT,
        raw              TEXT NOT NULL,
        received_at      TEXT NOT NULL
      );

      CREATE TABLE commands (
        cmd_id       TEXT PRIMARY KEY,
        device_id    TEXT NOT NULL REFERENCES devices(device_id) ON DELETE CASCADE,
        type         TEXT NOT NULL,
        payload      TEXT NOT NULL,
        status       TEXT NOT NULL,      -- pending | sent | acked | expired | failed
        attempts     INTEGER NOT NULL DEFAULT 0,
        expires_at   INTEGER NOT NULL,   -- epoch giây
        created_at   TEXT NOT NULL,
        last_sent_at TEXT,
        acked_at     TEXT,
        ack          TEXT
      );

      CREATE INDEX idx_commands_status ON commands(status);
      CREATE INDEX idx_transactions_device ON transactions(device_id);
    `,
  },
];

export function openDb(file) {
  if (file !== ':memory:') fs.mkdirSync(path.dirname(file), { recursive: true });
  const db = new DatabaseSync(file);
  db.exec('PRAGMA journal_mode = WAL; PRAGMA foreign_keys = ON; PRAGMA busy_timeout = 3000;');
  db.exec(`CREATE TABLE IF NOT EXISTS schema_migrations (
    version INTEGER PRIMARY KEY, name TEXT NOT NULL, applied_at TEXT NOT NULL)`);

  const applied = new Set(db.prepare('SELECT version FROM schema_migrations').all().map((r) => r.version));
  for (const m of MIGRATIONS) {
    if (applied.has(m.version)) continue;
    db.exec('BEGIN');
    try {
      db.exec(m.sql);
      db.prepare('INSERT INTO schema_migrations (version, name, applied_at) VALUES (?, ?, ?)')
        .run(m.version, m.name, new Date().toISOString());
      db.exec('COMMIT');
      console.log(`[db] migration ${m.version} applied: ${m.name}`);
    } catch (err) {
      db.exec('ROLLBACK');
      throw err;
    }
  }
  return db;
}
