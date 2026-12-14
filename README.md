# ESP32-S3 + MQTT: báo biến động số dư (môi trường test local)

Giả lập toàn bộ luồng báo chuyển khoản trên máy tính, chưa cần Tingee thật:

```
Dashboard (giả lập Tingee) ──webhook có chữ ký──► Backend ──MQTT──► Mosquitto ──► ESP32-S3 ──► in ra Serial
                                                     ▲                               │
                                                     └──────────── ack ◄─────────────┘
```

| Thành phần | Ở đâu | Ghi chú |
|---|---|---|
| Mosquitto 2.0.20 | `mosquitto/` | Bắt buộc đăng nhập, ACL theo client id (= MAC), persistent session |
| Backend + dashboard | `backend/` | Node 24, Express, mqtt.js, SQLite (`node:sqlite`) |
| Giả lập Tingee | `POST /api/sim/tingee` | Ký HMAC-SHA512 như Tingee rồi gọi webhook thật của backend |
| Firmware | `firmware/` | PlatformIO, Arduino core 2.0.17, esp-mqtt, ArduinoJson 7 |
| Test tích hợp | `backend/test/` | 14 test, dùng client MQTT đóng vai ESP32 |
| Test phần cứng | `tools/hw_test.py` | 8 bước trên ESP32 thật, đọc Serial và tự chấm đạt/không |
| Công cụ serial | `tools/serial_console.py` | Xem log, gửi lệnh cấu hình |

## Chạy

### 1. Broker + backend

```powershell
copy .env.example .env      # sửa PUBLIC_HOST = IP LAN của máy tính, đổi mật khẩu
docker compose up -d --build
```

Mở dashboard: http://localhost:3000

### 2. Test tích hợp (không cần ESP32)

```powershell
cd backend
npm install
npm test
```

### 3. Firmware

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\pip install platformio pyserial esptool
cd firmware
..\.venv\Scripts\pio run -t upload        # cổng COM3, sửa trong platformio.ini nếu khác
```

`platformio.ini` nạp bằng esptool v5 trong `.venv`. esptool 4.5.1 đi kèm PlatformIO hay lỗi
"No serial data received" với cổng USB-Serial/JTAG của board này.

### 4. Cấp Wi-Fi và địa chỉ server cho ESP32 (một lần, lưu trong NVS)

Mở serial monitor (`..\.venv\Scripts\pio device monitor`) rồi gõ:

```
scan
ssid <ten mang 2.4GHz>
pass <mat khau>
server http://<IP may tinh>:3000
```

ESP32 tự gọi `POST /api/devices/register`, nhận broker và topic, kết nối MQTT, rồi hiện trên dashboard.
Từ đó, mỗi lần bấm **Chuyển khoản** trong khung *Giả lập Tingee*, serial sẽ in:

```
==================================================
  BIEN DONG SO DU:  +50.000 VND
--------------------------------------------------
  Ma giao dich : SIM20261213235959A1B2
  Noi dung     : Thanh toan don 42
  ...
==================================================
```

Lệnh serial khác: `info`, `wifi`, `register`, `token <gia tri>`, `offline <giay>` (tắt Wi-Fi để test mất mạng),
`reset` (xoá NVS), `reboot`, `help`.

### 5. Test trên ESP32 thật

```powershell
.\.venv\Scripts\python tools\hw_test.py            # khoảng 2 phút, có bước mất Wi-Fi 60 giây
.\.venv\Scripts\python tools\hw_test.py --skip-slow # bỏ bước mất Wi-Fi
```

Script giữ cổng COM3 trong lúc chạy, nên đóng serial monitor trước.

## Topic

| Topic | Chiều | Nội dung | Retain |
|---|---|---|---|
| `devices/{mac}/config` | backend → ESP32 | `qr_name`, VA, topic, `config_version` | có |
| `devices/{mac}/status` | ESP32 → backend | online/offline (LWT), heartbeat 30 giây | có |
| `qr/{qr_name}/{mac}/control` | backend → ESP32 | `payment.success`, `display`, `ping` | không |
| `qr/{qr_name}/{mac}/response` | ESP32 → backend | ack theo `cmd_id`, `config.ack` | không |
| `qr/{qr_name}/{mac}/data` | ESP32 → backend | dự phòng cho dữ liệu cảm biến | không |

Tin báo tiền mà ESP32 nhận:

```json
{
  "type": "payment.success",
  "cmd_id": "pay_3f9c1a2b4d5e",
  "transaction_code": "SIM20261213235959A1B2",
  "amount": 50000,
  "content": "Thanh toan don 42",
  "bank": "SIMBANK",
  "va_account": "VA68EE8F4B47CC",
  "paid_at": "2026-12-13 23:59:59",
  "issued_at": 1797180000,
  "expires_at": 1797180300
}
```

## REST API

| Method | Đường dẫn | Mô tả |
|---|---|---|
| `POST` | `/api/devices/register` | ESP32 đăng ký (header `X-Provision-Token`). Idempotent theo MAC |
| `GET` | `/api/devices` | Danh sách máy |
| `GET` | `/api/devices/:mac` | Chi tiết máy + 20 lệnh gần nhất |
| `PATCH` | `/api/devices/:mac` | Đổi `qr_name` / `name` → tăng `config_version`, publish config retained |
| `POST` | `/api/devices/:mac/commands` | Gửi lệnh `display` hoặc `ping` |
| `DELETE` | `/api/devices/:mac` | Xoá máy và tin retained của máy |
| `POST` | `/api/webhooks/tingee` | Webhook Tingee: kiểm `x-signature`, `x-request-timestamp`, chống trùng `transactionCode` |
| `POST` | `/api/sim/tingee` | Giả lập Tingee (chỉ bật khi `SIMULATOR_ENABLED=true`) |
| `GET` | `/api/transactions` | Giao dịch + trạng thái báo về máy |
| `GET` | `/api/events` | Server-Sent Events cho log trực tiếp |
| `GET` | `/api/health` | Tình trạng backend và kết nối MQTT |

## Kết quả test (14/12/2026)

Máy test: ESP32-S3 (QFN56, rev 0.2, flash 8 MB, PSRAM 8 MB), MAC `68EE8F4B47CC`, cổng USB-Serial/JTAG COM3,
Wi-Fi gia đình 2.4 GHz (WPA2/WPA3). Broker và backend chạy trong Docker Desktop trên Windows 11.

**Test tích hợp `npm test`: 14/14 đạt**

| # | Kiểm tra |
|---|---|
| 1 | Broker từ chối kết nối ẩn danh và sai mật khẩu |
| 2 | Đăng ký bị từ chối khi thiếu/sai token, MAC sai, `qr_name` chứa `/`, `#`, `+` |
| 3 | Đăng ký idempotent: gọi hai lần cùng MAC (khác định dạng) chỉ có một bản ghi |
| 4 | Máy nhận config retained với topic do backend cấp |
| 5 | Webhook hợp lệ → `payment.success` → ack → backend ghi `acked` |
| 6 | Webhook gửi lại cùng `transactionCode`: một giao dịch, máy nhận đúng một lần |
| 7 | Webhook sai chữ ký, timestamp cũ, thiếu header: bị từ chối, không ghi giao dịch |
| 8 | VA không thuộc máy nào: trả `00`, lưu giao dịch, không gửi lệnh |
| 9 | ACL: máy A không nhận được tin (kể cả retained) của máy B, không giả được lệnh hay trạng thái |
| 10 | Đổi QR: config mới, chuyển topic, tiền đi topic mới, không còn gì trên topic cũ |
| 11 | Máy offline (persistent session): tin QoS 1 được giữ và giao khi kết nối lại |
| 12 | Mất kết nối đột ngột: LWT → backend đánh dấu offline |
| 13 | Không có ack → backend gửi lại cùng `cmd_id` |
| 14 | Lệnh hiển thị chỉ tới đúng máy |

**Test phần cứng `tools/hw_test.py`: 8/8 đạt**

| # | Kiểm tra trên ESP32 thật | Thời gian |
|---|---|---|
| 1 | Webhook → MQTT → Serial in `BIEN DONG SO DU: +50.000 VND` → ack | 0,8 s |
| 2 | Webhook gửi lại cùng mã giao dịch: Serial in đúng một lần | 5,3 s |
| 3 | Webhook sai chữ ký: Serial không in gì | 4,0 s |
| 4 | Lệnh hiển thị từ dashboard tới máy | 0,3 s |
| 5 | Đổi QR sang `MACHINE_01`: máy chuyển topic, ack config, nhận tiền trên topic mới | 2,0 s |
| 6 | Restart container Mosquitto: máy tự kết nối lại, vẫn nhận tiền | 10,3 s |
| 7 | Tắt Wi-Fi 60 s: backend nhận LWT (offline), tiền về lúc offline được in khi có mạng lại, bản gửi lại bị bỏ qua | 68,2 s |
| 8 | Khởi động lại ESP32: QR `MACHINE_01` còn trong NVS, tự kết nối lại, nhận tiền | 8,0 s |

Log đầy đủ: `logs/hw_test_run3.txt`.

### Chưa kiểm trên phần cứng

- Lệnh hết hạn (`expires_at`): firmware đã có logic bỏ qua tin quá hạn, nhưng chưa test vì cần máy offline hơn 5 phút.
- Mất điện thật (rút nguồn). Đã test mất Wi-Fi và khởi động lại bằng lệnh, chưa rút dây.
- TLS 8883, kiểm chứng chỉ máy chủ.

### Ghi chú phần cứng

- **Sóng Wi-Fi yếu.** ESP32 bắt router ở -59 đến -89 dBm, trong khi laptop cạnh đó thấy 100%. Có lúc quét không ra mạng nào.
  Nên kiểm tra đầu IPEX đã cắm chặt chưa, và board có điện trở 0 Ω chọn anten trên mạch hay anten ngoài không.
- **Log Serial bị cắt nếu dùng `Serial` của Arduino.** Lõi Arduino 2.0.17 đã cho stdout của ESP-IDF ghi ra cổng
  USB-Serial/JTAG (`CONFIG_ESP_CONSOLE_SECONDARY_USB_SERIAL_JTAG`). Dùng thêm HWCDC (`Serial`) thì hai bên cùng ghi
  một FIFO và log mất từng đoạn. Firmware vì vậy đặt `ARDUINO_USB_CDC_ON_BOOT=0`, in bằng `stdout` và tự đọc lệnh từ RX FIFO.

## Giới hạn của bản local (cần làm trước khi lên VPS)

- **Chưa có TLS.** ESP32 dùng `mqtt://` cổng 1883 và `http://`. Trên VPS: listener 8883 có TLS, HTTPS cho API, ESP32 kiểm chứng chỉ.
- **Mọi ESP32 dùng chung một tài khoản MQTT** (`device`), ACL khoá theo client id = MAC. Một máy biết mật khẩu chung có thể giả client id của máy khác. Trên VPS: Dynamic Security, mỗi máy một tài khoản do backend cấp lúc đăng ký.
- **Provision token dùng chung**, viết sẵn trong firmware. Trên VPS: ghép máy bằng mã hiện trên màn hình (xem trang thiết kế).
- Mật khẩu Wi-Fi và MQTT lưu trong NVS **chưa mã hoá**.
- Giả lập Tingee dựa trên tài liệu công khai. Tên trường mã giao dịch và lịch gửi lại của Tingee thật cần kiểm lại trên môi trường UAT.
