"""Test trên ESP32 thật: giả lập Tingee, đọc Serial, kiểm backend.

Yêu cầu: docker compose đang chạy, ESP32 đã có Wi-Fi + server và đang online.
Chạy:  .venv\\Scripts\\python tools\\hw_test.py [--port COM3] [--skip-slow]
"""
import argparse
import json
import re
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request

import serial

BASE = "http://localhost:3000"


# ---------------------------------------------------------------------------
def api(method, path, body=None):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(BASE + path, data=data, method=method, headers={"content-type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=15) as r:
            text = r.read().decode()
            return r.status, (json.loads(text) if text else None)
    except urllib.error.HTTPError as e:
        text = e.read().decode()
        return e.code, (json.loads(text) if text else None)


class SerialLog:
    def __init__(self, port, logfile):
        self.ser = serial.Serial()
        self.ser.port = port
        self.ser.baudrate = 115200
        self.ser.timeout = 0.2
        self.ser.dtr = False
        self.ser.rts = False
        self.ser.open()
        self.lines = []
        self.lock = threading.Lock()
        self.log = open(logfile, "a", encoding="utf-8")
        self.stop = False
        self.t = threading.Thread(target=self._run, daemon=True)
        self.t.start()

    def _run(self):
        buf = ""
        while not self.stop:
            try:
                data = self.ser.read(1024)
            except (serial.SerialException, OSError):
                # Cổng USB biến mất khi chip khởi động lại: mở lại
                time.sleep(0.5)
                try:
                    self.ser.close()
                    self.ser.open()
                except Exception:
                    pass
                continue
            if not data:
                continue
            buf += data.decode("utf-8", errors="replace")
            while "\n" in buf:
                line, buf = buf.split("\n", 1)
                line = line.rstrip("\r")
                with self.lock:
                    self.lines.append(line)
                self.log.write(line + "\n")
                self.log.flush()
                print(f"    | {line}", flush=True)

    def mark(self):
        with self.lock:
            return len(self.lines)

    def send(self, text, shown=None):
        print(f"    > {shown or text}", flush=True)
        self.ser.write((text + "\n").encode())
        self.ser.flush()

    def wait(self, pattern, since, timeout):
        rx = re.compile(pattern)
        end = time.time() + timeout
        while time.time() < end:
            with self.lock:
                for line in self.lines[since:]:
                    if rx.search(line):
                        return line
            time.sleep(0.1)
        return None

    def count(self, pattern, since):
        rx = re.compile(pattern)
        with self.lock:
            return sum(1 for line in self.lines[since:] if rx.search(line))

    def close(self):
        self.stop = True
        self.t.join(timeout=2)
        self.ser.close()
        self.log.close()


def until(fn, timeout, interval=0.5):
    end = time.time() + timeout
    while time.time() < end:
        v = fn()
        if v:
            return v
        time.sleep(interval)
    return None


# ---------------------------------------------------------------------------
results = []


def step(name):
    def deco(fn):
        def run(*a, **kw):
            print(f"\n=== {name}", flush=True)
            t0 = time.time()
            try:
                fn(*a, **kw)
                results.append((name, True, f"{time.time() - t0:.1f}s"))
                print(f"=== ĐẠT ({time.time() - t0:.1f}s)", flush=True)
            except AssertionError as e:
                results.append((name, False, str(e)))
                print(f"=== KHÔNG ĐẠT: {e}", flush=True)
        return run
    return deco


def device(mac):
    return api("GET", f"/api/devices/{mac}")[1]


def txn(code):
    _, lst = api("GET", "/api/transactions?limit=500")
    return next((t for t in lst if t["transaction_code"] == code), None)


def pay(sl, dev, amount, content, wait_print=True, timeout=20, **extra):
    status, r = api("POST", "/api/sim/tingee", {"va_account": dev["va_account"], "amount": amount, "content": content, **extra})
    assert status == 200, f"simulator HTTP {status}"
    code = r["sent"]["transactionCode"]
    return r, code


def amount_text(n):
    return f"{n:,}".replace(",", ".")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", default="COM3")
    ap.add_argument("--mac", help="MAC của ESP32 (mặc định: máy ESP32-S3 đầu tiên trên dashboard)")
    ap.add_argument("--skip-slow", action="store_true", help="bỏ qua test mất mạng (mất khoảng 2 phút)")
    ap.add_argument("--log", default="logs/esp32-hwtest.log")
    args = ap.parse_args()

    status, health = api("GET", "/api/health")
    assert status == 200 and health["mqtt_connected"], "Backend chưa chạy hoặc chưa kết nối MQTT"
    _, devs = api("GET", "/api/devices")
    dev = next((d for d in devs if (args.mac and d["mac"] == args.mac) or (not args.mac and d["hardware"] == "ESP32-S3")), None)
    assert dev, "Không tìm thấy ESP32 trên backend. ESP32 đã đăng ký chưa?"
    mac = dev["mac"]
    original_qr = dev["qr_name"]
    print(f"ESP32: {mac}  qr_name={original_qr}  VA={dev['va_account']}")

    sl = SerialLog(args.port, args.log)
    sl.log.write(f"\n##### hw_test {time.strftime('%Y-%m-%d %H:%M:%S')}\n")
    try:
        assert until(lambda: device(mac)["online"], 60), "ESP32 không online trên backend"

        @step("1. Biến động số dư: webhook → MQTT → ESP32 in ra Serial → ack")
        def t1():
            m = sl.mark()
            r, code = pay(sl, dev, 50000, "HW test 1")
            assert r["webhook_status"] == 200, f"webhook HTTP {r['webhook_status']}"
            assert sl.wait(r"BIEN DONG SO DU:\s+\+50\.000 VND", m, 20), "Serial không in BIEN DONG SO DU +50.000"
            assert sl.wait(re.escape(code), m, 5), "Serial không in đúng mã giao dịch"
            assert until(lambda: (txn(code) or {}).get("cmd_status") == "acked", 15), "backend không nhận ack"

        @step("2. Webhook gửi lại cùng mã giao dịch: ESP32 chỉ in một lần")
        def t2():
            m = sl.mark()
            r, code = pay(sl, dev, 20000, "HW test trung")
            assert sl.wait(re.escape(code), m, 20), "lần đầu không in"
            status, r2 = api("POST", "/api/sim/tingee", {"va_account": dev["va_account"], "amount": 20000, "transaction_code": code})
            assert r2["webhook_response"]["message"] == "Duplicate ignored", r2
            time.sleep(5)
            n = sl.count(r"Ma giao dich\s*:\s*" + re.escape(code), m)
            assert n == 1, f"in {n} lần"

        @step("3. Webhook sai chữ ký bị từ chối, ESP32 không in gì")
        def t3():
            m = sl.mark()
            status, r = api("POST", "/api/sim/tingee", {"va_account": dev["va_account"], "amount": 999000, "tamper": "bad_signature"})
            assert r["webhook_status"] == 401, r
            time.sleep(4)
            assert sl.count(r"BIEN DONG SO DU", m) == 0, "ESP32 in thông báo từ webhook giả"

        @step("4. Lệnh hiển thị từ dashboard tới ESP32")
        def t4():
            m = sl.mark()
            status, cmd = api("POST", f"/api/devices/{mac}/commands", {"type": "display", "text": "Xin chao ESP32"})
            assert status == 202
            assert sl.wait(r"\[HIEN THI\] Xin chao ESP32", m, 15), "không thấy [HIEN THI]"

        @step("5. Đổi QR: ESP32 nhận config mới, chuyển topic, nhận tiền trên topic mới")
        def t5():
            m = sl.mark()
            status, d = api("PATCH", f"/api/devices/{mac}", {"qr_name": "MACHINE_01"})
            assert status == 200
            new_ctrl = f"qr/MACHINE_01/{mac}/control"
            assert sl.wait(r"CAU HINH MOI v%d" % d["config_version"], m, 15), "không thấy CAU HINH MOI"
            assert sl.wait(re.escape(f"-> {new_ctrl}"), m, 10), "không chuyển topic"
            assert until(lambda: device(mac)["applied_config_version"] == d["config_version"], 10), "backend không nhận config.ack"
            m2 = sl.mark()
            r, code = pay(sl, dev, 35000, "Sau khi doi QR")
            assert sl.wait(re.escape(code), m2, 20), "không nhận tiền sau khi đổi QR"

        @step("6. Restart broker: ESP32 tự kết nối lại và vẫn nhận tiền")
        def t6():
            m = sl.mark()
            subprocess.run(["docker", "restart", "esp32-mosquitto"], check=True, capture_output=True)
            assert sl.wait(r"\[MQTT\] Mat ket noi broker", m, 30), "ESP32 không phát hiện mất broker"
            assert sl.wait(r"\[MQTT\] Da ket noi broker", m, 60), "ESP32 không tự kết nối lại"
            assert until(lambda: api("GET", "/api/health")[1]["mqtt_connected"], 30), "backend không kết nối lại"
            time.sleep(2)
            m2 = sl.mark()
            r, code = pay(sl, dev, 60000, "Sau restart broker")
            assert sl.wait(re.escape(code), m2, 20), "không nhận tiền sau restart broker"

        @step("7. Mất Wi-Fi 60s: LWT báo offline, tiền về lúc offline được giao khi có mạng lại")
        def t7():
            m = sl.mark()
            sl.send("offline 60")
            assert sl.wait(r"\[TEST\] Tat Wi-Fi", m, 5), "ESP32 không nhận lệnh offline"
            time.sleep(3)
            r, code = pay(sl, dev, 70000, "Luc may mat mang")
            assert r["webhook_status"] == 200
            assert until(lambda: device(mac)["online"] is False, 75), "backend không chuyển offline (LWT)"
            last = device(mac)["last_status"]
            print(f"    backend: offline, last_status.reason = {last.get('reason')}")
            assert sl.wait(r"\[WIFI\] Da ket noi", m, 90), "Wi-Fi không tự kết nối lại"
            assert sl.wait(re.escape(code), m, 40), "không nhận tiền đã về lúc offline"
            assert until(lambda: device(mac)["online"], 20), "backend không thấy online lại"
            assert until(lambda: (txn(code) or {}).get("cmd_status") == "acked", 20), "không có ack"

        @step("8. Khởi động lại ESP32: cấu hình QR còn nguyên (NVS), tự kết nối lại")
        def t8():
            m = sl.mark()
            sl.send("reboot")
            assert sl.wait(r"QR name\s+: MACHINE_01", m, 30), "sau reboot không còn QR MACHINE_01"
            assert sl.wait(r"\[MQTT\] Da ket noi broker", m, 60), "không kết nối lại MQTT sau reboot"
            time.sleep(2)
            m2 = sl.mark()
            r, code = pay(sl, dev, 80000, "Sau reboot")
            assert sl.wait(re.escape(code), m2, 20), "không nhận tiền sau reboot"

        t1(); t2(); t3(); t4(); t5(); t6()
        if not args.skip_slow:
            t7()
        t8()
    finally:
        # Trả QR về như cũ
        if original_qr != "MACHINE_01":
            api("PATCH", f"/api/devices/{mac}", {"qr_name": original_qr})
            time.sleep(3)
        sl.close()

    print("\n================ KẾT QUẢ ================")
    for name, ok, info in results:
        print(f"{'ĐẠT ' if ok else 'LỖI '} {name}  ({info})")
    failed = [r for r in results if not r[1]]
    print(f"{len(results) - len(failed)}/{len(results)} đạt")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
