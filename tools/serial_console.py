"""Đọc log ESP32 qua cổng COM và (tuỳ chọn) gửi lệnh cấu hình.

Ví dụ:
  python tools/serial_console.py                         # chỉ xem log, Ctrl+C để thoát
  python tools/serial_console.py --reset --duration 20   # khởi động lại chip rồi xem 20 giây
  python tools/serial_console.py --send "ssid Ten Wifi" --send "server http://192.168.1.174:3000"
  WIFI_PASS=... python tools/serial_console.py --wifi-pass-env WIFI_PASS   # gửi mật khẩu mà không in ra

Mở cổng với DTR/RTS = 0 để không vô tình reset chip.
"""
import argparse
import os
import sys
import time

import serial


def open_port(port, baud):
    ser = serial.Serial()
    ser.port = port
    ser.baudrate = baud
    ser.timeout = 0.2
    ser.dtr = False
    ser.rts = False
    ser.open()
    return ser


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", default="COM3")
    ap.add_argument("--baud", type=int, default=115200)
    ap.add_argument("--reset", action="store_true", help="reset chip (RTS) trước khi đọc")
    ap.add_argument("--send", action="append", default=[], help="dòng lệnh gửi tới ESP32 (lặp lại được)")
    ap.add_argument("--wifi-pass-env", help="tên biến môi trường chứa mật khẩu Wi-Fi để gửi lệnh pass")
    ap.add_argument("--send-delay", type=float, default=2.0, help="chờ bao lâu trước khi gửi lệnh đầu tiên")
    ap.add_argument("--duration", type=float, default=0, help="số giây đọc log, 0 = đến khi Ctrl+C")
    ap.add_argument("--until", help="dừng khi gặp chuỗi này trong log")
    ap.add_argument("--log", help="ghi thêm log vào file")
    args = ap.parse_args()

    lines_to_send = list(args.send)
    if args.wifi_pass_env:
        pw = os.environ.get(args.wifi_pass_env)
        if pw is None:
            sys.exit(f"Biến môi trường {args.wifi_pass_env} chưa được đặt")
        lines_to_send.append(("pass " + pw, "pass ********"))

    logf = open(args.log, "a", encoding="utf-8") if args.log else None
    out = sys.stdout

    def emit(text):
        out.write(text)
        out.flush()
        if logf:
            logf.write(text)
            logf.flush()

    ser = None
    start = time.time()
    sent = False
    buf = ""
    while True:
        if args.duration and time.time() - start > args.duration:
            break
        try:
            if ser is None:
                ser = open_port(args.port, args.baud)
                if args.reset:
                    ser.rts = True
                    time.sleep(0.15)
                    ser.rts = False
                    args.reset = False
                    ser.close()
                    ser = None
                    time.sleep(1.0)  # chip khởi động lại, cổng USB có thể biến mất một lúc
                    continue
            if not sent and time.time() - start > args.send_delay:
                for item in lines_to_send:
                    line, shown = item if isinstance(item, tuple) else (item, item)
                    ser.write((line + "\n").encode("utf-8"))
                    ser.flush()
                    emit(f">>> {shown}\n")
                    time.sleep(0.4)
                sent = True
            data = ser.read(1024)
            if data:
                text = data.decode("utf-8", errors="replace")
                emit(text)
                if args.until:
                    buf = (buf + text)[-4096:]
                    if args.until in buf:
                        break
        except (serial.SerialException, OSError):
            if ser is not None:
                try:
                    ser.close()
                except Exception:
                    pass
            ser = None
            time.sleep(0.5)
        except KeyboardInterrupt:
            break

    if ser is not None:
        ser.close()
    if logf:
        logf.close()


if __name__ == "__main__":
    main()
