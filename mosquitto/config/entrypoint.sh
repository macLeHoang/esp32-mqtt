#!/bin/sh
# Tạo password file từ biến môi trường mỗi lần container khởi động,
# để không phải commit hash mật khẩu vào repo.
set -e

PW=/mosquitto/data/passwd
rm -f "$PW"
mosquitto_passwd -c -b "$PW" backend "$MQTT_BACKEND_PASS"
mosquitto_passwd -b "$PW" device "$MQTT_DEVICE_PASS"
chown mosquitto:mosquitto "$PW"
chmod 0700 "$PW"

exec mosquitto -c /mosquitto/config/mosquitto.conf
