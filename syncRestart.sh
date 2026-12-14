cp * /tmp
cp BleTracker.service /etc/systemd/system && systemctl daemon-reload
echo "======================================"
# The shared config for all nodes, installed where the service reads it.
cp ble_tracker.json /etc/ble_tracker.json
echo "======================================"
systemctl restart BleTracker
echo "======================================"
systemctl status BleTracker
