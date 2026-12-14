cp * /tmp
echo "======================================"
git status -u
echo "======================================"
git clean -fd
echo "======================================"
git pull
echo "======================================"
diff BleTracker.service /etc/systemd/system 
echo "======================================"
cp BleTracker.service /etc/systemd/system && systemctl daemon-reload
echo "======================================"
# The shared config for all nodes, installed where the service reads it.
diff ble_tracker.json /etc/ble_tracker.json
cp ble_tracker.json /etc/ble_tracker.json
echo "======================================"
systemctl restart BleTracker
echo "======================================"
systemctl status BleTracker
