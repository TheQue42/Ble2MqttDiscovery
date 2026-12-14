VIMES="$1"
for i in $VIMES gizmo tiffany igor nobby
do
    echo ""
    echo "---- SrvCheck: $i ----"
    ssh $i "cd repos/Ble2MqttDiscovery && ./updateToLatest.sh"
done
