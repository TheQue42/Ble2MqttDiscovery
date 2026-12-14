#!/usr/bin/env bash

if ! [[ $(hostname -s) =~ vimes ]]
then	
	VIMES="vimes"
else
	VIMES=""
fi

if [ -n $1 ] && [[ $1 =~ -force ]]
then
	DRY_RUN=""
	shift
else
	DRY_RUN="-n"
fi
for i in $VIMES gizmo tiffany igor nobby
do
    echo "---- Rsync: $i ----"
    rsync -av ./ root@$i:repos/Ble2MqttDiscovery/ --exclude py3/ $DRY_RUN $@
done
