#!/usr/bin/env -S python3 -u

"""Scan for iBeacons from Home Assistant Companion App.

The bluetooth code is based on the code by Koen Vervloesem found at:

http://koen.vervloesem.eu/blog/decoding-bluetooth-low-energy-advertisements-with-python-bleak-and-construct/

TQ-TODO: LOCALTIME, NOT UTC:
TQ-TODO: Check impact of using Message Expiry Interval?
TQ-TODO: Republish/Subscribe to Config part?

TQ_TODO: Log-level bugs, mismatch between CLI -v and .json config
###TQ-TODO: Disable MQTT-JustScan

"""

import asyncio, json, signal, sys, argparse,socket
import os, threading
import ssl
from pathlib import Path
import paho.mqtt.client as mqtt
#import paho.mqtt.subscribe as subscribe
import paho.mqtt.publish as publish
import atexit

from uuid import UUID
from datetime import datetime,timezone,timedelta

from construct import Array, Byte, Const, Int8sl, Int16ub, Struct
from construct.core import ConstError

from bleak import BleakScanner
from bleak.backends.device import BLEDevice
from bleak.backends.scanner import AdvertisementData

ibeacon_format = Struct(
    "type_length" / Const(b"\x02\x15"),
    "uuid" / Array(16, Byte),
    "major" / Int16ub,
    "minor" / Int16ub,
    "power" / Int8sl,
)

#18:44:44.101787 - GIZMO : NonBLE   : Bose QC Ultra 2 Earbuds / Mac: 76:27:DB:37:38:84 / (-89) dBm

ScriptVersion="0.4.6"
LastPublishTime = None
Devices = None
mqttClient = mqtt.Client
LogFileHandle = None # Not Impl
Cfg = { "log_level" : 0 }  # Before config is read, so logPrint works
SystemName = socket.gethostname().split('.')[0]
MqttProps = mqtt.Properties(mqtt.PacketTypes.PUBLISH)
ForceTraceBeacons = False
TraceAllBeacons = False
HaRunningState = "Unknown"
MqttConnected = threading.Event()  # Set by mqtt_on_connect on a successful CONNACK
NeverTime = datetime(1970, 1, 1)
ShutdownDone = False  # timeToTerminate() has run

# Threading model:
#   - paho's network thread (loop_start) only RECEIVES messages: mqtt_on_message
#     hands each one to the asyncio loop through MqttQueue.
#   - everything that reads or changes device state runs in the asyncio loop
#     (BLE callbacks, publish rounds, message handling), so state only changes
#     at "await" points and no locks are needed for the device data.
#   - mqttClient.publish()/subscribe() are thread-safe and may be called anywhere.
MainLoop = None          # The running asyncio loop, set in runTracker()
MqttQueue = None         # asyncio.Queue of received MQTT messages
PublishRoundLock = asyncio.Lock()  # One publish round at a time (periodic, sync, HA restart)
BackgroundTasks = set()  # Keeps spawned tasks referenced until they finish

def logPrint(level, *args, **kwargs):
    """Centralize log-output, until we get a real logging API"""
    global Cfg, LogLevel

    time = datetime.now().strftime("%R:%S.%f")
    prefix = f'{time}:{SystemName.upper()} :'
    LogLevel = Cfg["log_level"]
    if LogFileHandle is not None and level <= LogLevel:
        print(prefix, *args, file=LogFileHandle, **kwargs)
    else:
        #print("LogDebug:", *args, f"Lvl: {level}/{LogLevel}", flush=True, **kwargs) #file=sys.stderr
        if level <= LogLevel and level > 2:
            print(prefix, *args, file=sys.stderr, flush=True, **kwargs)
        elif level <= LogLevel:
            print(prefix, *args, file=sys.stdout, flush=True, **kwargs)


def validateConfiguration():
    global Cfg, Devices, MqttProps

    Mandatory_Parameters = [ "mqtt_host", "uuids" ]
    for param in Mandatory_Parameters:
        if param not in Cfg:
            logPrint(0,
            f"Missing config parameter: {param} in json configuration file")
            logPrint(0, f"Dump: {json.dumps(Cfg | {'mqtt_pass': '<>'})}")
            return -1

    if not isinstance(Cfg["uuids"], dict):
        logPrint(0, f"Error: The key [uuids] must be a dict()!")
        logPrint(0, f'Example: {{ "uuid" {"name": "Friendly_Name"} }}')
        return -1

    for devUuid, devItem in Cfg["uuids"].items():
        if not isinstance(devItem, dict) or "name" not in devItem:
            logPrint(0, f'Error: uuid [{devUuid}] has no "name"!')
            logPrint(0, f'Example: {{ "uuid" {"name": "Friendly_Name"} }}')
            return -1

    OptionalParams = {
        "log_level" : 0,
        "mqtt_port" : 1883,
        "mqtt_user" : "",
        "mqtt_pass" : "",
        "mqtt_tls" : False,
        "mqtt_keepalive" : 180,
        "awayTimeout" : 120,
        "publishInterval" : 60,
        "initialScanDelay" : 20,
        "bleScanningInterval" : 10,
        "reduceTimers" : 1,
        "takeoverRssiMargin" : 3,   # dB stronger than the owner before we take over
        "mqttConnectTimeout" : 15,  # seconds to wait for the first CONNACK
        "ca_cert": "",  # Empty: auto-detect the system CA bundle, see createTlsContext()
    }

    for opt in OptionalParams:
        if not opt in Cfg:
            Cfg[opt] = OptionalParams[opt]
        logPrint(3, f"Optional value {opt} set to {Cfg[opt]}")

    Cfg["BaseDevTrackTopic"] = "homeassistant/device_tracker/"
    Cfg["BleTrackerTopic"] = Cfg["BaseDevTrackTopic"] + "BleTracker/" + SystemName + "/state"
    Cfg["BleTrackerSyncTopic"] = Cfg["BaseDevTrackTopic"] + "BleTracker/sync"

    Devices = Cfg["uuids"]  # Quick access
    Cfg["awayTimeout"] = Cfg["awayTimeout"] / Cfg["reduceTimers"]
    Cfg["publishInterval"] = Cfg["publishInterval"] / Cfg["reduceTimers"]
    # Retained state/presence expire after 4x interval (240s). Away states are
    # republished every 3x interval (~180-192s), so they never expire in between.
    MqttProps.MessageExpiryInterval = int(Cfg["publishInterval"] * 4)
    # The owner republishes /presence every publishInterval, but the loop only
    # checks every 10s, so real gaps are publishInterval + ~10s. Only consider
    # the owner gone after 2.5x the interval (150s by default).
    Cfg["ownerStaleTimeout"] = Cfg["publishInterval"] * 2.5
    return 0

def readConfig(fileName: str) -> str:

    if len(fileName) == 0 or not Path(fileName).is_file():
        logPrint(0, "Not a valid filename", fileName)
        return ""

    if isinstance(fileName, str) and not Path(fileName).is_file():
       logPrint(0, f"Cant find file: {fileName}")
       return ""

    with open(fileName, encoding="utf-8") as fHandle:
        fileContent = fHandle.read()

    logPrint(2, f"Read {len(fileContent)} bytes from {fileName}")
    if len(fileContent) > 0 :
        return fileContent
    else:
        return ""


def lastPublishTime(lastTime : datetime):
    """
    Seconds since lastTime (a device's last_published), for log output.
    """
    secondsSinceLast = (datetime.now() - lastTime).total_seconds()
    return round(secondsSinceLast)

def seenRecently(devItem: dict, now: datetime) -> bool:
    """True if this node has seen the device within awayTimeout."""
    return now - devItem["last_seen"] <= timedelta(seconds=Cfg["awayTimeout"])

def ownerSilentFor(devItem: dict, now: datetime) -> timedelta:
    """
    How long since we last heard the device's owner publish /presence.
    Measured with OUR clock (receivedAt is set in handleMqttMessage), so it
    doesn't depend on the nodes' clocks being in sync.
    """
    received = devItem["presence"].get("receivedAt")
    if received is None:
        return timedelta.max
    return now - received

def releaseOwner(devItem: dict):
    """
    Forget the current (remote) owner of a device, and make the next publish
    round publish its state immediately.
    """
    devItem["presence"] = { "location" : None }
    devItem["last_published"] = NeverTime

async def PublishDeviceAvailability(forcePublish: bool = False):
    """
        General idea is to publish at least {Cfg["publishInterval"]} seconds
        but "not_home" publications are more seldom(x3-isch)

        After {Cfg["awayTimeout"]} sec, mobile is published as "not_home"

    """
    global Cfg

    logPrint(3, f'PublishLoop: DeviceCount: {len(Cfg["uuids"])} ---------------------------')
    for devItem in Cfg["uuids"].values():
        logPrint(3, f'- Name: {devItem["myId"]:<25} - [{devItem["state"]:^8}] @ {devItem["presence"]}')
    else:
        logPrint(3,"-------------------------------------------------------")
    minPublishInterval = Cfg["publishInterval"]
    for devItem in Cfg["uuids"].values():
        last_seen = devItem["last_seen"]
        last_published = devItem["last_published"]
        now = datetime.now()
        deviceAway = ( now - last_seen > timedelta(seconds=Cfg["awayTimeout"]) )

        devName = devItem["myId"]
        logPrint(4, f"\nPublish-DEBUG: {json.dumps(devItem, indent=2, default=str)}\n")

        # Is the device managed by us?
        currentOwner = devItem["presence"]["location"]
        takeOwnerShip = False
        if currentOwner != SystemName and currentOwner is not None:
            silentFor = ownerSilentFor(devItem, now)
            ownerSilent = silentFor > timedelta(seconds=Cfg["ownerStaleTimeout"])

            if deviceAway and ownerSilent:
                # The owner stopped publishing (crashed/hung) and we don't see
                # the device either. Don't leave it "home" forever: release
                # the owner and fall through to publish not_home below.
                logPrint(0, f'IMPORTANT: [{devName}] owner [{currentOwner}] silent for {silentFor}, and we dont see it. Releasing ownership.')
                releaseOwner(devItem)
                last_published = devItem["last_published"]
            elif deviceAway :
                logPrint(3, f'[{devName}] managed by [{currentOwner}], and we havent seen it. Lets not touch.')
                continue
            else:
                remoteRssi = devItem["presence"]["rssi"]
                ourRssi = devItem["rssi"]
                # Require a margin, so RSSI noise doesn't make nodes steal the device back and forth.
                if ourRssi - remoteRssi >= Cfg["takeoverRssiMargin"]:
                    logPrint(0, f'TAKING OWNERSHIP of [{devName}], Rssi: {ourRssi} >= {remoteRssi} + {Cfg["takeoverRssiMargin"]}, Old Master: {currentOwner}')
                    takeOwnerShip = True
                else:
                    #
                    # Its not "our" device, but has the owner updated the presence topic in a while?
                    #
                    logPrint(2, f'[{devName}] @ {currentOwner}. Rssi:({remoteRssi}) Our:({ourRssi}) : Owner silent for: [{silentFor}] ')
                    if ownerSilent:
                        logPrint(0, f'IMPORTANT: Missing update: [{devName}] @ {currentOwner} silent for {silentFor}, FORCING TakeOver')
                        takeOwnerShip = True
                    else:
                        continue
        elif currentOwner is None and not deviceAway:
            logPrint(0, f'TAKING OWNERSHIP of [{devName}], No Master.')
            takeOwnerShip = True
        elif not deviceAway:
            partialPresence = {k: devItem["presence"][k] for k in ["location", "rssi"] if k in devItem["presence"]}
            logPrint(3, f'We already own: {devName}, @{partialPresence}: tDlt: {now - last_seen}')

        if deviceAway:
            releasedAt = devItem.get("releasedAt")
            if releasedAt is not None:
                # Its owner released it (see handleMqttMessage) and nobody has claimed it yet.
                if now - releasedAt < timedelta(seconds=Cfg["awayTimeout"]):
                    logPrint(2, f'{devName} released by its owner {now - releasedAt} ago. Waiting before publishing not_home.')
                    continue
                # Grace period over and still unclaimed: publish not_home now.
                logPrint(0, f'{devName} released and not claimed within {Cfg["awayTimeout"]}s ==> Away!')
                devItem.pop("releasedAt", None)
                devItem["state"] = "not_home"
                timeToPublish = True
            # Did we already know that?
            elif devItem["state"] == "home":
                logPrint(0, f'{devName} ==> Away! LastSeen: [{last_seen}]')
                devItem["state"] = "not_home"
                timeToPublish = True
            else:
                # Republish away state every 3x interval (180s), well within
                # the retained message expiry (4x interval, MessageExpiryInterval).
                timeToPublish = (now - last_published > timedelta(seconds=minPublishInterval*3))
        else:
            devItem.pop("releasedAt", None)  # We see it: no grace period needed
            # Was it away earlier?  ### TQ-TODO: This must be triggered faster?
            if devItem["state"] == "not_home":
                logPrint(0, f'{devName} ==> Home LastPub:({last_published})')
                devItem["state"] = "home"
            timeToPublish = (now - last_published > timedelta(seconds=minPublishInterval))
        partialPresence = {k: devItem["presence"][k] for k in ["location", "rssi"] if k in devItem["presence"]}

        logPrint(3, f'Pre: {devName}, Awy:{deviceAway}, @{currentOwner}, T2P:{timeToPublish}, takeOw:{takeOwnerShip}, P:{partialPresence}')

        # Publish DeviceTracker State?
        rssiIfHome = "" if deviceAway else ":" + f'{devItem["rssi"]}'
        if timeToPublish or takeOwnerShip or (forcePublish and not deviceAway):
            fp = "Forced" if forcePublish else ""

            logPrint(1, f'{fp}Publish - [{devName}] - State: [{devItem["state"]}{rssiIfHome}] - deltaPub: {lastPublishTime(last_published)}')
            devItem["last_published"] = now
            await publishDevice(devItem, takeOwnerShip)
        elif forcePublish:  # We're forcing, but device is away
            logPrint(1, f'(Forced)Skip:[{devName}] - State: [{devItem["state"]}{rssiIfHome}], deltaPub:{lastPublishTime(last_published)} ')
        else:
            logPrint(2, f'Skip:[{devName}] - State: [{devItem["state"]}{rssiIfHome}], deltaPub: {lastPublishTime(last_published)}')
        # Publish BleTracker Presence Info
        #

async def publishDevice(devItem : dict, takeOwnerShip : bool): # TQ-TODO: Check TakeOwnerShip?
    """
        Publish a single client state and presence info
    """
    global Cfg, mqttClient

    presencePayload = dict() ### TQ-SHOULD-WE MERGE THESE?
    attributes = dict() ### TQ-SHOULD-WE MERGE THESE?
    deviceTopic = Cfg["BaseDevTrackTopic"] + devItem["myId"]
    if devItem["state"] == "home":
        presencePayload["location"] = SystemName
        presencePayload["rssi"] = devItem["rssi"]
        presencePayload["lastUpdate"] = datetime.now().timestamp()
        presencePayload["nodeVersion"] = ScriptVersion

        attributes["rssi"] = devItem["rssi"]
        attributes["owner"] = presencePayload["location"]
        attributes["nodeVersion"] = ScriptVersion

        devItem["presence"] = presencePayload

        # Away/Home state
        mqttClient.publish(deviceTopic + "/state", devItem["state"], qos=1, retain=True, properties=MqttProps)

        # Presence/Owner State For Other MqttInstances
        mqttClient.publish(deviceTopic + "/presence", json.dumps(presencePayload), qos=1, retain=True, properties=MqttProps)

    else:
        presencePayload = { "location" : None }
        logPrint(1, f'AwayPublish PRESENCE: [{devItem["myId"]}]')
        mqttClient.publish(deviceTopic + "/presence", json.dumps(presencePayload), qos=1, retain=True, properties=MqttProps)

        # Will publish AWAY, providing owner doesn't change to some other node while we're waiting a sec or two.
        await publishDeviceState(devItem, takeOwnerShip)

async def publishDeviceState(devItem : dict, takeOwner : bool):
    """
    """

    if not takeOwner:
        # Give another node 2s to claim the device. This must not block: the
        # claim arrives as an MQTT message, which the message handler task
        # processes while we wait.
        await asyncio.sleep(2.0)
    currentOwner = devItem["presence"]["location"]
    if currentOwner != SystemName and currentOwner is not None:
        logPrint(1,f'RELEASED ownership for [{devItem["myId"]}] to: [{currentOwner}]')
    else:
        # Away/Home state
        logPrint(1, f'AwayPublish State: [{devItem["myId"]}], [{devItem["presence"]["location"]}]')
        deviceTopic = Cfg["BaseDevTrackTopic"] + devItem["myId"]
        mqttClient.publish(deviceTopic + "/state", devItem["state"], qos=1, retain=True, properties=MqttProps)



async def publishRound(forcePublish: bool = False):
    """
    One publish round over all devices. The lock stops a periodic round, a
    sync request and an HA restart from interleaving at their await points.
    """
    async with PublishRoundLock:
        await PublishDeviceAvailability(forcePublish)

def taskDone(task: asyncio.Task):
    BackgroundTasks.discard(task)
    if not task.cancelled() and task.exception() is not None:
        logPrint(0, f'Background task failed: {task.exception()!r}')

def spawn(coro):
    """
    Run a coroutine as its own task, so the message handler doesn't wait for
    it. A forced publish round can include 2s waits for a claim, and that
    claim is an MQTT message the handler has to process meanwhile.
    """
    task = asyncio.create_task(coro)
    BackgroundTasks.add(task)
    task.add_done_callback(taskDone)

def mqtt_on_message(client, userdata, msg):
    """
    Runs in paho's network thread. Don't touch any state here: just hand the
    message to the asyncio loop, where handleMqttMessage() processes it.
    """
    if MainLoop is None:
        logPrint(0, f'MQTT message before the event loop started, dropped: {msg.topic}')
        return
    try:
        MainLoop.call_soon_threadsafe(MqttQueue.put_nowait, msg)
    except RuntimeError:
        # The event loop is closed (we're shutting down). Raising here would
        # kill paho's network thread, which still has to send our shutdown messages.
        pass

async def mqttMessageHandler():
    """
    Process received MQTT messages one at a time, in arrival order.
    """
    while True:
        msg = await MqttQueue.get()
        try:
            await handleMqttMessage(msg)
        except Exception as e:
            # One bad message must not stop message handling for good.
            logPrint(0, f'Error handling MQTT message on {msg.topic}: {e!r}')

async def handleMqttMessage(msg):
    """
    Handle messages received on subscriptions, which *should* only be
    messages published by other instances than this system.
    Runs in the asyncio loop (see mqttMessageHandler).
    """
    global Cfg, HaRunningState

    if msg.topic == "homeassistant/status":
        HaRunningState = msg.payload.decode()
        if HaRunningState != "online":
            logPrint(0, f'HA instance is OFFLINE ({HaRunningState})')
        elif msg.retain:
            # A retained "online" is delivered on every (re)subscribe: that's
            # HA's old status, not HA restarting. Don't force a publish here,
            # we may not have scanned yet and would publish not_home.
            logPrint(1, f'HA instance is online (retained status)')
        else:
            # HA just (re)started: resend discovery configs and the states we
            # own, as HA recommends, so it doesn't depend on retained messages.
            logPrint(0, f'HA instance is BACK! ({HaRunningState}) Resending configs and states.')
            publishDiscoveryConfigs()
            spawn(publishRound(forcePublish = True))
        return

    # Another node's online/offline status (offline = its MQTT last will).
    trackerPrefix = Cfg["BaseDevTrackTopic"] + "BleTracker/"
    if msg.topic.startswith(trackerPrefix) and msg.topic.endswith("/state"):
        node = msg.topic[len(trackerPrefix):-len("/state")]
        nodeStatus = msg.payload.decode()
        if node == SystemName or nodeStatus == "":
            return
        logPrint(1, f'Node [{node}] is {nodeStatus}')
        if nodeStatus == "offline":
            # Whatever it owned is now ownerless. The next publish round
            # either takes ownership (if we see the device) or publishes not_home.
            for devItem in Cfg["uuids"].values():
                if devItem["presence"].get("location") == node:
                    logPrint(0, f'Owner [{node}] went offline. Releasing ownership of [{devItem["myId"]}]')
                    releaseOwner(devItem)
        return

    deviceName = msg.topic.replace(Cfg["BaseDevTrackTopic"], "").replace("/presence", "")
    try:
        jsonData = json.loads(msg.payload.decode())
    except Exception as e:
        logPrint(0, f'Invalid PUBLISH data: \"{msg.payload.decode()}\", Err: {e}')
        ### TQ-TODO: More Error Handling/Debug
        return
    #logPrint(3, f'OnMqttMessage: {deviceName} - Location:{jsonData["location"]}, rssi:{jsonData["rssi"]}')
    if "location" in jsonData.keys():
        if jsonData["location"] == SystemName:
            logPrint(4, f'Own publish. {deviceName}:{jsonData["location"]}')
        else:
            devItem = next((value for value in Cfg["uuids"].values() if value["myId"] == deviceName), None)
            if devItem is None:
                logPrint(0,f'Unable to find device for topic: {msg.topic}')
                logPrint(0,f'DeviceName(?): [{deviceName}], json: {jsonData}')
                logPrint(2,f'Device-list: [{Cfg["uuids"]}]')
            else:
                if jsonData["location"] is None:
                    # Someone released the device. Record that, so we no
                    # longer believe the old owner holds it.
                    previousOwner = devItem["presence"].get("location")
                    devItem["presence"] = jsonData
                    now = datetime.now()
                    if not seenRecently(devItem, now):
                        if previousOwner is not None and previousOwner != SystemName:
                            # An owner let go (e.g. it is restarting) and we don't
                            # see the device. Give the other nodes, or the restarted
                            # owner, awayTimeout to claim it before we publish not_home.
                            devItem["releasedAt"] = now
                    else:
                        # We've got eyes on the device: claim it by publishing
                        # /presence AND /state. The releasing node waits ~2s
                        # before publishing not_home, and backs off if it sees
                        # our /presence claim within that window.
                        # (Check last_seen, not our "state": a node that isn't
                        # the owner never updates its own state, so it may
                        # still say not_home even though we see the device.)
                        devItem["state"] = "home"
                        logPrint(0, f'\nBetter data: Update! {deviceName}:{devItem["state"]}, Json:{jsonData}, Our:{devItem["rssi"]}')
                        devItem["last_published"] = now
                        # Not under PublishRoundLock on purpose: a running round
                        # may hold it for a while, and the claim must reach the
                        # releasing node within its 2s window. Publishing "home"
                        # has no await points, so it can't interleave with a round.
                        await publishDevice(devItem, takeOwnerShip = True)
                else:
                    if jsonData["location"] == devItem["presence"]["location"]:
                        logPrint(3, f'Old master for ({deviceName}): [{jsonData["location"]}]/RSSI: {jsonData["rssi"]}. Our: {devItem["rssi"]}')
                    else:
                        logPrint(0, f'NEW master for ({deviceName}): [{jsonData["location"]}]/RSSI: {jsonData["rssi"]}')
                    jsonData["receivedAt"] = datetime.now()  # Our clock, see ownerSilentFor()
                    devItem["presence"] = jsonData
                    devItem.pop("releasedAt", None)  # Claimed: no grace period running

    elif msg.topic == Cfg["BleTrackerSyncTopic"]:
        logPrint(0, f'Startup sync requested by: {jsonData["node"]}')
        spawn(publishRound(forcePublish = True))
    else:
        logPrint(0, f"!UNEXPECTED! `{jsonData}` in message regarding `{deviceName}` ")



def BleDeviceFound(device: BLEDevice, advData: AdvertisementData):
    """

    Decode iBeacon, and update internal structures until publish.

    """
    global Cfg, ForceTraceBeacons, TraceAllBeacons

    DeviceList = Cfg["uuids"]
    try:
        apple_data = advData.manufacturer_data[0x004C]
        ibeacon = ibeacon_format.parse(apple_data)
        uuid = UUID(bytes=bytes(ibeacon.uuid))
        uuidAsString = str(uuid)   ## d6b919a5-7390-9073-9cef-f3dd82d09037
        now = datetime.now()
        logPrint(5, f"BleFound   : {uuidAsString} Rssi: ({advData.rssi}) TraceAllBeacons: {TraceAllBeacons}") #{ibeacon} /
        if uuidAsString in DeviceList.keys() :
            DeviceList[uuidAsString]["last_seen"] = now
            DeviceList[uuidAsString]["rssi"] = advData.rssi
            myId = DeviceList[uuidAsString]["myId"]
            state = DeviceList[uuidAsString]["state"]
            if ForceTraceBeacons:
                #print(f'BBBeacon: {myId}, Rssi: {advData.rssi}')
                logPrint(0, f'BEACON: {myId}, Rssi: {advData.rssi}, State: [{state}]')
            else:
                logPrint(3, f'Beacon: {myId}, Rssi: {advData.rssi}, State: [{state}]')
        elif TraceAllBeacons:
            logPrint(0, f'BEACON: {uuidAsString}, Rssi: {advData.rssi}')

    except KeyError:
        # Apple company ID (0x004c) not found
        if advData.local_name is not None:
            name = advData.local_name
            mac = f"Mac: {device.address}"
            logPrint(5, f"NonBLE   : {name} / {mac} / ({advData.rssi}) dBm")
    except ConstError:
        # No iBeacon (type 0x02 and length 0x15)
        if advData.local_name is not None:
            name = advData.local_name
            mac = f"Mac: {device.address}"
            logPrint(4, f"ConstErr : {name} / {mac} / ({advData.rssi}) dBm")
        pass
    except Exception as e:
        # Runs in the event loop: log once, and never sleep here.
        logPrint(0, f'BLE Scanner Exception: {e!r}')

def mqtt_on_connect(client, userdata, flags, rc, properties):
    """
    Once we're connected, initialize datastructure for Devices,
    and publish the /config topic for each monitored device.

    """
    global Cfg
    if not rc.is_failure:
        logPrint(0, "Connected to MQTT Broker!")
        MqttConnected.set()
        # Runs in paho's thread: only publishes/subscribes (thread-safe) and
        # reads the fixed device names, so it doesn't need the event loop.
        publishMqttDeviceConfig()
    else:
        # Broker refused us (bad credentials, not authorized, ...).
        # This runs in paho's network thread, where exit()/sys.exit() would
        # only end that thread. os._exit() ends the whole process, with a
        # non-zero code so systemd (Restart=on-failure) sees the failure.
        logPrint(0, f"MQTT broker refused connection: {rc}. Shutting down.")
        os._exit(1)




def timeToTerminate():
    """
    Clean up before exiting: called from the signal handler (SIGINT/SIGTERM)
    and from atexit (e.g. the BLE scanner crashed). Runs only once.

    For the devices we own, we only RELEASE ownership (/presence = null) and
    leave /state alone. A node that sees the device claims it right away
    (the "Better data" path in handleMqttMessage). Nodes that don't see it wait
    awayTimeout before publishing not_home, which gives a restarting node time
    to come back and reclaim it. Publishing not_home here made HA flicker
    home -> not_home -> home on every restart.
    """
    global ShutdownDone
    if ShutdownDone:
        return
    ShutdownDone = True

    if not MqttConnected.is_set():
        # Never connected (bad config, --fixRetained, ...): nothing to clean up.
        return

    logPrint(0,f'\nExiting. Cleaning up...DeviceCount: {len(Cfg["uuids"])}')
    pending = []
    for devItem in Cfg["uuids"].values():
        devId = devItem["myId"]
        logPrint(4, f"\nPublishDebug: {json.dumps(devItem, indent=2, default=str)}\n")

        # Is the device managed by us?
        currentOwner = devItem["presence"]["location"]
        if currentOwner == SystemName :
            deviceTopic = Cfg["BaseDevTrackTopic"] + devItem["myId"]
            logPrint(1, f'Releasing ownership of [{devId}]')
            pending.append(mqttClient.publish(deviceTopic + "/presence", '{ "location" : null }', qos=1, retain=True, properties=MqttProps))
        else:
            logPrint(1, f'Skipping dev: [{devId}], Owner: {currentOwner}')

    # After the releases, so other nodes see those first. A clean disconnect
    # suppresses our last will, so announce "offline" ourselves.
    pending.append(mqttClient.publish(Cfg["BleTrackerTopic"], "offline", qos=1, retain=True))

    # publish() only queues the message: wait until the broker has it,
    # or the process may exit before it is sent.
    for msgInfo in pending:
        try:
            msgInfo.wait_for_publish(timeout=2)
        except Exception as e:
            logPrint(0, f'Shutdown publish not delivered: {e}')
    mqttClient.disconnect()
    mqttClient.loop_stop()
    logPrint(0, 'Cleanup done.')

def handle_signal(signum, frame):
    """

    Signal Handler

    """
    global Cfg
    Devices = Cfg["uuids"]

    if signum in (signal.SIGTERM, signal.SIGINT):
        logPrint(0, f"\nReceived signal {signum}, time to die")
    elif signum == signal.SIGHUP:
        logPrint(0, "\nReceived SIGHUP, dumping state!")
        for device in Devices.values():
            name = device["name"]
            lastSeenSeconds = round((datetime.now() - device["last_seen"] ).total_seconds(),0)
            if lastSeenSeconds > 86400:
                lastSeenSeconds = "Never"
            logPrint(2, f'Found: {name}, LastSeen: {lastSeenSeconds}s. Dump: \n{json.dumps(device, indent=True, default=str)}\n')
        return
    else:
        logPrint(0, f"\nReceived UNEXPECTED signal {signum}!")

    timeToTerminate()
    sys.exit(0)

def populateDevDict():

    global Cfg
    neverTime = datetime(1970, 1, 1)

    for devUuid, devItem in Cfg["uuids"].items():
        devItem["myId"] = devItem["name"].replace(" ", "_")
        devItem["state"] = "not_home"
        devItem["last_seen"] = neverTime
        devItem["last_published"] = neverTime
        devItem["rssi"] = -1000
        devItem["presence"] = { "location" : None }
        logPrint(1, f'Configured Device: {devItem["myId"]}, uuid: {devUuid}')

    logPrint(1, f'Device data initialized, {len(Cfg["uuids"])} devices')


def onMqttFailure(client, userdata, flags, rc, properties):
    """
    ConnFail
    """
    global mqttClient
    logPrint(0, f"MQTT Disconnection! Flags: [{flags}] Reason: [{rc}]")

# System CA bundles, in the order they are tried when "ca_cert" isn't configured.
CaBundleCandidates = [
    "/etc/ssl/ca-bundle.pem",                 # openSUSE
    "/etc/ssl/certs/ca-certificates.crt",     # Debian, Raspberry Pi OS, Ubuntu, Arch
    "/etc/pki/tls/certs/ca-bundle.crt",       # Fedora, RHEL
    "/etc/ssl/cert.pem",                      # Alpine
]

def createTlsContext() -> ssl.SSLContext:
    """
    TLS context that verifies the broker's certificate and host name.

    CA certificates come from, in order:
      1. "ca_cert" in the configuration file, if set (e.g. a private CA)
      2. the first system CA bundle in CaBundleCandidates that exists
      3. OpenSSL's built-in default locations
    Exits if no CA certificates could be loaded at all.
    """
    sslCtx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)  # check_hostname + CERT_REQUIRED by default
    sslCtx.minimum_version = ssl.TLSVersion.TLSv1_2
    sslCtx.check_hostname = True
    sslCtx.verify_mode = ssl.CERT_REQUIRED

    candidates = list(CaBundleCandidates)
    if Cfg["ca_cert"]:
        if Path(Cfg["ca_cert"]).is_file():
            candidates.insert(0, Cfg["ca_cert"])
        else:
            logPrint(0, f'Configured ca_cert [{Cfg["ca_cert"]}] not found, auto-detecting instead')

    for caFile in candidates:
        if not Path(caFile).is_file():
            logPrint(3, f'CA bundle not found: {caFile}')
            continue
        try:
            sslCtx.load_verify_locations(cafile=caFile)
            logPrint(1, f'Using CA bundle: {caFile}')
            return sslCtx
        except (ssl.SSLError, OSError) as e:
            logPrint(0, f'Unable to load CA bundle {caFile}: {e}')

    # Certificates in a hashed directory (capath) are loaded lazily, so
    # cert_store_stats() can't tell whether this works: check the paths instead.
    defaults = ssl.get_default_verify_paths()
    if (defaults.cafile and Path(defaults.cafile).is_file()) or \
       (defaults.capath and Path(defaults.capath).is_dir()):
        sslCtx.load_default_certs(ssl.Purpose.SERVER_AUTH)
        logPrint(1, f'Using OpenSSL default CA locations: cafile={defaults.cafile} capath={defaults.capath}')
        return sslCtx

    logPrint(0, f'No CA certificates found (tried {candidates} and OpenSSL defaults). Set "ca_cert" in the configuration. Exiting.')
    exit(1)

async def mqttInit():
    """
    Connect to the broker. Called from runTracker(), once the event loop
    (MainLoop, MqttQueue) exists, so every received message has somewhere to go.
    """
    global Cfg, LastPublishTime, mqttClient
    LastPublishTime = datetime.now()

    mqttClient = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,
                             client_id="BleTracker_" + SystemName,
                             transport="tcp", protocol=mqtt.MQTTv5)

    userName = Cfg["mqtt_user"]
    userPass = Cfg["mqtt_pass"]
    if  len(userName) > 0 and len(userPass) > 0 :
        logPrint(3, f'Will authenticate as user: {userName}')
        mqttClient.username_pw_set(userName, userPass)
    else:
        logPrint(3, f'Will skip user authentication, user and/or pass zero')

    if Cfg["mqtt_tls"] :
        logPrint(0, f'Enabling TLS')
        mqttClient.tls_set_context(createTlsContext())

    mqttClient.on_connect = mqtt_on_connect
    mqttClient.on_message = mqtt_on_message
    mqttClient.on_disconnect = onMqttFailure
    mqttClient.will_set( topic=Cfg["BleTrackerTopic"],payload="offline", qos=1, retain=True)
    try:
        # Raises on DNS failure, connection refused, TLS/certificate errors, ...
        mqttClient.connect(Cfg["mqtt_host"], port=Cfg["mqtt_port"], keepalive=Cfg["mqtt_keepalive"], clean_start=mqtt.MQTT_CLEAN_START_FIRST_ONLY)
    except Exception as e:
        logPrint(0, f'Unable to connect to MQTT broker {Cfg["mqtt_host"]}:{Cfg["mqtt_port"]}: {e}. Shutting down.')
        os._exit(1)
    mqttClient.loop_start()

    # Wait for the broker's CONNACK. A refusal exits from mqtt_on_connect;
    # no answer at all ends up here. Wait in a worker thread, so the event
    # loop keeps running (and queueing retained messages) meanwhile.
    if not await asyncio.to_thread(MqttConnected.wait, Cfg["mqttConnectTimeout"]):
        logPrint(0, f'No CONNACK from MQTT broker within {Cfg["mqttConnectTimeout"]}s. Shutting down.')
        os._exit(1)




def publishMqttDeviceConfig():
    """

    Publish Device Config according to HA Device Discovery Format

    """
    global Cfg, mqttClient
    publishDiscoveryConfigs()

    for devItem in Cfg["uuids"].values():
        deviceTopic = Cfg["BaseDevTrackTopic"] + devItem["myId"]
        mqttClient.subscribe(deviceTopic + "/presence", options=mqtt.SubscribeOptions(qos=2,noLocal=True))
        logPrint(1, f'Subscribing for Topic:', deviceTopic + "/presence")

    logPrint(0, "Device Config Done")
    publishNodeLevelTopics()

def publishDiscoveryConfigs():
    """
    Publish the HA discovery /config topic for every monitored device.
    Called on (re)connect, and when HA comes back online.
    """
    for devUuid, devItem in Cfg["uuids"].items():

        deviceTopic = Cfg["BaseDevTrackTopic"] + devItem["myId"]
        mqttPayload = dict()
        mqttPayload["state_topic"] = deviceTopic + "/state"
        mqttPayload["json_attributes_topic"] = deviceTopic + "/presence"
        mqttPayload["payload_home"] = "home"
        mqttPayload["payload_not_home"] = "not_home"
        mqttPayload["unique_id"] = devUuid
        mqttPayload["source_type"] = "bluetooth_le"
        mqttPayload["name"] = devItem["name"].replace(" BLE", "")

        logPrint(1, f'\nPublishing Device Config: {devItem["name"]}')
        logPrint(4, f'Device details:\n {json.dumps(mqttPayload,indent=2)}')
        mqttClient.publish(deviceTopic + "/config",json.dumps(mqttPayload), qos=1, retain=True)

def publishNodeLevelTopics():
    """
    Node-level subscriptions and announcements: once per node, not once per device.
    """
    mqttClient.subscribe(Cfg["BleTrackerSyncTopic"], options=mqtt.SubscribeOptions(qos=1,noLocal=True))
    mqttClient.subscribe("homeassistant/status", options=mqtt.SubscribeOptions(qos=2,noLocal=True))
    # Other nodes' online/offline status, to release devices owned by a dead node.
    mqttClient.subscribe(Cfg["BaseDevTrackTopic"] + "BleTracker/+/state", options=mqtt.SubscribeOptions(qos=1,noLocal=True))
    logPrint(1, f'Subscribing for Topics:', Cfg["BleTrackerSyncTopic"], ", homeassistant/status, BleTracker/+/state")

    # Retained, so it replaces a retained "offline" (our last will) from an
    # earlier unclean exit. Other nodes act on "offline" (releaseOwner).
    mqttClient.publish(Cfg["BleTrackerTopic"],"online", qos=1, retain=True) ### TQ-TODO Add /config section for BLE trackers.
    # Ask the other nodes to publish what they know, now that we're subscribed.
    syncPayload = { "node": SystemName }
    mqttClient.publish(Cfg["BleTrackerSyncTopic"],json.dumps(syncPayload), qos=1)

def resetRetainedMqtt():
    global Cfg
    Devices = Cfg["uuids"]

    for devItem in Devices.values():
        devId = devItem["myId"]
        logPrint(3, f"\nPublishDebug: {json.dumps(devItem, indent=2, default=str)}\n")

        deviceTopic = Cfg["BaseDevTrackTopic"] + devId
        logPrint(1, f'Publish - [{devId}] - Shutting Down')

        logPrint(1, f'ForcePublish Topics for device: {devItem["myId"]}')
        publish.single(deviceTopic + "/presence", '{ "location" : null }', qos=1, retain=True,
                       client_id="BleTrackerInit-" + SystemName,
                       hostname=Cfg["mqtt_host"], port=Cfg["mqtt_port"], keepalive=5)
                       ###TQ-TODO: TLS+AUTH #auth = {"username": "", "password" : ""}

def createArgParser():
    cli = argparse.ArgumentParser(
            prog="Ble Mobile Scanner",
            description = "Scan for BLE iBeacons and publish to MQTT", epilog="")

    cli.add_argument('--version', "-V", action='version', version=F'%(prog)s {ScriptVersion}')
    cli.add_argument('--port', "-p", type=int, help="MQTT broker port, overrides mqtt_port in the configuration file", default=-1)
    cli.add_argument("-f", "--file", required=True, help="configuration file")
    cli.add_argument('--fixRetained', action=argparse.BooleanOptionalAction)
    cli.add_argument('--showBeacons',"-S", action=argparse.BooleanOptionalAction)
    cli.add_argument('--showAllBeacons',"-A", action=argparse.BooleanOptionalAction)
    loggingDebug = cli.add_mutually_exclusive_group() # required=true if either cli-param is required
    loggingDebug.add_argument("--verbose", "-v", help="Increase verbosity", action='count', default=0)
    loggingDebug.add_argument("--quiet", "-q", help="Reduce verbosity", action='count', default=0)

    return cli



async def publishToMqtt():
    """
    State Publishing Loop
    """
    global Cfg

    publish_interval = int(Cfg["initialScanDelay"]) - 5
    await asyncio.sleep(5)
    logPrint(0, f'Starting PublishLoop with {len(Cfg["uuids"])} devices. Inital delay: {publish_interval}s')
    while True:
        await asyncio.sleep(publish_interval)
        await publishRound()
        # optionally update the interval if it can change at runtime
        publish_interval = 10
        #logPrint(3, f'PublishLoop: Delay: {publish_interval}s')


async def bleScanner():
    """
    BLE Scanning Loop
    """
    global Cfg
    scanningInterval = int(Cfg["initialScanDelay"])

    logPrint(0, f'Starting BLE Scanner with {len(Cfg["uuids"])} devices. Inital delay: {scanningInterval}s')
    scanner = BleakScanner(detection_callback=BleDeviceFound)
    while True:
        await scanner.start()
        await asyncio.sleep(scanningInterval)
        await scanner.stop()
        scanningInterval = Cfg["bleScanningInterval"]



async def runTracker():
    """
    Everything runs in this event loop: MQTT message handling, BLE scanning
    and the publish loop. See the "Threading model" comment at the top.
    """
    global MainLoop, MqttQueue
    MainLoop = asyncio.get_running_loop()
    MqttQueue = asyncio.Queue()

    await mqttInit()

    await asyncio.gather(mqttMessageHandler(), bleScanner(), publishToMqtt())


def main(argv = None):
    global Cfg, mqttClient, ForceTraceBeacons, TraceAllBeacons

    cliArgs = createArgParser()
    args = cliArgs.parse_args()

    ForceTraceBeacons = args.showBeacons
    TraceAllBeacons = args.showAllBeacons
    configFile = readConfig(args.file)

    try:
        readCfg = json.loads(configFile)
    except Exception as e:
        logPrint(0, f"Error: Bad json configuration file: {configFile}. Error: {e}")
        exit(1)

    Cfg = dict({ "log_level" : 0 }) | dict(readCfg)

    if validateConfiguration() != 0:
        logPrint(0, f"Error: Invalid configuration in {args.file}. Exiting.")
        exit(1)
    if args.port > 0:
        Cfg["mqtt_port"] = args.port
    Cfg["log_level"] += args.verbose - args.quiet
    logPrint(2, f"ArgsDebug: {args}")

    tempConfig = dict(Cfg)
    tempConfig["mqtt_pass"] = "<>"
    logPrint(2, f"Running Configuration:\n {json.dumps(tempConfig, indent=2, default=str)}")
    logPrint(2, f"{args}")
    logPrint(0, f'Continuing with LogLevel: {Cfg["log_level"]}, version {ScriptVersion}')

    atexit.register(timeToTerminate)
    for s in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
        signal.signal(s, handle_signal)

    populateDevDict()

    if args.fixRetained :
        # Try to fix issues with retained mqtt topic data
        logPrint(0, "Will - ONLY - Init Devices")
        resetRetainedMqtt()
        exit(0)

    # Runs until a signal (handle_signal) or an error. Cleanup happens in
    # timeToTerminate(), from the signal handler or atexit.
    asyncio.run(runTracker())

if __name__ == "__main__":
    sys.exit(main())

