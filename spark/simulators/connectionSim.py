import random
import time
import json
import string
from datetime import datetime
from confluent_kafka import Producer


def delivery_report(err, msg):
    """ Called once for each message produced to indicate delivery result.
        Triggered by poll() or flush(). """
    if err is not None:
        print('Message delivery failed: {}'.format(err))
    else:
        print('Message delivered to {} [{}]'.format(msg.topic(), msg.partition()))


def sendToKafka(data):
    kafka_producer.produce(topic, data.encode('utf-8'), callback=delivery_report)


def pingsim (device_serial, model):
    now = datetime.now()
    payload = {}
    ping = {}
    system = {}

    # payload["system"] = {}
    # payload["payload"] = {}
    inner_payload = {"cloud-header":{"shasta-org":1, "shasta-venue":2, "shasta-infra":3, "shasta-infra-category":4}}
    # inner_payload = {}
    # payload ["payload"]["ping"] = {}

    system["id"] = ''.join(random.choices(string.ascii_letters, k=15))
    system["host"] = "https://simulation-data.local:17002"

    # ping["compatible"] = model
    # ping["connectionIP"]  = str(device_serial) + "@172.18.0.12:56598"
    # ping["firmware"] = "OpenWrt 21.02-SNAPSHOT r16399+137-c67509efd7 / TIP-devel-cf657dbd"
    # ping["locale"] = "US"
    ping["serialNumber"] = device_serial
    ping["timestamp"] = int(now.strftime("%s"))

    inner_payload["ping"] = ping
    payload["system"] = system
    payload ["payload"] = inner_payload

    print("sending data for ping")
    sendToKafka(json.dumps(payload))


def disconnectsim (device_serial, model):
    now = datetime.now()
    payload = {}
    disconnect = {}
    inner_payload = {"cloud-header":{"shasta-org":1, "shasta-venue":2, "shasta-infra":3, "shasta-infra-category":4}}
    # inner_payload ={}
    system = {}

    # payload["system"] = {}
    # payload["payload"] = {}
    # payload ["payload"]["disconnection"] = {}

    system["id"] = ''.join(random.choices(string.ascii_letters, k=15))
    system["host"] = "https://simulation-data.local:17002"

    disconnect["serialNumber"] = device_serial
    disconnect["timestamp"] = int(now.strftime("%s"))
    
    inner_payload["disconnection"] = disconnect

    payload["system"] = system
    payload ["payload"] = inner_payload

    print("sending data for disconnect")
    sendToKafka(json.dumps(payload))


def cloudDisconnectsim (device_serial, model):
    now = datetime.now()
    payload = {}
    disconnect = {}
    inner_payload = {"cloud-header":{"shasta-org":1, "shasta-venue":2, "shasta-infra":3, "shasta-infra-category":4}}
    # inner_payload = {}
    system = {}

    # payload["system"] = {}
    # payload["payload"] = {}
    # payload ["payload"]["disconnection"] = {}

    system["id"] = ''.join(random.choices(string.ascii_letters, k=15))
    system["host"] = "https://simulation-data.local:17002"

    disconnect["serialNumber"] = device_serial
    disconnect["timestamp"] = int(now.strftime("%s"))
    
    inner_payload["cloud_disconnection"] = disconnect

    payload["system"] = system
    payload ["payload"] = inner_payload

    print("sending data for disconnect")
    sendToKafka(json.dumps(payload))



def capabilitysim (device_serial, model):
    now = datetime.now()
    payload = {}
    capability = {}
    inner_payload = {"cloud-header":{"shasta-org":1, "shasta-venue":2, "shasta-infra":3, "shasta-infra-category":4}}
    # inner_payload = {}
    system = {}
    # payload["system"] = {}
    # payload["payload"] = {}
    # payload["payload"]["capabilities"] = {}

    system["id"] = ''.join(random.choices(string.ascii_letters, k=15))
    system["host"] = "https://simulation-data.local:17002"

    capability["compatible"] = model
    capability["model"] = model
    capability["network"] = {}
    capability["platform"] = "ap"
    capability["switch"] = {}
    capability["wifi"] = {}

    inner_payload["capabilities"] = capability

    inner_payload["uuid"] = random.randint(500000,600000)
    inner_payload["connectionIP"]  = str(device_serial) + "@172.18.0.12:56598"
    inner_payload["firmware"] = "OpenWrt 21.02-SNAPSHOT r16399+137-c67509efd7 / TIP-devel-cf657dbd"
    inner_payload["locale"] = "US"
    inner_payload["serial"] = device_serial
    inner_payload["timestamp"] = int(now.strftime("%s"))

    payload["payload"] = inner_payload
    payload["system"] = system
    print("sending data for capabilities")
    sendToKafka(json.dumps(payload))



kafka_broker = 'localhost:9092'
topic = "connection"
kafka_producer = Producer({'bootstrap.servers': kafka_broker})



device_serial_model = ['aabbaaccaabb$edgecore_101']
is_cap_raised = False
is_disconnect_raised = False
total_ping = 0
sleep_time = 2
count = 0
while True:
    for each_device in device_serial_model:
        device_serial = each_device.split("$")[0]
        model = each_device.split("$")[1]
        if not is_cap_raised:
            capabilitysim(device_serial, model)
            is_cap_raised = True
            time.sleep(sleep_time)
            count = count + 1
        if total_ping <= 1:                
            pingsim(device_serial, model)
            total_ping = total_ping + 1
            time.sleep(sleep_time)
            count = count + 1
        else:
            disconnectsim(device_serial, model)
            cloudDisconnectsim(device_serial, model)

            total_ping = 0
            is_cap_raised = False
            time.sleep(sleep_time)
            count = count + 1

        print("--- total count ", count)

