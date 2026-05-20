import random
import time
import json
import string
from datetime import datetime
from confluent_kafka import Producer

{ "system" : { "id" : 1672487988581529131 , "host" : "https://owgw-owgw:17002" } , "payload" : {"payload":{"newFirmware":"TIP-v2.9.0-rc3-71fc375","oldFirmware":"sim-firmware-1"},"timestamp":1679637477,"type":"unit.firmware_change"}}

def delivery_report(err, msg):
    """ Called once for each message produced to indicate delivery result.
        Triggered by poll() or flush(). """
    if err is not None:
        print('Message delivery failed: {}'.format(err))
    else:
        print('Message delivered to {} [{}]'.format(msg.topic(), msg.partition()))


def sendToKafka(data, topic):
    kafka_producer.produce(topic, data.encode('utf-8'), callback=delivery_report)


def deviceEventSim(device_serial, module):
    now = datetime.now()
    payload = {}
    system = {}
    inner_payload = {}
    unit = {}
    data  ={}
    payload = {}
    inner_payload = {}

    system["id"] = ''.join(random.choices(string.ascii_letters, k=15))
    system["host"] = "https://simulation-data.local:17002"

    inner_payload["serial"] = device_serial
    inner_payload["timestamp"] = int(now.strftime("%s"))
    inner_payload["type"] = "client.join"
    # random.choice(["unit.configuration_change","unit.firmware_change","unit.boot-up","client.join","client.leave","client.key-mismatch","wired.carrier-up","wired.carrier-down"])
    inner_payload["payload"] = {"bssid":"92:3c:b3:6c:40:c0","client":"f8:e7:a0:40:cc:f3","ssid":"40bdNet"}
    payload["system"] = system
    payload["payload"] = inner_payload

    print("sending data for events: ",payload)
    sendToKafka(json.dumps(payload), deviceTopic)


def cloudEventSim(device_serial, module):
    now = datetime.now()
    payload = {}
    system = {}
    inner_payload = {}
    unit = {}
    data  ={}
    payload = {}
    inner_payload = {}

    system["id"] = ''.join(random.choices(string.ascii_letters, k=15))
    system["host"] = "https://simulation-data.local:17002"

    inner_payload["serial"] = device_serial
    inner_payload["timestamp"] = int(now.strftime("%s"))
    inner_payload["type"] = 8
    # random.randint(1,6)
    inner_payload["payload"] = {"key1":"value1","key2":"value2","key3":"value3"}
    payload["system"] = system
    payload["payload"] = inner_payload

    print("sending data for events: ",payload)
    sendToKafka(json.dumps(payload), cloudTopic)

    
kafka_broker = 'localhost:9092'
deviceTopic = "device_event_queue"
cloudTopic = "cloud_event_queue"
kafka_producer = Producer({'bootstrap.servers': kafka_broker})

device_serial_model = ['1111$edgecore_101']
sleep_time = 10
while True:
    for each_device in device_serial_model:
        device_serial = each_device.split("$")[0]
        model = each_device.split("$")[1]
        deviceEventSim(device_serial, model)
        time.sleep(5)
        # cloudEventSim(device_serial,model)
        # time.sleep(sleep_time)

    





