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


def healthSim(device_serial, module):
    now = datetime.now()
    payload = {}
    system = {}
    inner_payload = {}
    unit = {}
    data  ={}

    # payload["system"] = {}
    # payload["payload"] = {}
    payload = {}
    inner_payload = {}

    system["id"] = ''.join(random.choices(string.ascii_letters, k=15))
    system["host"] = "https://simulation-data.local:17002"

    inner_payload["sanity"] = 0
    inner_payload["serial"] = device_serial
    inner_payload["timestamp"] = int(now.strftime("%s"))
    inner_payload["uuid"] = random.randint(500000,600000)
    unit["memory"] = random.randint(10,25)
    data["unit"] = unit
    inner_payload["data"] = data
    payload["system"] = system
    payload["payload"] = inner_payload

    print("sending data for healthchecks: ",payload)
    sendToKafka(json.dumps(payload))


kafka_broker = 'localhost:9092'
topic = "healthcheck"
kafka_producer = Producer({'bootstrap.servers': kafka_broker})

device_serial_model = ['111111$edgecore_101']
sleep_time = 10
while True:
    for each_device in device_serial_model:
        device_serial = each_device.split("$")[0]
        model = each_device.split("$")[1]
        healthSim(device_serial, model)
        time.sleep(sleep_time)

    





