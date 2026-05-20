# import random
# import time
# import json
# import string
# from datetime import datetime
# from confluent_kafka import Producer


# def delivery_report(err, msg):
#     """ Called once for each message produced to indicate delivery result.
#         Triggered by poll() or flush(). """
#     if err is not None:
#         print('Message delivery failed: {}'.format(err))
#     else:
#         print('Message delivered to {} [{}]'.format(msg.topic(), msg.partition()))


# def sendToKafka(data):
#     kafka_producer.produce(topic, data.encode('utf-8'), callback=delivery_report)


# def getUnitJSON():
#     now = datetime.now()
#     result_unit = {}
#     localtime = int(now.strftime("%s"))
#     uptime = 12345
#     memory = {}
#     memory["buffered"] = 9876
#     memory["cached"] = 5432
#     memory["free"] = 1000
#     memory["total"] = 16308
#     load = [random.randint(1,3),random.randint(5,8),random.randint(9,12)]

#     result_unit["load"] = load
#     result_unit["localtime"] = localtime
#     result_unit["memory"] = memory
#     result_unit["uptime"] = uptime

#     return result_unit


# def getRadiosJSON():
#     result_radios = {"radios": []}
#     for i in range(0,2):
#         obj = {}
#         obj["active_ms"] = 51036780
#         obj["busy_ms"] = 2293120
#         obj["channel"] = random.choice([36,40,44,48,52,56,60,64,100,104,108,112,116,120,124,128,132,136,140,144,149,153,157,161,165])
#         obj["channel_width"] = random.choice([36,40,44,48,52,56,60,64,100,104,108,112,116,120,124,128,132,136,140,144,149,153,157,161,165])
#         obj["noise"] = -110
#         obj["phy"] = random.choice(["platform/soc/c000000.wifi", "platform/soc/c000000.wifi+1"])
#         obj["receive_ms"] = 12345
#         obj["transmit_ms"] = 54321
#         obj["tx_power"] = 5674
#         result_radios["radios"].append(obj)
    
#     return result_radios


# def getInterfaces():
    

# def stateSim(device_serial, model):
#     now = datetime.now()
#     payload = {}
#     ping = {}
#     system = {}
#     inner_payload = {}

#     system["id"] = ''.join(random.choices(string.ascii_letters, k=15))
#     system["host"] = "https://simulation-data.local:17002"


#     inner_payload["serial"] = device_serial
#     inner_payload["uuid"] = random.randint(500000, 600000)
#     inner_payload["state"] = {}
#     inner_payload["state"]["version"] = random.randint(1,5)
#     inner_payload["link-state"] = {}
#     inner_payload["lldp-peers"] = {}



payload_to_send_1 = {
    "system": {"id": 1642573294758168104, "host": "https://owgw.wlan.local:17002"}, 
    "payload": {"serial": "aabbaaccaabb", "state": {

        "unit": {
                "memory": {
                        "total": 973131776,
                        "free": 801902592,
                        "cached": 27987968,
                        "buffered": 9269248
                },
                "localtime": 1697717718,
                "uptime": 1393,
                "load": [
                        0.0166018,
                        0.0527352,
                        0.0195315
                ],
                "temperature": [
                        59,
                        60
                ],
                "boottime": 1697004843,
                "cpu_load": [
                        5,
                        17,
                        1,
                        2,
                        1
                ]
        },
        "radios": [
                {
                        "channel": 149,
                        "channels": [
                                149,
                                155
                        ],
                        "frequency": [
                                5745,
                                5775
                        ],
                        "channel_width": 80,
                        "tx_power": 18,
                        "survey": [
                        ],
                        "phy": "platform/soc/c000000.wifi",
                        "temperature": 52,
                        "band": [
                                "5G"
                        ]
                },
                {
                        "channel": 11,
                        "channels": [
                                11
                        ],
                        "frequency": [
                                2462
                        ],
                        "channel_width": 20,
                        "tx_power": 3,
                        "survey": [
                        ],
                        "phy": "platform/soc/c000000.wifi+1",
                        "temperature": 55,
                        "band": [
                                "2G"
                        ]
                }
        ],
        "interfaces": [
                {
                        "name": "up0v0",
                        "location": "/interfaces/0",
                        "ipv4": {
                                "addresses": [
                                        "192.168.1.173/24"
                                ],
                                "public_ip": "124.123.176.88",
                                "leasetime": 86400,
                                "dhcp_server": "192.168.1.1"
                        },
                        "uptime": 1350,
                        "dns_servers": [
                                "192.168.1.1"
                        ],
                        "clients": [
                                {
                                        "mac": "50:57:9c:86:19:70",
                                        "ipv4_addresses": [
                                                "192.168.1.106"
                                        ],
                                        "ipv6_addresses": [
                                                "fe80:0:0:0:5257:9cff:fe86:1970"
                                        ],
                                        "ports": [
                                                "WAN"
                                        ],
                                        "last_seen": 0
                                },
                                {
                                        "mac": "ac:f1:08:19:81:56",
                                        "ipv6_addresses": [
                                                "fe80:0:0:0:aef1:8ff:fe19:8156"
                                        ],
                                        "ports": [
                                                "WAN"
                                        ],
                                        "last_seen": 0
                                },
                                {
                                        "mac": "c8:c7:50:dc:27:58",
                                        "ipv4_addresses": [
                                                "192.168.1.1"
                                        ],
                                        "ports": [
                                                "WAN"
                                        ],
                                        "last_seen": 0
                                },
                                {
                                        "mac": "60:e3:2b:e8:f7:0b",
                                        "ipv4_addresses": [
                                                "192.168.1.239"
                                        ],
                                        "ports": [
                                                "wlan0"
                                        ]
                                }
                        ],
                        "ssids": [
                                {
                                        "radio": {
                                                "$ref": "#/radios/0"
                                        },
                                        "phy": "platform/soc/c000000.wifi",
                                        "band": "5G",
                                        "location": "/interfaces/0/ssids/0",
                                        "ssid": "TTGLab",
                                        "mode": "ap",
                                        "bssid": "90:3c:b3:bb:28:3f",
                                        "frequency": [
                                                5745,
                                                5775
                                        ],
                                        "associations": [
                                                {
                                                        "bssid": "90:3c:b3:bb:28:3f",
                                                        "station": "60:e3:2b:e8:f7:0b",
                                                        "connected": 27,
                                                        "inactive": 0,
                                                        "tx_duration": 258909,
                                                        "rx_duration": 0,
                                                        "rssi": -55,
                                                        "ack_signal": -34,
                                                        "ack_signal_avg": -33,
                                                        "rx_packets": 1625,
                                                        "tx_packets": 2360,
                                                        "rx_bytes": 292368,
                                                        "tx_bytes": 1711447,
                                                        "tx_retries": 0,
                                                        "tx_failed": 0,
                                                        "rx_rate": {
                                                                "bitrate": 866700,
                                                                "sgi": "true",
                                                                "vht": "true",
                                                                "mcs": 9,
                                                                "nss": 2,
                                                                "chwidth": 80
                                                        },
                                                        "tx_rate": {
                                                                "bitrate": 866700,
                                                                "sgi": "true",
                                                                "vht": "true",
                                                                "mcs": 9,
                                                                "nss": 2,
                                                                "chwidth": 80
                                                        },
                                                        "tx_mcs": "null",
                                                        "rx_mcs": [
                                                                {
                                                                        "mcs_stats_index": 3,
                                                                        "mcs_stats_mode": 2,
                                                                        "mcs_stats_nss": 2,
                                                                        "mcs_stats_bw": 4,
                                                                        "mcs_stats_nframes": 21
                                                                },
                                                                {
                                                                        "mcs_stats_index": 4,
                                                                        "mcs_stats_mode": 2,
                                                                        "mcs_stats_nss": 2,
                                                                        "mcs_stats_bw": 4,
                                                                        "mcs_stats_nframes": 33
                                                                },
                                                                {
                                                                        "mcs_stats_index": 5,
                                                                        "mcs_stats_mode": 2,
                                                                        "mcs_stats_nss": 2,
                                                                        "mcs_stats_bw": 4,
                                                                        "mcs_stats_nframes": 37
                                                                },
                                                                {
                                                                        "mcs_stats_index": 6,
                                                                        "mcs_stats_mode": 0,
                                                                        "mcs_stats_nss": 0,
                                                                        "mcs_stats_bw": 0,
                                                                        "mcs_stats_nframes": 2
                                                                },
                                                                {
                                                                        "mcs_stats_index": 6,
                                                                        "mcs_stats_mode": 2,
                                                                        "mcs_stats_nss": 2,
                                                                        "mcs_stats_bw": 4,
                                                                        "mcs_stats_nframes": 22
                                                                },
                                                                {
                                                                        "mcs_stats_index": 7,
                                                                        "mcs_stats_mode": 2,
                                                                        "mcs_stats_nss": 2,
                                                                        "mcs_stats_bw": 4,
                                                                        "mcs_stats_nframes": 24
                                                                },
                                                                {
                                                                        "mcs_stats_index": 8,
                                                                        "mcs_stats_mode": 2,
                                                                        "mcs_stats_nss": 2,
                                                                        "mcs_stats_bw": 4,
                                                                        "mcs_stats_nframes": 62
                                                                },
                                                                {
                                                                        "mcs_stats_index": 9,
                                                                        "mcs_stats_mode": 2,
                                                                        "mcs_stats_nss": 2,
                                                                        "mcs_stats_bw": 4,
                                                                        "mcs_stats_nframes": 1415
                                                                }
                                                        ],
                                                        "ipaddr_v4": "192.168.1.239",
                                                        "delta_counters": {
                                                                "rx_packets": 115,
                                                                "tx_packets": 524,
                                                                "rx_bytes": 19490,
                                                                "tx_bytes": 603527,
                                                                "tx_retries": 0,
                                                                "tx_failed": 0
                                                        }
                                                }
                                        ],
                                        "iface": "wlan0",
                                        "counters": {
                                                "rx_packets": 1619,
                                                "tx_packets": 2531,
                                                "rx_bytes": 292023,
                                                "tx_bytes": 1727443,
                                                "rx_errors": 0,
                                                "tx_errors": 0,
                                                "rx_dropped": 0,
                                                "tx_dropped": 0,
                                                "multicast": 0,
                                                "collisions": 0
                                        },
                                        # "delta_counters": {
                                        #         "rx_packets": 115,
                                        #         "tx_packets": 528,
                                        #         "rx_bytes": 19490,
                                        #         "tx_bytes": 603942,
                                        #         "rx_errors": 0,
                                        #         "tx_errors": 0,
                                        #         "rx_dropped": 0,
                                        #         "tx_dropped": 0,
                                        #         "multicast": 0,
                                        #         "collisions": 0
                                        # }
                                },
                                {
                                        "radio": {
                                                "$ref": "#/radios/0"
                                        },
                                        "phy": "platform/soc/c000000.wifi",
                                        "band": "5G",
                                        "location": "/interfaces/0/ssids/1",
                                        "ssid": "RealCom Solutions",
                                        "mode": "ap",
                                        "bssid": "92:3c:b3:bb:28:3f",
                                        "frequency": [
                                                5745,
                                                5775
                                        ],
                                        "iface": "wlan0-1",
                                        "counters": {
                                                "rx_packets": 0,
                                                "tx_packets": 170,
                                                "rx_bytes": 0,
                                                "tx_bytes": 15841,
                                                "rx_errors": 0,
                                                "tx_errors": 0,
                                                "rx_dropped": 0,
                                                "tx_dropped": 0,
                                                "multicast": 0,
                                                "collisions": 0
                                        },
                                        # "delta_counters": {
                                        #         "rx_packets": 0,
                                        #         "tx_packets": 3,
                                        #         "rx_bytes": 0,
                                        #         "tx_bytes": 218,
                                        #         "rx_errors": 0,
                                        #         "tx_errors": 0,
                                        #         "rx_dropped": 0,
                                        #         "tx_dropped": 0,
                                        #         "multicast": 0,
                                        #         "collisions": 0
                                        # }
                                },
                                {
                                        "radio": {
                                                "$ref": "#/radios/1"
                                        },
                                        "phy": "platform/soc/c000000.wifi+1",
                                        "band": "2G",
                                        "location": "/interfaces/0/ssids/0",
                                        "ssid": "TTGLab1",
                                        "mode": "ap",
                                        "bssid": "90:3c:b3:bb:28:3e",
                                        "frequency": [
                                                2462
                                        ],
                                        "iface": "wlan1",
                                        "counters": {
                                                "rx_packets": 0,
                                                "tx_packets": 235,
                                                "rx_bytes": 0,
                                                "tx_bytes": 20731,
                                                "rx_errors": 0,
                                                "tx_errors": 0,
                                                "rx_dropped": 0,
                                                "tx_dropped": 0,
                                                "multicast": 0,
                                                "collisions": 0
                                        },
                                        "delta_counters": {
                                                "rx_packets": 0,
                                                "tx_packets": 3,
                                                "rx_bytes": 0,
                                                "tx_bytes": 218,
                                                "rx_errors": 0,
                                                "tx_errors": 0,
                                                "rx_dropped": 0,
                                                "tx_dropped": 0,
                                                "multicast": 0,
                                                "collisions": 0
                                        }
                                },
                                {
                                        "radio": {
                                                "$ref": "#/radios/1"
                                        },
                                        "phy": "platform/soc/c000000.wifi+1",
                                        "band": "2G",
                                        "location": "/interfaces/0/ssids/1",
                                        "ssid": "RealCom Solutions1",
                                        "mode": "ap",
                                        "bssid": "92:3c:b3:bb:28:3e",
                                        "frequency": [
                                                2462
                                        ],
                                        "iface": "wlan1-1",
                                        "counters": {
                                                "rx_packets": 0,
                                                "tx_packets": 231,
                                                "rx_bytes": 0,
                                                "tx_bytes": 20395,
                                                "rx_errors": 0,
                                                "tx_errors": 0,
                                                "rx_dropped": 0,
                                                "tx_dropped": 0,
                                                "multicast": 0,
                                                "collisions": 0
                                        },
                                        "delta_counters": {
                                                "rx_packets": 0,
                                                "tx_packets": 3,
                                                "rx_bytes": 0,
                                                "tx_bytes": 218,
                                                "rx_errors": 0,
                                                "tx_errors": 0,
                                                "rx_dropped": 0,
                                                "tx_dropped": 0,
                                                "multicast": 0,
                                                "collisions": 0
                                        }
                                }
                        ],
                        "counters": {
                                "rx_packets": 0,
                                "tx_packets": 0,
                                "rx_bytes": 0,
                                "tx_bytes": 0,
                                "rx_errors": 0,
                                "tx_errors": 0,
                                "rx_dropped": 0,
                                "tx_dropped": 0,
                                "multicast": 722,
                                "collisions": 0
                        }
                },
                {
                        "name": "up1v10",
                        "location": "/interfaces/1",
                        "uptime": 210,
                        "counters": {
                                "rx_packets": 0,
                                "tx_packets": 4,
                                "rx_bytes": 0,
                                "tx_bytes": 400,
                                "rx_errors": 0,
                                "tx_errors": 0,
                                "rx_dropped": 0,
                                "tx_dropped": 0,
                                "multicast": 0,
                                "collisions": 0
                        },
                        "delta_counters": {
                                "tx_bytes": 400,
                                "tx_packets": 4,
                                "rx_bytes": 0,
                                "rx_packets": 0
                        }
                }
        ],
        "link-state": {
                "downstream": {
                        "LAN1": {
                                "carrier": 0,
                                "counters": {
                                        "rx_packets": 0,
                                        "tx_packets": 0,
                                        "rx_bytes": 0,
                                        "tx_bytes": 0,
                                        "rx_errors": 0,
                                        "tx_errors": 0,
                                        "rx_dropped": 0,
                                        "tx_dropped": 0,
                                        "multicast": 0,
                                        "collisions": 0
                                },
                                "delta_counters": {
                                        "rx_packets": 0,
                                        "tx_packets": 0,
                                        "rx_bytes": 0,
                                        "tx_bytes": 0,
                                        "rx_errors": 0,
                                        "tx_errors": 0,
                                        "rx_dropped": 0,
                                        "tx_dropped": 0,
                                        "multicast": 0,
                                        "collisions": 0
                                }
                        },
                        "LAN2": {
                                "carrier": 0,
                                "counters": {
                                        "rx_packets": 0,
                                        "tx_packets": 0,
                                        "rx_bytes": 0,
                                        "tx_bytes": 0,
                                        "rx_errors": 0,
                                        "tx_errors": 0,
                                        "rx_dropped": 0,
                                        "tx_dropped": 0,
                                        "multicast": 0,
                                        "collisions": 0
                                },
                                "delta_counters": {
                                        "rx_packets": 0,
                                        "tx_packets": 0,
                                        "rx_bytes": 0,
                                        "tx_bytes": 0,
                                        "rx_errors": 0,
                                        "tx_errors": 0,
                                        "rx_dropped": 0,
                                        "tx_dropped": 0,
                                        "multicast": 0,
                                        "collisions": 0
                                }
                        }
                },
                "upstream": {
                        "WAN": {
                                "carrier": 1,
                                "speed": 1000,
                                "duplex": "full",
                                "counters": {
                                        "rx_packets": 5406,
                                        "tx_packets": 2203,
                                        "rx_bytes": 2432366,
                                        "tx_bytes": 423244,
                                        "rx_errors": 0,
                                        "tx_errors": 0,
                                        "rx_dropped": 0,
                                        "tx_dropped": 0,
                                        "multicast": 2026,
                                        "collisions": 0
                                },
                                "delta_counters": {
                                        "rx_packets": 530,
                                        "tx_packets": 118,
                                        "rx_bytes": 606156,
                                        "tx_bytes": 23140,
                                        "rx_errors": 0,
                                        "tx_errors": 0,
                                        "rx_dropped": 0,
                                        "tx_dropped": 0,
                                        "multicast": 2,
                                        "collisions": 0
                                }
                        }
                }
        },
        "lldp-peers": {
                "downstream": {
                },
                "upstream": {
                }
        },
        "version": 1
}
}
}

payload_to_send_2 = { "system" : {
"id" : 1689213608446493479 , "host" : "https://owgw-owgw:17002" } ,

"payload" : {
"serial":"e49d731c0bd3",

"state":{
"interfaces":[{
"clients":[
{"ipv4_addresses":["192.168.29.1"],"ipv6_addresses":["fe80:0:0:0:6ec2:42ff:fe11:fba9"],"last_seen":0,"mac":"6c:c2:42:11:fb:a9","ports":["WAN"]},
{"ipv4_addresses":["192.168.29.103"],"last_seen":0,"mac":"70:32:17:c8:f3:16","ports":["WAN"]},
{"ipv4_addresses":["192.168.29.14"],"ipv6_addresses":["fe80:0:0:0:923c:b3ff:feb1:6e33"],"last_seen":0,"mac":"90:3c:b3:b1:6e:33","ports":["WAN"]},
{"ipv4_addresses":["192.168.29.249"],"last_seen":0,"mac":"a0:91:a2:5b:f6:e3","ports":["WAN"]},
{"ipv4_addresses":["192.168.29.227"],"ipv6_addresses":["fe80:0:0:0:d6ba:baff:fea1:3b80"],"last_seen":0,"mac":"d4:ba:ba:a1:3b:80","ports":["WAN"]},
{"ipv4_addresses":["192.168.29.58"],"ipv6_addresses":["fe80:0:0:0:d6ba:baff:fea1:3e70"],"last_seen":0,"mac":"d4:ba:ba:a1:3e:70","ports":["WAN"]},
{"ipv4_addresses":["192.168.29.239"],"mac":"80:35:c1:fd:a7:64","ports":["wlan0-3"]},
{"ipv4_addresses":["192.168.29.183"],"mac":"a6:6f:b0:b0:b7:af","ports":["wlan1-2"]}
],

"counters":{"collisions":0,"multicast":102872,"rx_bytes":0,"rx_dropped":0,"rx_errors":0,"rx_packets":0,"tx_bytes":0,"tx_dropped":0,"tx_errors":0,"tx_packets":0},
"dns_servers":["192.168.29.1"],
"ipv4":{"addresses":["192.168.29.138/24"],"dhcp_server":"192.168.29.1","leasetime":82800,"public_ip":"49.37.155.80"},
"location":"/interfaces/0",
"name":"up0v0",

"ssids":[
    {
                "associations":[
            {"ack_signal":-19,"ack_signal_avg":-19,"bssid":"ee:9d:73:1c:0b:d5","connected":30461,"delta_counters":{"rx_bytes":71,"rx_packets":1,"tx_bytes":60,"tx_failed":0,"tx_packets":1,"tx_retries":0},"inactive":0,"ipaddr_v4":"192.168.29.239","rssi":-19,"rx_bytes":887227,"rx_duration":0,"rx_packets":5883,"rx_rate":{"bitrate":72200,"chwidth":20,"ht":"true","mcs":7,"sgi":"true"},"station":"80:35:c1:fd:a7:01","tx_bytes":1300065,"tx_duration":2671044,"tx_failed":0,"tx_packets":3961,"tx_rate":{"bitrate":72200,"chwidth":20,"ht":"true","mcs":7,"sgi":"true"},"tx_retries":0},
                        # {"ack_signal":-19,"ack_signal_avg":-19,"bssid":"ee:9d:73:1c:0b:d1","connected":301,"delta_counters":{"rx_bytes":71,"rx_packets":1,"tx_bytes":60,"tx_failed":0,"tx_packets":1,"tx_retries":0},"inactive":0,"ipaddr_v4":"192.168.29.239","rssi":-19,"rx_bytes":887227,"rx_duration":0,"rx_packets":5883,"rx_rate":{"bitrate":72200,"chwidth":20,"ht":"true","mcs":7,"sgi":"true"},"station":"80:35:c1:fd:a7:02","tx_bytes":1300065,"tx_duration":264,"tx_failed":0,"tx_packets":3961,"tx_rate":{"bitrate":72200,"chwidth":20,"ht":"true","mcs":7,"sgi":"true"},"tx_retries":0},
                        # {"ack_signal":-19,"ack_signal_avg":-19,"bssid":"ee:9d:73:1c:0b:d2","connected":302,"delta_counters":{"rx_bytes":71,"rx_packets":1,"tx_bytes":60,"tx_failed":0,"tx_packets":1,"tx_retries":0},"inactive":0,"ipaddr_v4":"192.168.29.239","rssi":-19,"rx_bytes":887227,"rx_duration":0,"rx_packets":5883,"rx_rate":{"bitrate":72200,"chwidth":20,"ht":"true","mcs":7,"sgi":"true"},"station":"80:35:c1:fd:a7:03","tx_bytes":2300065,"tx_duration":26,"tx_failed":0,"tx_packets":3961,"tx_rate":{"bitrate":72200,"chwidth":20,"ht":"true","mcs":7,"sgi":"true"},"tx_retries":0},
                        # {"ack_signal":-19,"ack_signal_avg":-19,"bssid":"ee:9d:73:1c:0b:d3","connected":303,"delta_counters":{"rx_bytes":71,"rx_packets":1,"tx_bytes":60,"tx_failed":0,"tx_packets":1,"tx_retries":0},"inactive":0,"ipaddr_v4":"192.168.29.239","rssi":-19,"rx_bytes":887227,"rx_duration":0,"rx_packets":5883,"rx_rate":{"bitrate":72200,"chwidth":20,"ht":"true","mcs":7,"sgi":"true"},"station":"80:35:c1:fd:a7:04","tx_bytes":3300065,"tx_duration":2671044,"tx_failed":0,"tx_packets":3961,"tx_rate":{"bitrate":72200,"chwidth":20,"ht":"true","mcs":7,"sgi":"true"},"tx_retries":0},
                        # {"ack_signal":-19,"ack_signal_avg":-19,"bssid":"ee:9d:73:1c:0b:d4","connected":304,"delta_counters":{"rx_bytes":71,"rx_packets":1,"tx_bytes":60,"tx_failed":0,"tx_packets":1,"tx_retries":0},"inactive":0,"ipaddr_v4":"192.168.29.239","rssi":-19,"rx_bytes":887227,"rx_duration":0,"rx_packets":5883,"rx_rate":{"bitrate":72200,"chwidth":20,"ht":"true","mcs":7,"sgi":"true"},"station":"80:35:c1:fd:a7:05","tx_bytes":4300065,"tx_duration":2671044,"tx_failed":0,"tx_packets":3961,"tx_rate":{"bitrate":72200,"chwidth":20,"ht":"true","mcs":7,"sgi":"true"},"tx_retries":0},
                       {"ack_signal":-19,"ack_signal_avg":-19,"bssid":"ee:9d:73:1c:0b:d5","connected":305,"delta_counters":{"rx_bytes":71,"rx_packets":1,"tx_bytes":60,"tx_failed":0,"tx_packets":1,"tx_retries":0},"inactive":0,"ipaddr_v4":"192.168.29.239","rssi":-19,"rx_bytes":887227,"rx_duration":0,"rx_packets":5883,"rx_rate":{"bitrate":72200,"chwidth":20,"ht":"true","mcs":7,"sgi":"true"},"station":"80:35:c1:fd:a7:06","tx_bytes":5300065,"tx_duration":2671044,"tx_failed":0,"tx_packets":3961,"tx_rate":{"bitrate":72200,"chwidth":20,"ht":"true","mcs":7,"sgi":"true"},"tx_retries":0}
        ],
        "band":"2G","bssid":"e4:9d:73:1c:0b:d5","counters":{"collisions":0,"multicast":0,"rx_bytes":0,"rx_dropped":0,"rx_errors":0,"rx_packets":0,"tx_bytes":13216466,"tx_dropped":0,"tx_errors":0,"tx_packets":138126},"delta_counters":{"collisions":0,"multicat":0,"rx_bytes":0,"rx_dropped":0,"rx_errors":0,"rx_packets":0,"tx_bytes":11694,"tx_dropped":0,"tx_errors":0,"tx_failed":0,"tx_packets":125,"tx_retries":0},"frequency":[2437],"iface":"wlan0","location":"/interfaces/0/ssids/0","mode":"ap","phy":"platform/soc/c000000.wifi","radio":{"$ref":"#/radios/0"},"ssid":"V1_MPSK"},
    {"band":"2G","bssid":"e6:9d:73:1c:0b:d5","counters":{"collisions":0,"multicast":0,"rx_bytes":369684072,"rx_dropped":0,"rx_errors":0,"rx_packets":970187,"tx_bytes":1228915883,"tx_dropped":0,"tx_errors":0,"tx_packets":1134095},"delta_counters":{"collisions":0,"multicat":0,"rx_bytes":0,"rx_dropped":0,"rx_errors":0,"rx_packets":0,"tx_bytes":11694,"tx_dropped":0,"tx_errors":0,"tx_failed":0,"tx_packets":125,"tx_retries":0},"frequency":[2437],"iface":"wlan0-1","location":"/interfaces/0/ssids/1","mode":"ap","phy":"platform/soc/c000000.wifi","radio":{"$ref":"#/radios/0"},"ssid":"V1_Open"},
    {"band":"2G","bssid":"e2:9d:73:1c:0b:d5","counters":{"collisions":0,"multicast":0,"rx_bytes":0,"rx_dropped":0,"rx_errors":0,"rx_packets":0,"tx_bytes":13216466,"tx_dropped":0,"tx_errors":0,"tx_packets":138126},"delta_counters":{"collisions":0,"multicat":0,"rx_bytes":0,"rx_dropped":0,"rx_errors":0,"rx_packets":0,"tx_bytes":11694,"tx_dropped":0,"tx_errors":0,"tx_failed":0,"tx_packets":125,"tx_retries":0},"frequency":[2437],"iface":"wlan0-2","location":"/interfaces/0/ssids/2","mode":"ap","phy":"platform/soc/c000000.wifi","radio":{"$ref":"#/radios/0"},"ssid":"V1_PSK"},
    {
        "associations":[
            {"ack_signal":-19,"ack_signal_avg":-19,"bssid":"ee:9d:73:1c:0b:d5","connected":30461,"delta_counters":{"rx_bytes":71,"rx_packets":1,"tx_bytes":60,"tx_failed":0,"tx_packets":1,"tx_retries":0},"inactive":0,"ipaddr_v4":"192.168.29.239","rssi":-19,"rx_bytes":887227,"rx_duration":0,"rx_packets":5883,"rx_rate":{"bitrate":72200,"chwidth":20,"ht":"true","mcs":7,"sgi":"true"},"station":"80:35:c1:fd:a7:07","tx_bytes":1300065,"tx_duration":2671044,"tx_failed":0,"tx_packets":3961,"tx_rate":{"bitrate":72200,"chwidth":20,"ht":"true","mcs":7,"sgi":"true"},"tx_retries":0},
                        # {"ack_signal":-19,"ack_signal_avg":-19,"bssid":"ee:9d:73:1c:0b:d6","connected":301,"delta_counters":{"rx_bytes":71,"rx_packets":1,"tx_bytes":60,"tx_failed":0,"tx_packets":1,"tx_retries":0},"inactive":0,"ipaddr_v4":"192.168.29.239","rssi":-19,"rx_bytes":887227,"rx_duration":0,"rx_packets":5883,"rx_rate":{"bitrate":72200,"chwidth":20,"ht":"true","mcs":7,"sgi":"true"},"station":"80:35:c1:fd:a7:08","tx_bytes":1300065,"tx_duration":264,"tx_failed":0,"tx_packets":3961,"tx_rate":{"bitrate":72200,"chwidth":20,"ht":"true","mcs":7,"sgi":"true"},"tx_retries":0},
                        # {"ack_signal":-19,"ack_signal_avg":-19,"bssid":"ee:9d:73:1c:0b:d7","connected":302,"delta_counters":{"rx_bytes":71,"rx_packets":1,"tx_bytes":60,"tx_failed":0,"tx_packets":1,"tx_retries":0},"inactive":0,"ipaddr_v4":"192.168.29.239","rssi":-19,"rx_bytes":887227,"rx_duration":0,"rx_packets":5883,"rx_rate":{"bitrate":72200,"chwidth":20,"ht":"true","mcs":7,"sgi":"true"},"station":"80:35:c1:fd:a7:09","tx_bytes":2300065,"tx_duration":26,"tx_failed":0,"tx_packets":3961,"tx_rate":{"bitrate":72200,"chwidth":20,"ht":"true","mcs":7,"sgi":"true"},"tx_retries":0},
                        # {"ack_signal":-19,"ack_signal_avg":-19,"bssid":"ee:9d:73:1c:0b:d8","connected":303,"delta_counters":{"rx_bytes":71,"rx_packets":1,"tx_bytes":60,"tx_failed":0,"tx_packets":1,"tx_retries":0},"inactive":0,"ipaddr_v4":"192.168.29.239","rssi":-19,"rx_bytes":887227,"rx_duration":0,"rx_packets":5883,"rx_rate":{"bitrate":72200,"chwidth":20,"ht":"true","mcs":7,"sgi":"true"},"station":"80:35:c1:fd:a7:10","tx_bytes":3300065,"tx_duration":2671044,"tx_failed":0,"tx_packets":3961,"tx_rate":{"bitrate":72200,"chwidth":20,"ht":"true","mcs":7,"sgi":"true"},"tx_retries":0},
                        # {"ack_signal":-19,"ack_signal_avg":-19,"bssid":"ee:9d:73:1c:0b:d9","connected":304,"delta_counters":{"rx_bytes":71,"rx_packets":1,"tx_bytes":60,"tx_failed":0,"tx_packets":1,"tx_retries":0},"inactive":0,"ipaddr_v4":"192.168.29.239","rssi":-19,"rx_bytes":887227,"rx_duration":0,"rx_packets":5883,"rx_rate":{"bitrate":72200,"chwidth":20,"ht":"true","mcs":7,"sgi":"true"},"station":"80:35:c1:fd:a7:11","tx_bytes":4300065,"tx_duration":2671044,"tx_failed":0,"tx_packets":3961,"tx_rate":{"bitrate":72200,"chwidth":20,"ht":"true","mcs":7,"sgi":"true"},"tx_retries":0},
                       {"ack_signal":-19,"ack_signal_avg":-19,"bssid":"ee:9d:73:1c:0b:d10","connected":305,"delta_counters":{"rx_bytes":71,"rx_packets":1,"tx_bytes":60,"tx_failed":0,"tx_packets":1,"tx_retries":0},"inactive":0,"ipaddr_v4":"192.168.29.239","rssi":-19,"rx_bytes":887227,"rx_duration":0,"rx_packets":5883,"rx_rate":{"bitrate":72200,"chwidth":20,"ht":"true","mcs":7,"sgi":"true"},"station":"80:35:c1:fd:a7:12","tx_bytes":5300065,"tx_duration":2671044,"tx_failed":0,"tx_packets":3961,"tx_rate":{"bitrate":72200,"chwidth":20,"ht":"true","mcs":7,"sgi":"true"},"tx_retries":0}
        ],
     "band":"2G","bssid":"ee:9d:73:1c:0b:d5","counters":{"collisions":0,"multicast":0,"rx_bytes":2355662,"rx_dropped":0,"rx_errors":0,"rx_packets":15442,"tx_bytes":24026801,"tx_dropped":0,"tx_errors":0,"tx_packets":152085},"delta_counters":{"collisions":0,"multicat":0,"rx_bytes":71,"rx_dropped":0,"rx_errors":0,"rx_packets":1,"tx_bytes":11754,"tx_dropped":0,"tx_errors":0,"tx_failed":0,"tx_packets":126,"tx_retries":0},"frequency":[2437],"iface":"wlan0-3","location":"/interfaces/0/ssids/3","mode":"ap","phy":"platform/soc/c000000.wifi","radio":{"$ref":"#/radios/0"},"ssid":"V1_EnterpriseAAA"
    },
    {"band":"2G","bssid":"ea:9d:73:1c:0b:d5","counters":{"collisions":0,"multicast":0,"rx_bytes":0,"rx_dropped":0,"rx_errors":0,"rx_packets":0,"tx_bytes":13216466,"tx_dropped":0,"tx_errors":0,"tx_packets":138126},"delta_counters":{"collisions":0,"multicat":0,"rx_bytes":0,"rx_dropped":0,"rx_errors":0,"rx_packets":0,"tx_bytes":11694,"tx_dropped":0,"tx_errors":0,"tx_failed":0,"tx_packets":125,"tx_retries":0},"frequency":[2437],"iface":"wlan0-4","location":"/interfaces/0/ssids/4","mode":"ap","phy":"platform/soc/c000000.wifi","radio":{"$ref":"#/radios/0"},"ssid":"V1_SAE_WPA3"},
    {"band":"5G","bssid":"e4:9d:73:1c:0b:d6","counters":{"collisions":0,"multicast":0,"rx_bytes":0,"rx_dropped":0,"rx_errors":0,"rx_packets":0,"tx_bytes":13216568,"tx_dropped":0,"tx_errors":0,"tx_packets":138127},"delta_counters":{"collisions":0,"multicat":0,"rx_bytes":0,"rx_dropped":0,"rx_errors":0,"rx_packets":0,"tx_bytes":11694,"tx_dropped":0,"tx_errors":0,"tx_failed":0,"tx_packets":125,"tx_retries":0},"frequency":[5180,5210],"iface":"wlan1","location":"/interfaces/0/ssids/0","mode":"ap","phy":"platform/soc/soc:wifi2@c000000","radio":{"$ref":"#/radios/1"},"ssid":"V1_MPSK"},
    {"band":"5G","bssid":"e6:9d:73:1c:0b:d6","counters":{"collisions":0,"multicast":0,"rx_bytes":0,"rx_dropped":0,"rx_errors":0,"rx_packets":0,"tx_bytes":13216568,"tx_dropped":0,"tx_errors":0,"tx_packets":138127},"delta_counters":{"collisions":0,"multicat":0,"rx_bytes":0,"rx_dropped":0,"rx_errors":0,"rx_packets":0,"tx_bytes":11694,"tx_dropped":0,"tx_errors":0,"tx_failed":0,"tx_packets":125,"tx_retries":0},"frequency":[5180,5210],"iface":"wlan1-1","location":"/interfaces/0/ssids/1","mode":"ap","phy":"platform/soc/soc:wifi2@c000000","radio":{"$ref":"#/radios/1"},"ssid":"V1_Open"},
    {
        "associations":[
            {"ack_signal":-48,"ack_signal_avg":-48,"bssid":"e2:9d:73:1c:0b:d11","connected":3789,"delta_counters":{"rx_bytes":13822,"rx_packets":102,"tx_bytes":10485,"tx_failed":0,"tx_packets":90,"tx_retries":0},"inactive":0,"ipaddr_v4":"192.168.29.183","rssi":-43,"rx_bytes":14114876,"rx_duration":0,"rx_packets":23087,"rx_rate":{"bitrate":86700,"chwidth":20,"mcs":9,"nss":1,"vht":"true"},"station":"a6:6f:b0:b0:b7:13","tx_bytes":6934110,"tx_duration":1210597,"tx_failed":32,"tx_packets":13565,"tx_rate":{"bitrate":433300,"chwidth":80,"mcs":9,"nss":1,"sgi":"true","vht":"true"},"tx_retries":0}
            ],
     "band":"5G","bssid":"e2:9d:73:1c:0b:d6","counters":{"collisions":0,"multicast":0,"rx_bytes":14068503,"rx_dropped":0,"rx_errors":0,"rx_packets":22405,"tx_bytes":20135809,"tx_dropped":0,"tx_errors":0,"tx_packets":151620},"delta_counters":{"collisions":0,"multicat":0,"rx_bytes":14093,"rx_dropped":0,"rx_errors":0,"rx_packets":104,"tx_bytes":22119,"tx_dropped":0,"tx_errors":0,"tx_failed":0,"tx_packets":214,"tx_retries":0},"frequency":[5180,5210],"iface":"wlan1-2","location":"/interfaces/0/ssids/2","mode":"ap","phy":"platform/soc/soc:wifi2@c000000","radio":{"$ref":"#/radios/1"},"ssid":"V1_PSK"
    },
    {"band":"5G","bssid":"ee:9d:73:1c:0b:d6","counters":{"collisions":0,"multicast":0,"rx_bytes":0,"rx_dropped":0,"rx_errors":0,"rx_packets":0,"tx_bytes":13216568,"tx_dropped":0,"tx_errors":0,"tx_packets":138127},"delta_counters":{"collisions":0,"multicat":0,"rx_bytes":0,"rx_dropped":0,"rx_errors":0,"rx_packets":0,"tx_bytes":11694,"tx_dropped":0,"tx_errors":0,"tx_failed":0,"tx_packets":125,"tx_retries":0},"frequency":[5180,5210],"iface":"wlan1-3","location":"/interfaces/0/ssids/3","mode":"ap","phy":"platform/soc/soc:wifi2@c000000","radio":{"$ref":"#/radios/1"},"ssid":"V1_EnterpriseAAA"},
    {"band":"5G","bssid":"ea:9d:73:1c:0b:d6","counters":{"collisions":0,"multicast":0,"rx_bytes":0,"rx_dropped":0,"rx_errors":0,"rx_packets":0,"tx_bytes":13216568,"tx_dropped":0,"tx_errors":0,"tx_packets":138127},"delta_counters":{"collisions":0,"multicat":0,"rx_bytes":0,"rx_dropped":0,"rx_errors":0,"rx_packets":0,"tx_bytes":11694,"tx_dropped":0,"tx_errors":0,"tx_failed":0,"tx_packets":125,"tx_retries":0},"frequency":[5180,5210],"iface":"wlan1-4","location":"/interfaces/0/ssids/4","mode":"ap","phy":"platform/soc/soc:wifi2@c000000","radio":{"$ref":"#/radios/1"},"ssid":"V1_SAE_WPA3"}],"uptime":96077}],

"link-state":{"downstream":{"LAN1":{"carrier":0},"LAN2":{"carrier":0},"LAN3":{"carrier":0},"LAN4":{"carrier":0}},"upstream":{"WAN":{"carrier":1,"counters":{"collisions":0,"multicast":0,"rx_bytes":1313354188,"rx_dropped":32,"rx_errors":0,"rx_packets":1399348,"tx_bytes":393698743,"tx_dropped":0,"tx_errors":0,"tx_packets":1045375},"delta_counters":{"collisions":0,"multicat":0,"rx_bytes":101777,"rx_dropped":0,"rx_errors":0,"rx_packets":429,"tx_bytes":18298,"tx_dropped":0,"tx_errors":0,"tx_failed":0,"tx_packets":121,"tx_retries":0},"duplex":"full","speed":1000}}},

"lldp-peers":{"downstream":{},"upstream":{"WAN":[{"capability":["Bridge","Router","Wlan"],"description":"Shasta AP - Name: AP-3b80, Model: WF-196, Venue: Venue1, Required VLANs: [0]","mac":"d4:ba:ba:a1:3b:80","management_ips":["192.168.29.227","fe80::2456:3aff:fe9d:ba95"],"name":"CIG WF196","port_descr":"eth0","port_id":"d4:ba:ba:a1:3b:80"},{"capability":["Bridge","Router","Wlan"],"description":"Shasta AP - Name: AP-6e33, Model: EAP-101, Venue: Venue2, Required VLANs: [0]","mac":"90:3c:b3:b1:6e:33","management_ips":["192.168.29.14","fe80::c5b:30ff:fee1:fc80"],"name":"EdgeCore EAP101","port_descr":"eth0","port_id":"90:3c:b3:b1:6e:33"},{"capability":["Bridge","Router","Wlan"],"description":"Shasta AP - Name: AP-3e70, Model: WF-188n, Venue: Venue2, Required VLANs: [0]","mac":"d4:ba:ba:a1:3e:70","management_ips":["192.168.29.58","fe80::4c6c:51ff:fe6f:4f23"],"name":"Cigtech WF-188n","port_descr":"eth0","port_id":"d4:ba:ba:a1:3e:70"}]}},

"radios":[{"band":["2G"],"channel":6,"channel_width":20,"channels":[6],"frequency":[2437],"phy":"platform/soc/c000000.wifi","survey":[],"temperature":76,"tx_power":25},{"band":["5G"],"channel":36,"channel_width":80,"channels":[36,42],"frequency":[5180,5210],"phy":"platform/soc/soc:wifi2@c000000","survey":[],"temperature":54,"tx_power":22}],

"unit":{"boottime":1701147640,"cpu_load":[5,6,3],"load":[254398,191409,183108],"localtime":1701243792,"memory":{"buffered":10989568,"cached":33865728,"free":218345472,"total":413765632},"temperature":[64,68],"uptime":96152},

"version":1},"uuid":1701170047}}
import random
import time
import json
import string
from datetime import datetime, timedelta
from confluent_kafka import Producer


def delivery_report(err, msg):
    """ Called once for each message produced to indicate delivery result.
        Triggered by poll() or flush(). """
    if err is not None:
        print('Message delivery failed: {}'.format(err))
    else:
        print('Message delivered to {} [{}]'.format(msg.topic(), msg.partition()))


def sendToKafka(data):
    print("sending to kafka")
    kafka_producer.produce(topic, data.encode('utf-8'), callback=delivery_report)


kafka_broker = 'localhost:9092'
topic = "state"
kafka_producer = Producer({'bootstrap.servers': kafka_broker})


def send_one():
        temp_p = copy.deepcopy(payload_to_send_1)
        # for each_device in device_serial_model:
        random_number_1 = random.randint(1,4)
        random_number_2 = random.randint(5,8)
        temp_p["payload"]["serial"] = "aaaaaaaaaaa1"
        #     print("=====",temp_p["payload"]["state"]["interfaces"][0]["ssids"][1])
        # del(temp_p["payload"]["state"]["interfaces"][0]["ssids"][random_number_1])
        # del(temp_p["payload"]["state"]["interfaces"][0]["ssids"][random_number_2])
        interfaces = temp_p.get("payload").get("state").get("interfaces")
        temp_p["payload"]["state"]["unit"]["localtime"] = datetime.now().strftime("%s")
        # for each_interface in interfaces:
        #         if len(each_interface) > 0 and each_interface.get("ssids") is not None:
        #                 ssids_list = each_interface.get("ssids")
        #                 if ssids_list is not None and len(ssids_list) > 0:
        #                         for each_ssid in ssids_list:
        #                                 associations_list = each_ssid.get("associations")
        #                                 if  associations_list is not None and len(associations_list) > 0:
        #                                         for each_association in associations_list:
        #                                                 each_association["delta_counters"]["tx_bytes"] = random.randint(10000000, 20000000)
        #                                                 each_association["delta_counters"]["rx_bytes"] = random.randint(10000000, 20000000)
        #                                                 each_association["rssi"] = random.randint(20,40) * (-1)
        #                                                 each_association["connected"] = random.randint(100,500)

        print("sending for serial", temp_p["payload"]["serial"])
        sendToKafka(json.dumps(temp_p))

def send_two():
        temp_p = copy.deepcopy(payload_to_send_2)
        # for each_device in device_serial_model:
        random_number_1 = random.randint(1,4)
        random_number_2 = random.randint(5,8)
        temp_p["payload"]["serial"] = "aaaaaaaaaaa2"
        #     print("=====",temp_p["payload"]["state"]["interfaces"][0]["ssids"][1])
        # del(temp_p["payload"]["state"]["interfaces"][0]["ssids"][random_number_1])
        # del(temp_p["payload"]["state"]["interfaces"][0]["ssids"][random_number_2])
        interfaces = temp_p.get("payload").get("state").get("interfaces")
        temp_p["payload"]["state"]["unit"]["localtime"] = (datetime.now() + timedelta(minutes = 2)).strftime("%s")
        for each_interface in interfaces:
                if len(each_interface) > 0 and each_interface.get("ssids") is not None:
                        ssids_list = each_interface.get("ssids")
                        if ssids_list is not None and len(ssids_list) > 0:
                                for each_ssid in ssids_list:
                                        associations_list = each_ssid.get("associations")
                                        if  associations_list is not None and len(associations_list) > 0:
                                                for each_association in associations_list:
                                                        each_association["delta_counters"]["tx_bytes"] = random.randint(10000000, 20000000)
                                                        each_association["delta_counters"]["rx_bytes"] = random.randint(10000000, 20000000)
                                                        each_association["rssi"] = random.randint(20,40) * (-1)
                                                        each_association["connected"] = random.randint(100,500)
        print("sending for serial", temp_p["payload"]["serial"])
        sendToKafka(json.dumps(temp_p))

import copy
# device_serial_model = ['aabbaaccaabb$edgecore_101']
sleep_time = 20
count = 0
# while True:
#     temp_p = copy.deepcopy(payload_to_send_2)
#     # for each_device in device_serial_model:
#     random_number_1 = random.randint(1,4)
#     random_number_2 = random.randint(5,8)
#     print("=====",temp_p["payload"]["state"]["interfaces"][0]["ssids"][1])
#     del(temp_p["payload"]["state"]["interfaces"][0]["ssids"][random_number_1])
#     del(temp_p["payload"]["state"]["interfaces"][0]["ssids"][random_number_2])
#     interfaces = temp_p.get("payload").get("state").get("interfaces")
#     temp_p["payload"]["state"]["unit"]["localtime"] = datetime.now().strftime("%s")
#     for each_interface in interfaces:
#         if len(each_interface) > 0 and each_interface.get("ssids") is not None:
#             ssids_list = each_interface.get("ssids")
#             if ssids_list is not None and len(ssids_list) > 0:
#                 for each_ssid in ssids_list:
#                     associations_list = each_ssid.get("associations")
#                     if  associations_list is not None and len(associations_list) > 0:
#                         for each_association in associations_list:
#                             each_association["delta_counters"]["tx_bytes"] = random.randint(10000000, 20000000)
#                             each_association["delta_counters"]["rx_bytes"] = random.randint(10000000, 20000000)
#                             each_association["rssi"] = random.randint(20,40) * (-1)
#                             each_association["connected"] = random.randint(100,500)



    


#     sendToKafka(json.dumps(temp_p))
#     send_one()
#     send_two()
#     time.sleep(sleep_time)
#     count = count + 1

#     print("--- total count ", count)
#     print("unit is ", temp_p.get("payload").get("state").get("unit"))



switch_state = {"system": {"id": 1642573294758168104, "host": "https://owgw.wlan.local:17002"}, "payload": {"serial": "aabbaaccaabb", "state": {"interfaces":[{"clients":[],"counters":{"collisions":0,"multicast":377,"rx_bytes":45704,"rx_dropped":0,"rx_error":0,"rx_packets":582,"tx_bytes":30343,"tx_dropped":0,"tx_error":0,"tx_packets":82},"dns_servers":[],"ipv4":{},"location":"/interfaces/0","name":"Ethernet0","power_consumed":"0","uptime":119180},{"clients":[],"counters":{"collisions":0,"multicast":0,"rx_bytes":0,"rx_dropped":0,"rx_error":0,"rx_packets":0,"tx_bytes":0,"tx_dropped":0,"tx_error":0,"tx_packets":0},"dns_servers":[],"ipv4":{},"location":"/interfaces/1","name":"Ethernet1","power_consumed":"0","uptime":119180},{"clients":[],"counters":{"collisions":0,"multicast":0,"rx_bytes":0,"rx_dropped":0,"rx_error":0,"rx_packets":0,"tx_bytes":0,"tx_dropped":0,"tx_error":0,"tx_packets":0},"dns_servers":[],"ipv4":{},"location":"/interfaces/2","name":"Ethernet2","power_consumed":"0","uptime":119180},{"clients":[],"counters":{"collisions":0,"multicast":0,"rx_bytes":0,"rx_dropped":0,"rx_error":0,"rx_packets":0,"tx_bytes":0,"tx_dropped":0,"tx_error":0,"tx_packets":0},"dns_servers":[],"ipv4":{},"location":"/interfaces/3","name":"Ethernet3","power_consumed":"11074","uptime":119180},{"clients":[],"counters":{"collisions":0,"multicast":0,"rx_bytes":0,"rx_dropped":0,"rx_error":0,"rx_packets":0,"tx_bytes":0,"tx_dropped":0,"tx_error":0,"tx_packets":0},"dns_servers":[],"ipv4":{},"location":"/interfaces/4","name":"Ethernet4","power_consumed":"0","uptime":119180},{"clients":[],"counters":{"collisions":0,"multicast":52,"rx_bytes":0,"rx_dropped":0,"rx_error":0,"rx_packets":0,"tx_bytes":5854,"tx_dropped":0,"tx_error":0,"tx_packets":90},"dns_servers":[],"ipv4":{},"location":"/interfaces/5","name":"Ethernet5","power_consumed":"5263","uptime":119180},{"clients":[],"counters":{"collisions":0,"multicast":52,"rx_bytes":2618,"rx_dropped":0,"rx_error":0,"rx_packets":9,"tx_bytes":6467,"tx_dropped":0,"tx_error":0,"tx_packets":97},"dns_servers":[],"ipv4":{},"location":"/interfaces/6","name":"Ethernet6","power_consumed":"7103","uptime":119180},{"clients":[],"counters":{"collisions":0,"multicast":0,"rx_bytes":0,"rx_dropped":0,"rx_error":0,"rx_packets":0,"tx_bytes":0,"tx_dropped":0,"tx_error":0,"tx_packets":0},"dns_servers":[],"ipv4":{},"location":"/interfaces/7","name":"Ethernet7","power_consumed":"0","uptime":119180},{"clients":[],"counters":{"collisions":0,"multicast":0,"rx_bytes":0,"rx_dropped":0,"rx_error":0,"rx_packets":0,"tx_bytes":0,"tx_dropped":0,"tx_error":0,"tx_packets":0},"dns_servers":[],"ipv4":{},"location":"/interfaces/8","name":"Ethernet8","power_consumed":"0","uptime":119180},{"clients":[],"counters":{"collisions":0,"multicast":0,"rx_bytes":0,"rx_dropped":0,"rx_error":0,"rx_packets":0,"tx_bytes":0,"tx_dropped":0,"tx_error":0,"tx_packets":0},"dns_servers":[],"ipv4":{},"location":"/interfaces/9","name":"Ethernet9","power_consumed":"0","uptime":119180},{"clients":[],"counters":{"collisions":0,"multicast":53,"rx_bytes":2352,"rx_dropped":0,"rx_error":0,"rx_packets":10,"tx_bytes":6309,"tx_dropped":0,"tx_error":0,"tx_packets":96},"dns_servers":[],"ipv4":{},"location":"/interfaces/10","name":"Ethernet10","power_consumed":"6817","uptime":119180},{"clients":[],"counters":{"collisions":0,"multicast":0,"rx_bytes":0,"rx_dropped":0,"rx_error":0,"rx_packets":0,"tx_bytes":0,"tx_dropped":0,"tx_error":0,"tx_packets":0},"dns_servers":[],"ipv4":{},"location":"/interfaces/11","name":"Ethernet11","power_consumed":"0","uptime":119180},{"clients":[],"counters":{"collisions":0,"multicast":52,"rx_bytes":2496,"rx_dropped":0,"rx_error":0,"rx_packets":9,"tx_bytes":6531,"tx_dropped":0,"tx_error":0,"tx_packets":98},"dns_servers":[],"ipv4":{},"location":"/interfaces/12","name":"Ethernet12","power_consumed":"12296","uptime":119180},{"clients":[],"counters":{"collisions":0,"multicast":0,"rx_bytes":0,"rx_dropped":0,"rx_error":0,"rx_packets":0,"tx_bytes":0,"tx_dropped":0,"tx_error":0,"tx_packets":0},"dns_servers":[],"ipv4":{},"location":"/interfaces/13","name":"Ethernet13","power_consumed":"0","uptime":119180},{"clients":[],"counters":{"collisions":0,"multicast":0,"rx_bytes":0,"rx_dropped":0,"rx_error":0,"rx_packets":0,"tx_bytes":0,"tx_dropped":0,"tx_error":0,"tx_packets":0},"dns_servers":[],"ipv4":{},"location":"/interfaces/14","name":"Ethernet14","power_consumed":"0","uptime":119180},{"clients":[],"counters":{"collisions":0,"multicast":0,"rx_bytes":0,"rx_dropped":0,"rx_error":0,"rx_packets":0,"tx_bytes":0,"tx_dropped":0,"tx_error":0,"tx_packets":0},"dns_servers":[],"ipv4":{},"location":"/interfaces/15","name":"Ethernet15","power_consumed":"0","uptime":119180},{"clients":[],"counters":{"collisions":0,"multicast":52,"rx_bytes":2048,"rx_dropped":0,"rx_error":0,"rx_packets":9,"tx_bytes":6601,"tx_dropped":0,"tx_error":0,"tx_packets":99},"dns_servers":[],"ipv4":{},"location":"/interfaces/16","name":"Ethernet16","power_consumed":"10254","uptime":119180},{"clients":[],"counters":{"collisions":0,"multicast":0,"rx_bytes":0,"rx_dropped":0,"rx_error":0,"rx_packets":0,"tx_bytes":0,"tx_dropped":0,"tx_error":0,"tx_packets":0},"dns_servers":[],"ipv4":{},"location":"/interfaces/17","name":"Ethernet17","power_consumed":"0","uptime":119180},{"clients":[],"counters":{"collisions":0,"multicast":52,"rx_bytes":2240,"rx_dropped":0,"rx_error":0,"rx_packets":11,"tx_bytes":6695,"tx_dropped":0,"tx_error":0,"tx_packets":100},"dns_servers":[],"ipv4":{},"location":"/interfaces/18","name":"Ethernet18","power_consumed":"10269","uptime":119180},{"clients":[],"counters":{"collisions":0,"multicast":0,"rx_bytes":0,"rx_dropped":0,"rx_error":0,"rx_packets":0,"tx_bytes":0,"tx_dropped":0,"tx_error":0,"tx_packets":0},"dns_servers":[],"ipv4":{},"location":"/interfaces/19","name":"Ethernet19","power_consumed":"0","uptime":119180},{"clients":[],"counters":{"collisions":0,"multicast":0,"rx_bytes":0,"rx_dropped":0,"rx_error":0,"rx_packets":0,"tx_bytes":0,"tx_dropped":0,"tx_error":0,"tx_packets":0},"dns_servers":[],"ipv4":{},"location":"/interfaces/20","name":"Ethernet20","power_consumed":"5924","uptime":119180},{"clients":[],"counters":{"collisions":0,"multicast":0,"rx_bytes":0,"rx_dropped":0,"rx_error":0,"rx_packets":0,"tx_bytes":0,"tx_dropped":0,"tx_error":0,"tx_packets":0},"dns_servers":[],"ipv4":{},"location":"/interfaces/21","name":"Ethernet21","power_consumed":"0","uptime":119180},{"clients":[],"counters":{"collisions":0,"multicast":54,"rx_bytes":2516,"rx_dropped":0,"rx_error":0,"rx_packets":10,"tx_bytes":6467,"tx_dropped":0,"tx_error":0,"tx_packets":97},"dns_servers":[],"ipv4":{},"location":"/interfaces/22","name":"Ethernet22","power_consumed":"5769","uptime":119180},{"clients":[],"counters":{"collisions":0,"multicast":0,"rx_bytes":0,"rx_dropped":0,"rx_error":0,"rx_packets":0,"tx_bytes":0,"tx_dropped":0,"tx_error":0,"tx_packets":0},"dns_servers":[],"ipv4":{},"location":"/interfaces/23","name":"Ethernet23","power_consumed":"0","uptime":119180},{"clients":[],"counters":{"collisions":0,"multicast":0,"rx_bytes":0,"rx_dropped":0,"rx_error":0,"rx_packets":0,"tx_bytes":0,"tx_dropped":0,"tx_error":0,"tx_packets":0},"dns_servers":[],"ipv4":{},"location":"/interfaces/24","name":"Ethernet24","power_consumed":"0","uptime":119180},{"clients":[],"counters":{"collisions":0,"multicast":0,"rx_bytes":0,"rx_dropped":0,"rx_error":0,"rx_packets":0,"tx_bytes":0,"tx_dropped":0,"tx_error":0,"tx_packets":0},"dns_servers":[],"ipv4":{},"location":"/interfaces/25","name":"Ethernet25","power_consumed":"0","uptime":119180},{"clients":[],"counters":{"collisions":0,"multicast":0,"rx_bytes":0,"rx_dropped":0,"rx_error":0,"rx_packets":0,"tx_bytes":0,"tx_dropped":0,"tx_error":0,"tx_packets":0},"dns_servers":[],"ipv4":{},"location":"/interfaces/26","name":"Ethernet26","power_consumed":"0","uptime":119180},{"clients":[],"counters":{"collisions":0,"multicast":0,"rx_bytes":0,"rx_dropped":0,"rx_error":0,"rx_packets":0,"tx_bytes":0,"tx_dropped":0,"tx_error":0,"tx_packets":0},"dns_servers":[],"ipv4":{},"location":"/interfaces/27","name":"Ethernet27","power_consumed":"0","uptime":119180}],"link-state":{"upstream":{"Ethernet0":{"carrier":"true","counters":{"collisions":0,"multicast":377,"rx_bytes":45704,"rx_dropped":0,"rx_error":0,"rx_packets":582,"tx_bytes":30343,"tx_dropped":0,"tx_error":0,"tx_packets":82},"duplex":"full","speed":1000},"Ethernet1":{"carrier":"false","counters":{"collisions":0,"multicast":0,"rx_bytes":0,"rx_dropped":0,"rx_error":0,"rx_packets":0,"tx_bytes":0,"tx_dropped":0,"tx_error":0,"tx_packets":0}},"Ethernet10":{"carrier":"true","counters":{"collisions":0,"multicast":53,"rx_bytes":2352,"rx_dropped":0,"rx_error":0,"rx_packets":10,"tx_bytes":6309,"tx_dropped":0,"tx_error":0,"tx_packets":96},"duplex":"full","speed":1000},"Ethernet11":{"carrier":"false","counters":{"collisions":0,"multicast":0,"rx_bytes":0,"rx_dropped":0,"rx_error":0,"rx_packets":0,"tx_bytes":0,"tx_dropped":0,"tx_error":0,"tx_packets":0}},"Ethernet12":{"carrier":"true","counters":{"collisions":0,"multicast":52,"rx_bytes":2496,"rx_dropped":0,"rx_error":0,"rx_packets":9,"tx_bytes":6531,"tx_dropped":0,"tx_error":0,"tx_packets":98},"duplex":"full","speed":1000},"Ethernet13":{"carrier":"false","counters":{"collisions":0,"multicast":0,"rx_bytes":0,"rx_dropped":0,"rx_error":0,"rx_packets":0,"tx_bytes":0,"tx_dropped":0,"tx_error":0,"tx_packets":0}},"Ethernet14":{"carrier":"false","counters":{"collisions":0,"multicast":0,"rx_bytes":0,"rx_dropped":0,"rx_error":0,"rx_packets":0,"tx_bytes":0,"tx_dropped":0,"tx_error":0,"tx_packets":0}},"Ethernet15":{"carrier":"false","counters":{"collisions":0,"multicast":0,"rx_bytes":0,"rx_dropped":0,"rx_error":0,"rx_packets":0,"tx_bytes":0,"tx_dropped":0,"tx_error":0,"tx_packets":0}},"Ethernet16":{"carrier":"true","counters":{"collisions":0,"multicast":52,"rx_bytes":2048,"rx_dropped":0,"rx_error":0,"rx_packets":9,"tx_bytes":6601,"tx_dropped":0,"tx_error":0,"tx_packets":99},"duplex":"full","speed":1000},"Ethernet17":{"carrier":"false","counters":{"collisions":0,"multicast":0,"rx_bytes":0,"rx_dropped":0,"rx_error":0,"rx_packets":0,"tx_bytes":0,"tx_dropped":0,"tx_error":0,"tx_packets":0}},"Ethernet18":{"carrier":"true","counters":{"collisions":0,"multicast":52,"rx_bytes":2240,"rx_dropped":0,"rx_error":0,"rx_packets":11,"tx_bytes":6695,"tx_dropped":0,"tx_error":0,"tx_packets":100},"duplex":"full","speed":1000},"Ethernet19":{"carrier":"false","counters":{"collisions":0,"multicast":0,"rx_bytes":0,"rx_dropped":0,"rx_error":0,"rx_packets":0,"tx_bytes":0,"tx_dropped":0,"tx_error":0,"tx_packets":0}},"Ethernet2":{"carrier":"false","counters":{"collisions":0,"multicast":0,"rx_bytes":0,"rx_dropped":0,"rx_error":0,"rx_packets":0,"tx_bytes":0,"tx_dropped":0,"tx_error":0,"tx_packets":0}},"Ethernet20":{"carrier":"false","counters":{"collisions":0,"multicast":0,"rx_bytes":0,"rx_dropped":0,"rx_error":0,"rx_packets":0,"tx_bytes":0,"tx_dropped":0,"tx_error":0,"tx_packets":0}},"Ethernet21":{"carrier":"false","counters":{"collisions":0,"multicast":0,"rx_bytes":0,"rx_dropped":0,"rx_error":0,"rx_packets":0,"tx_bytes":0,"tx_dropped":0,"tx_error":0,"tx_packets":0}},"Ethernet22":{"carrier":"true","counters":{"collisions":0,"multicast":54,"rx_bytes":2516,"rx_dropped":0,"rx_error":0,"rx_packets":10,"tx_bytes":6467,"tx_dropped":0,"tx_error":0,"tx_packets":97},"duplex":"full","speed":1000},"Ethernet23":{"carrier":"false","counters":{"collisions":0,"multicast":0,"rx_bytes":0,"rx_dropped":0,"rx_error":0,"rx_packets":0,"tx_bytes":0,"tx_dropped":0,"tx_error":0,"tx_packets":0}},"Ethernet24":{"carrier":"false","counters":{"collisions":0,"multicast":0,"rx_bytes":0,"rx_dropped":0,"rx_error":0,"rx_packets":0,"tx_bytes":0,"tx_dropped":0,"tx_error":0,"tx_packets":0}},"Ethernet25":{"carrier":"false","counters":{"collisions":0,"multicast":0,"rx_bytes":0,"rx_dropped":0,"rx_error":0,"rx_packets":0,"tx_bytes":0,"tx_dropped":0,"tx_error":0,"tx_packets":0}},"Ethernet26":{"carrier":"false","counters":{"collisions":0,"multicast":0,"rx_bytes":0,"rx_dropped":0,"rx_error":0,"rx_packets":0,"tx_bytes":0,"tx_dropped":0,"tx_error":0,"tx_packets":0}},"Ethernet27":{"carrier":"false","counters":{"collisions":0,"multicast":0,"rx_bytes":0,"rx_dropped":0,"rx_error":0,"rx_packets":0,"tx_bytes":0,"tx_dropped":0,"tx_error":0,"tx_packets":0}},"Ethernet3":{"carrier":"false","counters":{"collisions":0,"multicast":0,"rx_bytes":0,"rx_dropped":0,"rx_error":0,"rx_packets":0,"tx_bytes":0,"tx_dropped":0,"tx_error":0,"tx_packets":0}},"Ethernet4":{"carrier":"false","counters":{"collisions":0,"multicast":0,"rx_bytes":0,"rx_dropped":0,"rx_error":0,"rx_packets":0,"tx_bytes":0,"tx_dropped":0,"tx_error":0,"tx_packets":0}},"Ethernet5":{"carrier":"true","counters":{"collisions":0,"multicast":52,"rx_bytes":0,"rx_dropped":0,"rx_error":0,"rx_packets":0,"tx_bytes":5854,"tx_dropped":0,"tx_error":0,"tx_packets":90},"duplex":"full","speed":1000},"Ethernet6":{"carrier":"true","counters":{"collisions":0,"multicast":52,"rx_bytes":2618,"rx_dropped":0,"rx_error":0,"rx_packets":9,"tx_bytes":6467,"tx_dropped":0,"tx_error":0,"tx_packets":97},"duplex":"full","speed":1000},"Ethernet7":{"carrier":"false","counters":{"collisions":0,"multicast":0,"rx_bytes":0,"rx_dropped":0,"rx_error":0,"rx_packets":0,"tx_bytes":0,"tx_dropped":0,"tx_error":0,"tx_packets":0}},"Ethernet8":{"carrier":"false","counters":{"collisions":0,"multicast":0,"rx_bytes":0,"rx_dropped":0,"rx_error":0,"rx_packets":0,"tx_bytes":0,"tx_dropped":0,"tx_error":0,"tx_packets":0}},"Ethernet9":{"carrier":"false","counters":{"collisions":0,"multicast":0,"rx_bytes":0,"rx_dropped":0,"rx_error":0,"rx_packets":0,"tx_bytes":0,"tx_dropped":0,"tx_error":0,"tx_packets":0}}}},"lldp-peers":{"downstream":{},"upstream":{}},"mac-forwarding-table":{"Ethernet0":{"1":["00:26:AD:00:42:40","24:FE:9A:0F:48:10","24:FE:9A:0F:52:69","60:EB:5A:01:20:31","90:2D:77:21:78:60","90:3C:B3:BB:1D:A0","90:3C:B3:BB:26:BC","98:19:2C:F9:C1:E2","98:19:2C:F9:C2:02","CC:CF:83:EA:C1:80","D0:21:F9:4D:7B:75","D0:21:F9:4D:7B:76","D0:77:CE:BD:63:38","D2:21:F9:59:9A:60","D4:BA:BA:A1:3A:C0","D4:BA:BA:A1:3C:C0","D4:BA:BA:A1:56:20","D8:D0:90:3C:7A:81","E4:5F:01:3D:68:C2","E4:5F:01:BA:86:32","E4:9D:73:1C:0A:1A"]},"Ethernet10":{"1":["90:3C:B3:BB:28:AE"]},"Ethernet12":{"1":["D4:BA:BA:A1:3A:E0"]},"Ethernet16":{"1":["D4:BA:BA:A1:50:E0"]},"Ethernet18":{"1":["D4:BA:BA:A1:4F:E0"]},"Ethernet22":{"1":["CC:CF:83:EA:BE:08"]},"Ethernet5":{"1":["D4:BA:BA:A1:3D:AA"]},"Ethernet6":{"1":["90:3C:B3:6C:42:5C"]},"overflow":"false"},"public_ip":"122.176.39.60","unit":{"load":[0.001748046837747097,0.0020947265438735485,0.0018603515345603228],"localtime":1712541869,"memory":{"buffered":27217920,"cached":293695488,"free":441659392,"total":1020993536},"poe":{"max-power-budget":0,"power-consumed":0,"power-status":"","power-threshold":0},"uptime":119180},"version":1}}}
while True:
    sendToKafka(json.dumps(switch_state))
    time.sleep(5)

