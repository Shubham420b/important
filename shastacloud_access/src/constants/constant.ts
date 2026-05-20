
export const sortPortMapping: any = {
    "Port": "portNumber",
    "Status": "status",
    "Speed": "speed",
    "Native VLAN": "nativeVLAN",
    "Trunk VLAN": "trunkVLAN",
    "PoE": "poe",
    "TxPackets": "txPackets",
    "RxPackets": "rxPackets",
    "TxTraffic": "txTraffic",
    "RxTraffic": "rxTraffic",
    "TxDrops": "txDropped",
    "RxDrops": "rxDropped",
    "TxError": "txError",
    "RxError": "rxError",
    "TxRate": "txRate",
    "RxRate": "rxRate"
}

export const compareSpeedDuplex: speedDuplexBody = {
    speed: 1000,
    duplex: "full"
}

export const NUMBER_OF_SSID = 8;
export const OPERATION_CUSTOM_CONFIG: string = "Custom Config";
export const OPERATION_VXLAN: string = "Vxlan";