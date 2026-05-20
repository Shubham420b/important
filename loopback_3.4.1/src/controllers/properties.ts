export const typeNumber = {
  type:"number"
}

export const typeBoolean = {
  type:"boolean"
}

export const typeString = {
  type:"string"
}

export const typeArray = {
  type: "array"
}

export const typeObject = {
  type: "object"
}

//infradevices-controller

export const venueInfraProperty = {
  connected: typeNumber,
  disconnected: typeNumber,
  pending: typeNumber,
  demo: typeNumber
}

export const orgInfraProperty = {
  connected: typeNumber,
  disconnected: typeNumber,
  pending: typeNumber,
  demo: typeNumber,
  connectedInfraTrend: typeNumber,
  disconnectedInfraTrend: typeNumber,
  pendingInfraTrend: typeNumber,
  demoInfraTrend: typeNumber
}

export const orgUEProperty = {
  connected_ue: typeNumber,
}

export const orgInfraGraphProperty = {
  label: typeString,
  infra_count: typeNumber
}

export const DeviceCountProp = {
  connected: typeNumber,
  disconnected: typeNumber,
  pending: typeNumber
}

//traffic-controller

export const deviceUplinkTrafficProperty = {
  label: typeString,
  device_serial: typeString,
  rx_bytes: typeNumber,
  tx_bytes: typeNumber
}

export const deviceDownLinkTrafficProperty = {
  label: typeString,
  device_serial: typeString,
  rx_bytes: typeNumber,
  tx_bytes: typeNumber
}

export const venueUplinkTrafficProperty = {
  label: typeString,
  total_tx_data: typeNumber,
  total_rx_data: typeNumber,
  avg_tx_rate: typeNumber,
  min_tx_rate: typeNumber,
  max_tx_rate: typeNumber,
  avg_rx_rate: typeNumber,
  min_rx_rate: typeNumber,
  max_rx_rate: typeNumber
}

export const networkTrafficProperty = {
  label: typeString,
  rx_bytes: typeNumber,
  tx_bytes: typeNumber
}

export const venueDownLinkTrafficProperty = {
  label: typeString,
  total_tx_data: typeNumber,
  total_rx_data: typeNumber,
  avg_tx_rate: typeNumber,
  min_tx_rate: typeNumber,
  max_tx_rate: typeNumber,
  avg_rx_rate: typeNumber,
  min_rx_rate: typeNumber,
  max_rx_rate: typeNumber
}

export const orgUplinkTrafficProperty = {
  label: typeString,
  rx_bytes: typeNumber,
  tx_bytes: typeNumber
}

export const orgDownLinkTrafficProperty = {
  label: typeString,
  rx_bytes: typeNumber,
  tx_bytes: typeNumber
}

export const userDeviceTrafficProperty = {
  label: typeString,
  rx_bytes: typeNumber,
  tx_bytes: typeNumber
}

//temperature-controller
export const deviceTemperatureProperty = {
  label: typeString,
  avg_temperature: typeNumber,
  min_temperature: typeNumber,
  max_temperature: typeNumber
}

export const venueTemperatureProperty = {
  label: typeString,
  avg_temperature: typeNumber,
  min_temperature: typeNumber,
  max_temperature: typeNumber
}

//userdevice-controller

export const deviceUserdeviceProperty = {
  label: typeString,
  device_serial: typeString,
  device_count: typeNumber,
}

export const venueUserdeviceProperty = {
  label: typeString,
  device_count: typeNumber
}

export const orgUserdeviceProperty = {
  label: typeString,
  device_count: typeNumber
}

export const userDeviceCountProperty = {
  connected: typeNumber,
}

export const venueUserdeviceListProperty = {
  mac: typeString,
  userdevice_status: typeString,
  band: typeString,
  channel: typeString,
  device_serial: typeString,
  ipv6_address: typeString,
  ipv4_address: typeString,
  phy: typeString,
  rssi: typeNumber,
  ssid: typeString,
  vendor: typeString,
  venue_id: typeNumber,
  connected_time: typeNumber,
  infra_id: typeNumber,
  infra_display_name: typeString,
  client_name: typeString,
  last_reported_time: typeString

}

export const orgUserdeviceListProperty = {
  mac: typeString,
  userdevice_status: typeString,
  band: typeString,
  channel: typeString,
  device_serial: typeString,
  ipv6_address: typeString,
  ipv4_address: typeString,
  phy: typeString,
  rssi: typeNumber,
  ssid: typeString,
  vendor: typeString,
  venue_id: typeNumber,
  connected_time: typeNumber,
  infra_id: typeNumber,
  infra_display_name: typeString,
  venue_display_name: typeString,
  client_name: typeString,
  last_reported_time: typeString
}

export const clientTrafficProperty = {
  type : 'array', 
  items: {
    type: 'object',
    properties: {
      label: {type: 'string'},
      rx_bytes: {type: 'number'},
      tx_bytes: {type: 'number'}
    }
  }
}

export const switchesProperty = {
  type : 'array', 
  items: {
    type: 'object',
    properties: {
      infra_id: {type: 'number'},
      name: {type: 'string'},
      port: {type: 'string'},
      vlan: {type: 'array',items: {type: 'number'}}
    }
  }
}

export const clientListProperty = {
  clientMac: typeString,
  userdeviceStatus: typeString,
  band: typeString,
  channel: typeString,
  deviceSerial: typeString,
  ipv6Address: typeString,
  ipv4Address: typeString,
  rssi: typeNumber,
  ssid: typeString,
  vendor: typeString,
  venueId: typeString,
  connectedTime: typeString,
  infraId: typeNumber,
  networkId: typeNumber,
  infraName: typeString,
  venueName: typeString,
  clientName: typeString,
  lastReportedTime: typeString,
  traffic : clientTrafficProperty,
  vlanId: typeNumber,
  clientType: typeString,
  switches: switchesProperty
}

export const userDeviceDetailsProperty = {
  mac: typeString,
  device_serial: typeString,
  ipv4_address: typeString,
  ipv6_address: typeString,
  vendor: typeString,
  ssid: typeString,
  channel: typeString,
  band: typeString,
  rssi: typeNumber,
  connected_time: typeNumber,
  client_name: typeString,
  last_reported_time: typeString
}

export const venueUserdeviceCountProperty = {
  connected_count: typeNumber
}


//venue-controller

export const VenueCountProp = {
  totalVenues: typeNumber,
  onlineVenues: typeNumber,
  offlineVenues: typeNumber,
  inactiveVenues: typeNumber,
  venuesWithAlarm: typeNumber,
  onlineVenuesTrend: typeNumber,
  offlineVenuesTrend: typeNumber,
  inactiveVenuesTrend: typeNumber,
  venuesWithAlarmTrend: typeNumber
}

export const orgAlarmsProperty = {
  label: typeString,
  alarms_count: typeNumber
}

export const orgDashboardProperty = {
    orgId: typeNumber,
    state: typeNumber,
    totalInfra: typeNumber,
    onlineInfra: typeNumber,
    totalVenue: typeNumber,
    onlineVenue: typeNumber,
    ticketStatus: typeBoolean,
    alarmStatus: typeBoolean,
    firmwareStatus: typeBoolean,
    location: typeString,
    liveSites: typeNumber,
    offlineAP: typeNumber,
    offlineSwitch: typeNumber,
    orgName: typeString,
    leafNode: typeBoolean,
    orgTypeId: typeNumber,
    ticketCount: typeNumber,
    notes: typeString
}

//events-controller

export const deviceEventsProperty = {
  label: typeString,
  event_name: typeString,
  reason: typeString,
  impact: typeString,
  description: typeString
}

export const venueEventsProperty = {
  label: typeString,
  event_name: typeString,
  impact: typeString,
  description: typeString
}

export const orgEventsProperty = {
  label: typeString,
  event_name: typeString
}

export const deviceHealthProperty = {
  label: typeString,
  avg_health: typeNumber 
}

export const venueHealthProperty = {
  label: typeString,
  avg_health: typeNumber 
}

export const orgHealthProperty = {
  label: typeString,
  avg_health: typeNumber 
}

export const deviceRebootProperty = {
  label: typeString,
  reboot_count: typeNumber
}

export const venueRebootProperty = {
  label: typeString,
  reboot_count: typeNumber
}

export const orgRebootProperty = {
  label: typeString,
  reboot_count: typeNumber
}

export const deviceTimelineProperty = {
  labelStart: typeString,
  labelEnd: typeString,
}

export const venueTimelineProperty = {
  labelStart: typeString,
  labelEnd: typeString
}

export const deviceMemoryProperty = {
  label: typeString,
  used_memory: typeNumber
}

export const deviceLoadProperty = {
  label: typeString,
  load: typeNumber
}

export const aaaResponseProperty = {
  label: typeString,
  aaa_response_accept: typeNumber,
  aaa_response_reject: typeNumber,
  aaa_response_no_res: typeNumber,
  aaa_rtt_min: typeNumber,
  aaa_rtt_max: typeNumber,
  aaa_rtt_avg: typeNumber
}

export const deviceAlarmsCountProperty = {
  active_alarms: typeNumber
}

export const channelUtilizationProperty = {
  label: typeString,
  channel: {
    type: "array",
    items: {
      type: "number",
    },
  }
}

// export const infraDetailsProperty = {
//   load: typeArray,
//   uptime: typeNumber,
//   ipv4: typeString,
//   radios: typeObject,
//   memory: typeObject,
//   public_ip: typeString
// }

export const infraStatisticsProperty = {
  load: {type: 'array', items: {type: 'integer'}},
  upTime: {type: 'integer'},
  ipv4: {type: 'string'},
  radios: {
    type: 'array',
    items: {
        type: 'object',
        properties: {
            channel: {type: 'integer'},
            channelWidth: {type: 'string'},
            noise: {type: 'integer'},
            txPower: {type: 'integer'},
            band: {type: 'string'},
        }
    }
  },
  totalMemory: {type: 'integer'},
  usedMemory: {type: 'integer'},
  publicIPAddress: {type: 'string'},
  lastConnected: {type: 'string'},
}

export const eventsOrderByProperty: any = {
  name: 'orderBy',
  in: 'query',
  description: 'Sort data by timestamp, impact, event',
  schema: {
    type: 'string',
    default: 'timestamp',
    maxLength: 100,
    enum: ['timestamp','impact','event']
  }
}

export const eventsOrderProperty: any = {
  name: 'order',
  in: 'query',
  description: 'Order in which data will be returned',
  schema: {
    type: 'string',
    default: 'DESC',
    maxLength: 100,
    enum: ['ASC', 'DESC']
  }
}


// Notification

export const notificationCounts = {
  actionable: typeNumber,
  historical: typeNumber,
  totalCount: typeNumber,
  historicalCount: typeNumber,
  critical: typeNumber,
  major: typeNumber,
  minor: typeNumber
}

export const notifcationListDetails = {
  type: typeNumber,
  id: typeString,
  affects: typeString,
  description: typeString,
  impact: typeString,
  created_at: typeString,
  alarm_status: typeString,
  org_id: typeNumber
}

export const VenueNotificationList = {
  actionable: typeNumber,
  historical: typeNumber,
  all: typeNumber,
  critical: typeNumber,
  major: typeNumber,
  minor: typeNumber,
  response: {
    type: "array", items: {
      type: "object", properties: {
        org_id: typeString,
        venue_id: typeString,
        venue_name: typeString,
        alert_type: typeString,
        description: typeString,
        display_name: typeString,
        created_at: typeString,
        updated_at: typeString,
        alert_status: typeString,
        alert_id: typeNumber,
        id: typeNumber,
        affected_entities: { type: "array", items: { type: "object" } },
        alert_impact: typeNumber,
        is_active: typeBoolean,
        venue_hierarchy: { type: "array", items: { type: "object" } },
        alert_code: typeString,
        metadata_payload: typeObject
      }
    }
  }

}

export const infraUptimeProperty = {
  label: typeString,
  avg_uptime: typeNumber
}
export const venueUptimeProperty = {
  label: typeString,
  avg_uptime: typeNumber
}
export const orgUptimeProperty = {
  label: typeString,
  avg_uptime: typeNumber
}

export const notificationOrderByProperty: any = {
  name: 'orderBy',
  in: 'query',
  description: 'Sort data by alert_type, description, created_at, updated_at, alert_impact, organization', 
  schema: {
    type: 'string',
    default: 'created_at',
    maxLength: 100,
    enum: ['alert_type', 'alert_id', 'display_name', 'created_at', 'updated_at', 'alert_impact', 'organization']
  }
}

export const createdDate: any = {
  name: 'created_at',
  in: 'query',
  //type: 'string'
  schema: {
    type: 'string'
  }
}

export const updatedDate: any = {
  name: 'updated_at',
  in: 'query',
  //type: 'string'
  schema: {
    type: 'string'
  }
}

export const timezoneOffset: any = {
  name: 'timeOffset',
  in: 'query',
  //type: 'number'
  schema: {
    type: 'number'
  }
}

export const statusNotificationProperty: any = {
  name: 'status',
  in: 'query',
  description: `alert_status of notification/alarm`,
  schema: {
    default: 'open',
    type: 'string',
    enum: ['open','acknowledge']
  }
}

export const alertTypeFilterNotificationProperty: any = {
  name: 'alertType',
  in: 'query',
  required: false,
  description: 'Type must be comma seperated',
  schema: {type: 'string', maxLength: 100}
}

export const alertIdFilterNotificationProperty: any = {
  name: 'alertId',
  in: 'query',
  required: false,
  description: 'Alert Id must be comma seperated',
  schema: {type: 'string', maxLength: 100}
}

export const affectedEntityTypeFilterProperty: any = {
  name: 'affectedEntityType',
  in: 'query',
  required: false,
  description: 'Affected Entity Type must be comma seperated',
  schema: {type: 'string', maxLength: 100}
}

export const affectedEntityNameFilterProperty: any = {
  name: 'affectedEntityName',
  in: 'query',
  required: false,
  description: 'Affected Entity Name must be comma seperated',
  schema: {type: 'string', maxLength: 100}
}

export const affectedEntityIdFilterProperty: any = {
  name: 'affectedEntityId',
  in: 'query',
  required: false,
  description: 'Affected Entity Id must be comma seperated',
  schema: {type: 'string', maxLength: 100}
}

export const descriptionFilterProperty: any = {
  name: 'description',
  in: 'query',
  required: false,
  description: 'Description',
  schema: {type: 'string', maxLength: 100}
}

export const impactFilterNotificationProperty: any = {
  name: 'alertImpact',
  in: 'query',
  required: false,
  description: 'Impact must be comma seperated int value',
  schema: {type: 'string', maxLength: 100}
}

export const idFilterNotificationProperty: any = {
  name: 'id',
  in: 'query',
  required: false,
  description: 'ID must be comma seperated',
  schema: {type: 'string', maxLength: 100}
}

export const venueIdQueryProperty: any = {
  name: 'venueId',
  in: 'query',
  required: true,
  description: 'Venue IDs seperated by commas',
  schema: {type: 'string', maxLength: 100}
}

export const orgIdQueryProperty: any = {
  name: 'orgId',
  in: 'query',
  required: true,
  description: 'Organization ID',
  schema: {type: 'number'}
}

//

export const orgIdPathProperty: any = {
  name: 'id',
  in: 'path',
  required: true,
  description: 'Organization ID',
  schema: {type: 'number', minimum: 1}
}

export const orgDashboardOrderBy: any = {
  name: 'orderBy',
  in: 'query',
  description: 'Sort data by orgName, totalVenue, totalInfra, location, state, liveSites',
  schema: {
    type: 'string',
    default: 'orgId',
    maxLength: 100,
    enum: ['orgId','orgName','totalVenue','totalInfra', 'location', 'state', 'liveSites']
}}

export const orgDashboardOrder: any = {
  name: 'order',
  in: 'query',
  description: 'Order in which data return',
  schema: {
    type: 'string',
    default: 'ASC',
    maxLength: 100,
    enum: ['ASC', 'DESC']
  }
}

export const orgDashboardViewFilter: any = {
  name: 'filter',
  in: 'query',
  description: 'Select filter from All, Issues, Offline',
  schema: {
    type: 'string',
    default: 'All',
    maxLength: 10,
    enum: ['All', 'Issues', 'Offline']
  }
}

export const orgDashboardViewTypeFilter: any = {
  name: 'viewType',
  in: 'query',
  description: 'Select View Type from Network & Business',
  schema: {type: 'string', enum: ['Network', 'Business', 'Deployment'], default: 'Network'},
}

export const orgTypeIdQueryFilter: any = {
  name : 'orgTypeId',
  in : 'query',
  description: 'orgTypeId must be comma seperated',
  schema: {type: 'string', maxLength: 100}
}

export const locationQueryFilter: any = {
  name : 'location',
  in : 'query',
  description: 'location must be comma seperated',
  schema: {type: 'string', maxLength: 100}
}

export const stateQueryFilter: any = {
  name : 'state',
  in : 'query',
  description: 'state must be comma seperated',
  schema: {type: 'string', maxLength: 100}
}

export const operationsQueryFilter: any = {
  name : 'operations',
  in : 'query',
  description: 'operations must be comma seperated',
  schema: {type: 'string', maxLength: 100}
}

export const venueIdAlertQueryProperty: any = {
  name: 'venueId',
  in: 'query',
  description: 'Venue Id',
  schema: {type: 'string'}
}

export const infraIdAlertQueryProperty: any = {
  name: 'infraId',
  in: 'query',
  description: 'Pass infra ID to fetch infra alarms',
  schema: {type: 'string'}
}

export const orgIdAlertQueryProperty: any = {
  name: 'orgIds',
  in: 'query',
  description: 'Org IDs seperated by comma',
  schema: {type: 'string'}
}

export const alertsColumnProperty: any = {
  name: 'columns',
  in: 'query',
  description: 'Comma seperated list of Columns [Type, Affects, Summary, Venue,  Created, Severity]',
  schema: { type: 'string' }
}

export const venueLoadProperty = {
  label: typeString,
  avg_load: typeNumber,
  min_load: typeNumber,
  max_load: typeNumber
}

export const venueDownlinkTrafficProperty = {
  label: typeString,
  rx_bytes: typeNumber,
  tx_bytes: typeNumber
}

export const vstackMetricsProperty = {
  totalSwitchCount: typeNumber,
  onlineSwitchCount: typeNumber,
  criticalAlarms: typeNumber,
  majorAlarms: typeNumber,
  minorAlarms: typeNumber,
  healthStatus: typeString,
  uptimeReported: typeString,
  firmwareVersion: typeString,
  totalPorts: typeNumber,
  onlinePorts: typeNumber,
  connectedClients: typeNumber
}