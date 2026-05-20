export const bandProperty = {
  type: "string",
  enum: ["2G", "5G", "6G"],
};

// export const bandWidthProperty = {
//   type: "integer",
// };

export const integerChannelProperty = {
  type: "integer",
  maximum: 196,
  minimum: 1,
};

export const stringChannelProperty = {
  type: "string",
  enum: ["auto"],
};

export const channelProperty = {
  default: "auto",
  anyOf: [integerChannelProperty, stringChannelProperty],
};

export const channelWidthProperty = {
  default: "auto",
  anyOf: [
    {
      type: "integer",
      enum: [20, 40, 80, 160, 320],
    },
    {
      type: "string",
      enum: ["auto"],
    },
  ],
};

export const channelModeProperty = {
  type: "string",
  enum: ["HT", "VHT", "HE", "EHT"],
};

export const countryProperty = {
  type: "string",
  default: "US",
};

export const txPowerProperty = {
  type: "string",
  enum: ["high", "medium", "low", "auto"],
};

export const orgIdProperty = {
  type: "integer",
};

export const allowDFSProperty = {
  type: "boolean",
  default: false,
};

export const legacyRatesProperty = {
  type: "boolean",
};

export const bssidProperty = {
  type: "boolean",
};

export const maxClientProperty = {
  type: "integer",
  default: 127,
  minimum: 1,
  maximum: 127,
};

// export const mimoProperty = {
//   type:"string",
//   enum: ["1X1","2X2","3X3","4X4","5X5","6X6","7X7","8X8"]
// }

export const rrmScanPeriodProperty = {
  type: "number",
  default: 5000,
  minimum: 1000,
  maximum: 3600000,
};

export const rrmSelectionPeriodProperty = {
  type: "number",
  default: 900,
  minimum: 60,
  maximum: 86400,
};

export const rrmDwellTimeProperty = {
  type: "number",
  default: 25,
  minimum: 5,
  maximum: 200,
};

export const rrmDisallowedChannelsProperty = {
  type: "array",
  items: {
    type: "number",
  },
};

export const ratesProperty = {
  type: "number",
  enum: [12, 24, 36, 48, 54],
};

const dfsIdleProperty = {
  type: "number",
  default: 100,
  minimum: 10,
  maximum: 1000,
};

const vacancyProperty = {
  type: "boolean",
  default: true,
};

const cooloffTimeProperty = {
  type: "number",
  default: 7200,
  minimum: 0,
  maximum: 84600,
};

export const rrmRadioProperty = {
  type: "object",
  additionalProperties: false,
  required: [
    "rrm-selection-period",
    "rrm-scan-period",
    "rrm-dwell-time",
    "disallowed-channels",
    // "rrm-dfs-idle-pps",
    // "rrm-vacancy-prob",
    // "rrm-cooloff-time",
  ],
  properties: {
    "rrm-selection-period": rrmSelectionPeriodProperty,
    "rrm-scan-period": rrmScanPeriodProperty,
    "rrm-dwell-time": rrmDwellTimeProperty,
    "disallowed-channels": rrmDisallowedChannelsProperty,
    "rrm-dfs-idle-pps": dfsIdleProperty,
    "rrm-vacancy-prob": vacancyProperty,
    "rrm-cooloff-time": cooloffTimeProperty,
  },
};

export const radioProperty = {
  type: "object",
  additionalProperties: false,
  required: [
    "enable",
    "band",
    "channel",
    "channel-mode",
    "channel-width",
    "tx-power",
    "maximum-clients",
    "legacy-rates",
    "he",
    "rrm",
  ],
  properties: {
    enable: { type: "boolean", default: true },
    "allow-dfs": allowDFSProperty,
    band: bandProperty,
    channel: channelProperty,
    "channel-mode": channelModeProperty,
    "channel-width": channelWidthProperty,
    "tx-power": txPowerProperty,
    "maximum-clients": maxClientProperty,
    "legacy-rates": legacyRatesProperty,
    "airtime-mode": {type: "integer", default: 0, enum: [0,2]},
    he: {
      type: "object",
      additionalProperties: false,
      required: ["multiple-bssid"],
      properties: {
        "multiple-bssid": bssidProperty,
      },
    },
    rrm: rrmRadioProperty,
    rates: ratesProperty,
  },
};

export const radioPatchProperty = {
  type: "object",
  additionalProperties: false,
  required: [
    "enable",
    "band"
  ],
  properties: {
    enable: { type: "boolean", default: true },
    "allow-dfs": allowDFSProperty,
    band: bandProperty,
    channel: channelProperty,
    "channel-mode": channelModeProperty,
    "channel-width": channelWidthProperty,
    "tx-power": txPowerProperty,
    "maximum-clients": maxClientProperty,
    "legacy-rates": legacyRatesProperty,
    "airtime-mode": {type: "integer", default: 0, enum: [0,2]},
    he: {
      type: "object",
      additionalProperties: false,
      required: ["multiple-bssid"],
      properties: {
        "multiple-bssid": bssidProperty,
      },
    },
    rrm: rrmRadioProperty,
    rates: ratesProperty,
  },
};

export const wifiSteeringModeProperty = {
  type: "string",
  enum: ["local"],
};

export const assocSteeringProperty = {
  type: "boolean",
};

export const autoChannelProperty = {
  type: "boolean",
};

export const requireSNRProperty = {
  type: "integer",
  maximum: -30,
  minimum: -90,
};

export const probeSNRProperty = {
  type: "integer",
  maximum: -30,
  minimum: -90,
};

export const roamSNRProperty = {
  type: "integer",
  maximum: -30,
  minimum: -90,
};

export const loadKickProperty = {
  type: "integer",
  maximum: 100,
  minimum: 0,
};

export const bandWidthDownProperty = {
  type: "integer",
};

export const bandWidthUpProperty = {
  type: "integer",
};

export const selectPortsServiceProperty = {
  type: "array",
  items: {
    type: "string",
    enum: [
      "WAN*",
      "LAN*",
      "WAN1",
      "WAN2",
      "WAN3",
      "WAN4",
      "LAN1",
      "LAN2",
      "LAN3",
      "LAN4",
      "LAN5",
      "LAN6",
      "LAN7",
      "LAN8",
      "LAN9",
      "LAN10",
      "LAN11",
      "LAN12",
    ],
  },
};

export const wifiSteeringProperty = {
  type: "object",
  additionalProperties: false,
  required: [
    "mode",
    "assoc-steering",
    "auto-channel",
    "required-snr",
    "required-probe-snr",
    "required-roam-snr",
    "load-kick-threshold",
  ],
  properties: {
    mode: wifiSteeringModeProperty,
    "assoc-steering": assocSteeringProperty,
    "auto-channel": autoChannelProperty,
    "required-snr": requireSNRProperty,
    "required-probe-snr": probeSNRProperty,
    "required-roam-snr": roamSNRProperty,
    "load-kick-threshold": loadKickProperty,
  },
};

export const dscpProperty = {
  type: "string",
  default: "CS0",
  // enum
};

export const portsProperty = {
  type: "array",
  items: {
    type: "object",
    additionalProperties: false,
    properties: {
      protocol: { type: "string", default: "any" },
      port: { type: "integer", default: "80" },
    },
  },
};

export const dnsProperty = {
  type: "array",
  items: {
    type: "object",
    additionalProperties: false,
    properties: {
      fqdn: { type: "string", default: "telecominfraproject.com" },
    },
  },
};

export const classifyProperty = {
  dscp: dscpProperty,
  ports: portsProperty,
  dns: dnsProperty,
};

export const classifierProperty = {
  type: "array",
  items: {
    additionalProperties: false,
    type: "object",
    properties: classifyProperty,
  },
};

export const packetsProperty = {
  type: "integer",
};

export const bulkDetectionProperty = {
  type: "object",
  additionalProperties: false,
  properties: {
    dscp: dscpProperty,
    "packets-per-second": packetsProperty,
  },
};

export const QOSProperty = {
  type: "object",
  additionalProperties: false,
  properties: {
    classifier: classifierProperty,
    "bulk-detection": bulkDetectionProperty,
    "bandwidth-down": bandWidthDownProperty,
    "bandwidth-up": bandWidthUpProperty,
    "select-ports": selectPortsServiceProperty,
  },
};

export const voiceWeightProperty = {
  type: "integer",
};

export const packetThresoldProperty = {
  type: "integer",
};

export const bulkThresoldProperty = {
  type: "integer",
  minimum: 0,
  maximum: 100,
};

export const priorityThresoldProperty = {
  type: "integer",
  minimum: 0,
  maximum: 100,
};

export const weightNormalProperty = {
  type: "integer",
  minimum: 0,
  maximum: 511,
};

export const weightPriorityProperty = {
  type: "integer",
  minimum: 0,
  maximum: 511,
};

export const weightBulkProperty = {
  type: "integer",
  minimum: 0,
  maximum: 511,
};

export const airtimeProperty = {
  type: "object",
  additionalProperties: false,
  required: [
    "voice-weight",
    "packet-threshold",
    "bulk-threshold",
    "priority-threshold",
    "weight-normal",
    "weight-priority",
    "weight-bulk",
  ],
  properties: {
    "voice-weight": voiceWeightProperty,
    "packet-threshold": packetThresoldProperty,
    "bulk-threshold": bulkThresoldProperty,
    "priority-threshold": priorityThresoldProperty,
    "weight-normal": weightNormalProperty,
    "weight-priority": weightPriorityProperty,
    "weight-bulk": weightBulkProperty,
  },
};

export const neighborReportingProperty = {
  type: "boolean",
  default: true,
};

export const ftmResponderProperty = {
  type: "boolean",
  default: true,
};

export const stationaryAPProperty = {
  type: "boolean",
  default: true,
};

export const rrmBetterPercProperty = {
  type: "number",
  default: 25,
  minimum: 0,
  maximum: 100,
};

export const rrmDisFactorBusyProperty = {
  type: "number",
  default: 0.8,
  minimum: 0,
  maximum: 1,
};

export const rrmDisFactorIdleProperty = {
  type: "number",
  default: 0.99,
  minimum: 0,
  maximum: 1,
};

export const rrmDisBusyCurFactorProperty = {
  type: "number",
  default: 0.5,
  minimum: 0,
  maximum: 1,
};

const enableProperty = {
  type: "boolean",
  default: true,
};

const surveyStateReportProperty = {
  type: "boolean",
  default: true,
};

const neighborStateReportProperty = {
  type: "boolean",
  default: true,
};

const dfsPercProperty = {
  type: "number",
  default: 50,
  minimum: 0,
  maximum: 100,
};

const dfsDisfactorProperty = {
  type: "number",
  default: 0.8,
  minimum: 0,
  maximum: 1,
};

const rssiThreshold = {
  type: "number",
  default: -75,
  maximum: -1,
  minimum: -120,
};

const thresholdDurationSec = {
  type: "number",
  default: 60,
  maximum: 3600,
  minimum: 10,
};

const btmAbridged = {
  type: "boolean",
  default: false,
};

const btmDisassocIminent = {
  type: "boolean",
  default: true,
};

const btmTimer = {
  type: "number",
  default: 0,
  maximum: 10,
  minimum: 0,
};

const legacyIdle = {
  type: "boolean",
  default: true,
};

const legacyKickReason = {
  type: "number",
  default: 5,
  maximum: 24,
  minimum: 1,
};

const steerProp = {
  type: "object",
  additionalProperties: false,
  properties: {
    "rssi-threshold": rssiThreshold,
    "threshold-duration-sec": thresholdDurationSec,
    "btm-abridged": btmAbridged,
    "btm-disassoc-imminent": btmDisassocIminent,
    "btm-disassociation-timer": btmTimer,
    "legacy-kick-on-idle": legacyIdle,
    "legacy-kick-reason": legacyKickReason
  },
};

const stickysteerProp = {
  type: "object",
  additionalProperties: false,
  properties: {
    "rssi-threshold": rssiThreshold,
    "threshold-duration-sec": thresholdDurationSec,
    "btm-abridged": btmAbridged,
    "btm-disassoc-imminent": btmDisassocIminent,
    "btm-disassociation-timer": btmTimer,
    "legacy-kick-on-idle": legacyIdle,
    "legacy-kick-reason": legacyKickReason,
    "adapt-sticky-thresh-enabled": {type: "boolean", default: false},
    "adapt-sticky-thresh-min" : {type: "integer", default: -55},
    "adapt-sticky-thresh-neighs": {type: "integer", default: 3},
    "adapt-sticky-thresh-offset": {type: "integer", default: 15}
  },
};

const intervalMsProp = {
  type: "number",
  default: 2000,
  maximum: 100000,
  minimum: 1000,
};

const maxRetriesProp = {
  type: "number",
  default: 3,
  maximum: 10,
  minimum: 1,
};

const retryGapProp = {
  type: "number",
  default: 10,
  maximum: 30,
  minimum: 5,
};

const btmBackOffProp = {
  type: "number",
  default: 300,
  maximum: 10000,
  minimum: 300,
};

const legacyBackOffProp = {
  type: "number",
  default: 300,
  maximum: 10000,
  minimum: 300,
};

const thresholdPPS = {
  type: "number",
  default: 200,
  maximum: 100000,
  minimum: 1,
};

const steeringProperty = {
  type: "object",
  additionalProperties: false,
  properties: {
    enable: enableProperty,
    "interval-ms": intervalMsProp,
    "btm-max-retries": maxRetriesProp,
    "btm-retry-gap-sec": retryGapProp,
    "btm-failure-backoff-sec": btmBackOffProp,
    "legacy-failure-backoff-sec": legacyBackOffProp,
    "idle-threhsold-pps": thresholdPPS,
    downsteer: steerProp,
    upsteer: steerProp,
    sticky: stickysteerProp,
  },
};

export const rrmServiceProperty = {
  type: "object",
  required: [
    "rrm-better-perc",
    "rrm-dis-factor-idle",
    "rrm-dis-factor-busy",
    "rrm-dis-busy-cur-factor",
    "enable",
    "neighbor-state-report",
    "survey-state-report",
    "rrm-dfs-better-perc",
    "rrm-dfs-dis-factor",
    "steering",
  ],
  additionalProperties: false,
  properties: {
    // "neighbor-reporting":neighborReportingProperty,
    // "ftm-responder": ftmResponderProperty,
    // "stationary-ap": stationaryAPProperty,
    enable: enableProperty,
    "rrm-better-perc": rrmBetterPercProperty,
    "rrm-dis-factor-idle": rrmDisFactorIdleProperty,
    "rrm-dis-factor-busy": rrmDisFactorBusyProperty,
    "rrm-dis-busy-cur-factor": rrmDisBusyCurFactorProperty,
    "survey-state-report": surveyStateReportProperty,
    "neighbor-state-report": neighborStateReportProperty,
    "rrm-dfs-better-perc": dfsPercProperty,
    "rrm-dfs-dis-factor": dfsDisfactorProperty,
    steering: steeringProperty,
  },
};

export const rrmServicePatchProperty = {
  type: "object",
  additionalProperties: false,
  properties: {
    enable: enableProperty,
    "rrm-better-perc": rrmBetterPercProperty,
    "rrm-dis-factor-idle": rrmDisFactorIdleProperty,
    "rrm-dis-factor-busy": rrmDisFactorBusyProperty,
    "rrm-dis-busy-cur-factor": rrmDisBusyCurFactorProperty,
    "survey-state-report": surveyStateReportProperty,
    "neighbor-state-report": neighborStateReportProperty,
    "rrm-dfs-better-perc": dfsPercProperty,
    "rrm-dfs-dis-factor": dfsDisfactorProperty,
    steering: steeringProperty,
  },
};

export const servicesProperty = {
  type: "object",
  required: ["rrm"],
  additionalProperties: false,
  properties: {
    //"wifi-steering": wifiSteeringProperty,
    //"quality-of-service": QOSProperty,
    //"airtime-fairness": airtimeProperty,
    rrm: rrmServiceProperty,
  },
};

export const servicesPatchProperty = {
  type: "object",
  additionalProperties: false,
  properties: {
    rrm: rrmServicePatchProperty,
  },
};

export const radiosProperty = {
  type: "array",
  minItems: 1,
  items: radioProperty,
  uniqueItems: true,
};

export const radiosPatchProperty = {
  type: "array",
  minItems: 1,
  items: radioPatchProperty,
  uniqueItems: true,
}

export const rfProfileConfigProperty = {
  type: "object",
  additionalProperties: false,
  required: ["radios"],
  properties: {
    radios: radiosProperty,
    services: servicesProperty,
  },
};

export const rfProfilePatchProperty = {
  type: "object",
  additionalProperties: false,
  properties: {
    radios: radiosPatchProperty,
    services: servicesPatchProperty,
  },
};

export const applyToOrgProperty = {
  type: "boolean",
};

export const infrastructuresProperty = {
  type: "array",
  items: {
    type: "integer",
    minimum: 1,
  },
};

export const venuesProperty = {
  type: "array",
  items: {
    type: "integer",
    minimum: 1,
  },
};

export const notValidProperty = {
  type: "array",
  items: {
    type: "integer",
    minimum: 1,
  },
};
