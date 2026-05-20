export declare global {

  interface apMetricsHealth {
    "interval": number
  }

  interface apMetricsRealtime {
    "types": string[]
  }

  interface apMetricsStatistics {
    "interval": number
    "types": string[]
  }
  interface apUnit {
    "leds-active": boolean
    "random-password": boolean
    "system-password": string
  }

  interface cloudheader{
    "shasta-org": number
    "shasta-venue": number
    "shasta-infra": number
    "shasta-infra-category": number
  }

  interface apMetrics {
    "health": apMetricsHealth
    "realtime": apMetricsRealtime
    "statistics": apMetricsStatistics
  }

  interface apEthernet{
    enabled: boolean
    "select-ports": string[]
    speed?: number
    duplex?: string
  }

  interface apConfig {
    "uuid": number
    "cloud-header": cloudheader
    "unit": apUnit
    "metrics": apMetrics
    "ethernet": apEthernet
    "interfaces": any
    "radios": any
    "services": any
  }

}
