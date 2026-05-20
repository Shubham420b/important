package shasta.telemetry.datapipeline
package configManager

import org.apache.spark.sql.types._

object Schemas {
  val OPENSEARCH_STATE_SCHEMA: StructType = StructType(
    Array(
      StructField("traffic_bytes_download", IntegerType),
      StructField("traffic_bytes_upload", IntegerType),
      StructField("ue_count", IntegerType)
    )
  )

  val OPENSEARCH_CONNECTION_SCHEMA: StructType = StructType(
    Array(
      StructField("online_infra", IntegerType),
      StructField("offline_infra", IntegerType)
    )
  )

  val MAC_FORWARDING_TABLE_SCHEMA: MapType = MapType(StringType, ArrayType(StringType))

  val JOB_EXECUTION_RECORD_SCHEMA: StructType = StructType(
    Array(
      StructField("execution_started_at", StringType),
      StructField("execution_completed_at", StringType),
      StructField("job_id", StringType)
    )
  )
  val MAC_VENDOR_SCHEMA: StructType = StructType(Seq(
    StructField("mac_prefix", StringType, nullable = false),
    StructField("vendor", StringType, nullable = false)
  ))

  val KAFKA_RAW_SCHEMA: StructType = StructType(
    Array(
      StructField("payload", StringType),
      StructField("system", StringType)
    )
  )

  val CONNECTION_DISCONNECTION_SCHEMA: StructType = StructType(
    Array(
      StructField("cloud-header", StructType(
        Array(
          StructField("shasta-org", StringType),
          StructField("shasta-venue", StringType),
          StructField("shasta-infra", StringType),
          StructField("shasta-infra-category", StringType)
        )
      )),
      StructField("disconnection", StructType(
        Array(
          StructField("serialNumber", StringType),
          StructField("timestamp", StringType)
        )
      ))
    )
  )

  val CONNECTION_CLOUD_DISCONNECTION_SCHEMA: StructType = StructType(
    Array(
      StructField("cloud-header", StructType(
        Array(
          StructField("shasta-org", StringType),
          StructField("shasta-venue", StringType),
          StructField("shasta-infra", StringType),
          StructField("shasta-infra-category", StringType)
        )
      )),
      StructField("cloud_disconnection", StructType(
        Array(
          StructField("serialNumber", StringType),
          StructField("timestamp", StringType)
        )
      ))
    )
  )

  val CONNECTION_PING_SCHEMA: StructType = StructType(
    Array(
      StructField("cloud-header", StructType(
        Array(
          StructField("shasta-org", StringType),
          StructField("shasta-venue", StringType),
          StructField("shasta-infra", StringType),
          StructField("shasta-infra-category", StringType)
        )
      )),
      StructField("ping", StructType(
        Array(
          StructField("serialNumber", StringType),
          StructField("timestamp", StringType)
        )
      ))
    )
  )

  val CONNECTION_CAPABILITIES_SCHEMA: StructType = StructType(
    Array(
      StructField("cloud-header", StructType(
        Array(
          StructField("shasta-org", StringType),
          StructField("shasta-venue", StringType),
          StructField("shasta-infra", StringType),
          StructField("shasta-infra-category", StringType)
        )
      )),
      StructField("capabilities", StructType(
        Array(
          StructField("compatible", StringType),
          StructField("model", StringType)
        )
      )),
      StructField("serial", StringType),
      StructField("timestamp", StringType)
    )
  )

  val STATE_SCHEMA_FOR_UE: StructType = StructType(
    Array(
      StructField("system", StringType),
      StructField("payload", StructType(
        Array(
          StructField("serial", StringType),
          StructField("uuid", StringType),
          StructField("cloud-header", StructType(
            Array(
              StructField("shasta-org", IntegerType),
              StructField("shasta-venue", IntegerType),
              StructField("shasta-infra", IntegerType),
              StructField("shasta-infra-category", IntegerType)
            )
          )),
          StructField("state", StructType(
            Array(
              StructField("interfaces", ArrayType(StructType(
                Array(
                  //                  StructField("clients", ArrayType(StringType)),
                  StructField("clients", ArrayType(StructType(
                    Array(
                      StructField("ipv4_addresses", ArrayType(StringType)),
                      StructField("ipv6_addresses", ArrayType(StringType)),
                      StructField("ports", ArrayType(StringType)),
                      StructField("mac", StringType)
                    )
                  ))),
                  StructField("counters", StringType),
                  StructField("dns_servers", ArrayType(StringType)),
                  StructField("ipv4", StringType),
                  StructField("location", StringType),
                  StructField("name", StringType),
                  StructField("ssids", ArrayType(StructType(
                    Array(
                      StructField("associations", ArrayType(StructType(
                        Array(
                          StructField("ack_signal", LongType),
                          StructField("ack_signal_avg", LongType),
                          StructField("connected", LongType),
                          StructField("ipaddr_v4", StringType),
                          StructField("rssi", IntegerType),
                          StructField("station", StringType),
                          StructField("rx_bytes", LongType),
                          StructField("rx_duration", LongType),
                          StructField("rx_packets", LongType),
                          StructField("rx_rate", StructType(
                            Array(
                              StructField("bitrate", LongType),
                              StructField("chwidth", LongType)
                            )
                          )),
                          StructField("tx_bytes", LongType),
                          StructField("tx_duration", LongType),
                          StructField("tx_failed", LongType),
                          StructField("tx_packets", LongType),
                          StructField("tx_retries", LongType),
                          StructField("tx_rate", StructType(
                            Array(
                              StructField("bitrate", LongType),
                              StructField("chwidth", LongType)
                            )
                          ))
                        )
                      )
                      )),
                      StructField("band", StringType),
                      StructField("bssid", StringType),
                      StructField("counters", StructType(
                        Array(
                          StructField("collisions", IntegerType),
                          StructField("multicast", IntegerType),
                          StructField("rx_bytes", LongType),
                          StructField("rx_dropped", LongType),
                          StructField("rx_errors", LongType),
                          StructField("rx_packets", LongType),
                          StructField("tx_bytes", LongType),
                          StructField("tx_dropped", LongType),
                          StructField("tx_errors", LongType),
                          StructField("tx_packets", LongType)
                        )
                      )),
                      StructField("phy", StringType),
                      StructField("ssid", StringType),
                    )))),
                  StructField("uptime", StringType),
                )
              ),
              )),
              StructField("mac-forwarding-table",
                MapType(
                  StringType,StringType
                )
              ),
              StructField("link-state", StringType),
              StructField("lldp-peers", StringType),
              StructField("radios", ArrayType(StructType(
                Array(
                  StructField("band", StringType),
                  StructField("channel", StringType),
                  StructField("channel_width", StringType),
                  StructField("channels", StringType),
                  StructField("frequency", StringType),
                  StructField("phy", StringType),
                  StructField("temperature", StringType),
                  StructField("tx_power", StringType)
                )
              ))),
              StructField("unit", StringType)
            )
          ))
        )
      ))
    )
  )

  val STATE_SCHEMA: StructType = StructType(
    Array(
      StructField("system", StringType),
      StructField("payload", StructType(
        Array(
          StructField("cloud-header", StructType(
            Array(
              StructField("shasta-org", IntegerType),
              StructField("shasta-venue", IntegerType),
              StructField("shasta-infra", IntegerType),
              StructField("shasta-infra-category", IntegerType)
            )
          )),
          StructField("serial", StringType),
          StructField("state", StructType(
            Array(
              StructField("interfaces", ArrayType(StructType(
                Array(
                  StructField("clients", ArrayType(StructType(
                    Array(
//                      StructField("ipv4_addresses", ArrayType(StringType)),
//                      StructField("ipv6_addresses", ArrayType(StringType)),
                      StructField("ports", ArrayType(StringType)),
//                      StructField("last_seen", IntegerType),
                      StructField("mac", StringType),
                    )
                  ))),
                  StructField("delta_counters", StructType(
                    Array(
                      StructField("rx_bytes", LongType),
                      StructField("rx_packets", LongType),
                      StructField("tx_bytes", LongType),
                      StructField("tx_packets", LongType)
                    )
                  )),
                  StructField("counters", StructType(
                    Array(
                      StructField("rx_bytes", LongType),
                      StructField("rx_packets", LongType),
                      StructField("tx_bytes", LongType),
                      StructField("tx_packets", LongType)
                    )
                  )),
                  StructField("name", StringType),
                  StructField("ssids", ArrayType(StructType(
                    Array(
                      StructField("associations", ArrayType(StructType(
                        Array(
                          StructField("tx_duration", IntegerType),
                          StructField("rx_duration", IntegerType),
                          StructField("ack_signal", IntegerType),
                          StructField("ack_signal_avg", IntegerType),
                          StructField("bssid", StringType),
                          StructField("connected", IntegerType),
                          StructField("delta_counters", StructType(
                            Array(
                              StructField("rx_bytes", LongType),
                              StructField("rx_packets", LongType),
                              StructField("tx_bytes", LongType),
                              StructField("tx_packets", LongType),
                              StructField("tx_failed", LongType),
                              StructField("tx_retries", LongType),
                            )
                          )),
                          StructField("rssi", IntegerType),
                          StructField("rx_rate", StructType(
                            Array(
                              StructField("bitrate", IntegerType),
                              StructField("chwidth", IntegerType)

                            )
                          )),
                          StructField("station", StringType),
                          StructField("tx_rate", StructType(
                            Array(
                              StructField("bitrate", IntegerType),
                              StructField("chwidth", IntegerType)
                            )
                          ))
                        )
                      ))),
                      StructField("band", StringType),
                      StructField("cloud-id", StringType),
                      StructField("delta_counters", StructType(
                        Array(
                          StructField("collisions", IntegerType),
                          StructField("multicast", IntegerType),
                          StructField("rx_bytes", LongType),
                          StructField("rx_dropped", LongType),
                          StructField("rx_errors", LongType),
                          StructField("rx_packets", LongType),
                          StructField("tx_bytes", LongType),
                          StructField("tx_dropped", LongType),
                          StructField("tx_errors", LongType),
                          StructField("tx_packets", LongType),
                          StructField("tx_failed", LongType),
                          StructField("tx_retries",LongType)
                        )
                      )),
                      StructField("ssid", StringType),
                      StructField("bssid", StringType),
                      StructField("mode", StringType)
                    )))),
                  StructField("uptime", StringType),
                )
              ),
              )),
              StructField("link-state", StructType(
                Array(
//                  StructField("downstream", StringType),
                  StructField("upstream", StructType(
                    Array(
                      StructField("WAN", StructType(
                        Array(
                          StructField("delta_counters", StructType(
                            Array(
                              StructField("rx_bytes", LongType),
                              StructField("rx_errors", LongType),
                              StructField("rx_packets", LongType),
                              StructField("tx_bytes", LongType),
                              StructField("tx_errors", LongType),
                              StructField("tx_packets", LongType)
                            )
                          ))
                        )
                      ))
                    )
                  ))
                )
              )),
              StructField("lldp-peers", StringType),
              StructField("mac-forwarding-table",
                MapType(
                  StringType,StringType
                )
              ),
              StructField("mac-address-list",
                MapType(
                  StringType,StringType
                )
              ),
              StructField("radios", ArrayType(StructType(
                Array(
                  StructField("band", ArrayType(StringType)),
                  StructField("channel", IntegerType),
                  StructField("channel_width", IntegerType),
                  StructField("channels", ArrayType(IntegerType)),
                  StructField("frequency", ArrayType(IntegerType)),
//                  StructField("phy", StringType),
                  StructField("neighbors", MapType(StringType, ArrayType(StructType(
                    Array(
                      StructField("bssid", StringType),
                      StructField("channel", IntegerType),
                      StructField("in_network", BooleanType),
                      StructField("last_seen_secs_ago", IntegerType),
                      StructField("rssi", IntegerType)
                    )
                  )))),
                  StructField("survey", ArrayType(StructType(
                    Array(
                      StructField("active_ms", FloatType),
                      StructField("busy_ms", FloatType),
                      StructField("busy_pct", FloatType),
                      StructField("busy_self_ms", FloatType),
                      StructField("busy_rx_ms", FloatType),
                      StructField("busy_tx_ms", FloatType),
                      StructField("channel", IntegerType),
                      StructField("on-chan", BooleanType),
                      StructField("on_chan", BooleanType),
                      StructField("noise_floor", FloatType),
                      StructField("rrm_airtime_pct", FloatType),
                      StructField("busy_transmit_pct", FloatType),
                      StructField("last_on_chan_secs_ago", LongType)
                    )
                  ))),
                  StructField("temperature", FloatType),
                  StructField("tx_power", FloatType)
                )
              ))),
              StructField("unit", StructType(
                Array(
                  StructField("boottime", IntegerType),
                  StructField("cpu_load", ArrayType(FloatType)),
                  StructField("load", ArrayType(FloatType)),
                  StructField("localtime", StringType),
                  StructField("memory", StructType(
                    Array(
                      StructField("buffered", LongType),
                      StructField("cached", LongType),
                      StructField("free", LongType),
                      StructField("total", LongType)
                    )
                  )),
                  StructField("temperature", ArrayType(IntegerType)),
                  StructField("uptime", LongType)
                )
              )
              )
            )
          ))
        )
      ))
    )
  )

  val STATE_SCHEMA_CGW: StructType = StructType(
    Array(
      StructField("type", StringType),
      StructField("event_type", StringType),
      StructField("cloud-header", StringType),
      StructField("timestamp", StringType),
      StructField("payload", StringType)
    )
  )

  val CLOUD_HEADER_SCHEMA_CGW = StructType(
    Array(
      StructField("shasta-org", IntegerType),
      StructField("shasta-venue", IntegerType),
      StructField("shasta-infra", IntegerType),
      StructField("shasta-infra-category", IntegerType)
    )
  )
  val STATE_PAYLOAD_SCHEMA_CGW = StructType(
    Array(
      StructField("method", StringType),
      StructField("params", StringType)
    )
  )

  val STATE_PAYLOAD_PARAMS_SCHEMA_CGW = StructType(
    Array(
      StructField("serial", StringType),
      StructField("state", StructType(
        Array(
          StructField("interfaces", ArrayType(StructType(
            Array(
              StructField("clients", ArrayType(StructType(
                Array(
                  StructField("ports", ArrayType(StringType)),
                  StructField("mac", StringType),
                )
              ))),
              StructField("delta_counters", StructType(
                Array(
                  StructField("rx_bytes", LongType),
                  StructField("rx_packets", LongType),
                  StructField("tx_bytes", LongType),
                  StructField("tx_packets", LongType)
                )
              )),
              StructField("counters", StructType(
                Array(
                  StructField("rx_bytes", LongType),
                  StructField("rx_packets", LongType),
                  StructField("tx_bytes", LongType),
                  StructField("tx_packets", LongType)
                )
              )),
              StructField("name", StringType),
              StructField("ssids", ArrayType(StructType(
                Array(
                  StructField("associations", ArrayType(StructType(
                    Array(
                      StructField("tx_duration", IntegerType),
                      StructField("rx_duration", IntegerType),
                      StructField("ack_signal", IntegerType),
                      StructField("ack_signal_avg", IntegerType),
                      StructField("bssid", StringType),
                      StructField("connected", IntegerType),
                      StructField("delta_counters", StructType(
                        Array(
                          StructField("rx_bytes", LongType),
                          StructField("rx_packets", LongType),
                          StructField("tx_bytes", LongType),
                          StructField("tx_packets", LongType),
                          StructField("tx_failed", LongType),
                          StructField("tx_retries", LongType),
                        )
                      )),
                      StructField("rssi", IntegerType),
                      StructField("rx_rate", StructType(
                        Array(
                          StructField("bitrate", IntegerType),
                          StructField("chwidth", IntegerType)

                        )
                      )),
                      StructField("station", StringType),
                      StructField("tx_rate", StructType(
                        Array(
                          StructField("bitrate", IntegerType),
                          StructField("chwidth", IntegerType)
                        )
                      ))
                    )
                  ))),
                  StructField("band", StringType),
                  StructField("cloud-id", StringType),
                  StructField("delta_counters", StructType(
                    Array(
                      StructField("collisions", IntegerType),
                      StructField("multicast", IntegerType),
                      StructField("rx_bytes", LongType),
                      StructField("rx_dropped", LongType),
                      StructField("rx_errors", LongType),
                      StructField("rx_packets", LongType),
                      StructField("tx_bytes", LongType),
                      StructField("tx_dropped", LongType),
                      StructField("tx_errors", LongType),
                      StructField("tx_packets", LongType),
                      StructField("tx_failed", LongType),
                      StructField("tx_retries",LongType)
                    )
                  )),
                  StructField("ssid", StringType),
                  StructField("bssid", StringType),
                  StructField("mode", StringType)
                )))),
              StructField("uptime", StringType),
            )
          ),
          )),
          StructField("link-state", StructType(
            Array(
              //                  StructField("downstream", StringType),
              StructField("upstream", StructType(
                Array(
                  StructField("WAN", StructType(
                    Array(
                      StructField("delta_counters", StructType(
                        Array(
                          StructField("rx_bytes", LongType),
                          StructField("rx_errors", LongType),
                          StructField("rx_packets", LongType),
                          StructField("tx_bytes", LongType),
                          StructField("tx_errors", LongType),
                          StructField("tx_packets", LongType)
                        )
                      ))
                    )
                  ))
                )
              ))
            )
          )),
          StructField("lldp-peers", StringType),
          StructField("mac-forwarding-table",
            MapType(
              StringType,StringType
            )
          ),
          StructField("mac-address-list",
            MapType(
              StringType,StringType
            )
          ),
          StructField("radios", ArrayType(StructType(
            Array(
              StructField("band", ArrayType(StringType)),
              StructField("channel", IntegerType),
              StructField("channel_width", IntegerType),
              StructField("channels", ArrayType(IntegerType)),
              StructField("frequency", ArrayType(IntegerType)),
              //                  StructField("phy", StringType),
              StructField("neighbors", MapType(StringType, ArrayType(StructType(
                Array(
                  StructField("bssid", StringType),
                  StructField("channel", IntegerType),
                  StructField("in_network", BooleanType),
                  StructField("last_seen_secs_ago", IntegerType),
                  StructField("rssi", IntegerType)
                )
              )))),
              StructField("survey", ArrayType(StructType(
                Array(
                  StructField("active_ms", FloatType),
                  StructField("busy_ms", FloatType),
                  StructField("busy_pct", FloatType),
                  StructField("busy_self_ms", FloatType),
                  StructField("busy_rx_ms", FloatType),
                  StructField("busy_tx_ms", FloatType),
                  StructField("channel", IntegerType),
                  StructField("on-chan", BooleanType),
                  StructField("on_chan", BooleanType),
                  StructField("noise_floor", FloatType),
                  StructField("rrm_airtime_pct", FloatType),
                  StructField("busy_transmit_pct", FloatType),
                  StructField("last_on_chan_secs_ago", LongType)
                )
              ))),
              StructField("temperature", FloatType),
              StructField("tx_power", FloatType)
            )
          ))),
          StructField("unit", StructType(
            Array(
              StructField("boottime", IntegerType),
              StructField("cpu_load", ArrayType(FloatType)),
              StructField("load", ArrayType(FloatType)),
              StructField("localtime", StringType),
              StructField("memory", StructType(
                Array(
                  StructField("buffered", LongType),
                  StructField("cached", LongType),
                  StructField("free", LongType),
                  StructField("total", LongType)
                )
              )),
              StructField("temperature", ArrayType(IntegerType)),
              StructField("uptime", LongType)
            )
          )
          )
        )
      ))
    )
  )



  val STATE_SCHEMA_CGW1: StructType = StructType(
    Array(
      StructField("type", StringType),
      StructField("event_type", StringType),
      StructField("cloud-header", StructType(
        Array(
          StructField("shasta-org", IntegerType),
          StructField("shasta-venue", IntegerType),
          StructField("shasta-infra", IntegerType),
          StructField("shasta-infra-category", IntegerType)
        )
      )),
      StructField("timestamp", StringType),
      StructField("payload", StructType(
        Array(
          StructField("params", StructType(
            Array(
              StructField("serial", StringType),
              StructField("state", StructType(
                Array(
                  StructField("interfaces", ArrayType(StructType(
                    Array(
                  StructField("clients", ArrayType(StructType(
                    Array(
                      StructField("ports", ArrayType(StringType)),
                      StructField("mac", StringType),
                    )
                  ))),
                  StructField("delta_counters", StructType(
                    Array(
                      StructField("rx_bytes", LongType),
                      StructField("rx_packets", LongType),
                      StructField("tx_bytes", LongType),
                      StructField("tx_packets", LongType)
                    )
                  )),
                  StructField("counters", StructType(
                    Array(
                      StructField("rx_bytes", LongType),
                      StructField("rx_packets", LongType),
                      StructField("tx_bytes", LongType),
                      StructField("tx_packets", LongType)
                    )
                  )),
                  StructField("name", StringType),
                  StructField("ssids", ArrayType(StructType(
                    Array(
                      StructField("associations", ArrayType(StructType(
                        Array(
                          StructField("tx_duration", IntegerType),
                          StructField("rx_duration", IntegerType),
                          StructField("ack_signal", IntegerType),
                          StructField("ack_signal_avg", IntegerType),
                          StructField("bssid", StringType),
                          StructField("connected", IntegerType),
                          StructField("delta_counters", StructType(
                            Array(
                              StructField("rx_bytes", LongType),
                              StructField("rx_packets", LongType),
                              StructField("tx_bytes", LongType),
                              StructField("tx_packets", LongType),
                              StructField("tx_failed", LongType),
                              StructField("tx_retries", LongType),
                            )
                          )),
                          StructField("rssi", IntegerType),
                          StructField("rx_rate", StructType(
                            Array(
                              StructField("bitrate", IntegerType),
                              StructField("chwidth", IntegerType)

                            )
                          )),
                          StructField("station", StringType),
                          StructField("tx_rate", StructType(
                            Array(
                              StructField("bitrate", IntegerType),
                              StructField("chwidth", IntegerType)
                            )
                          ))
                        )
                      ))),
                      StructField("band", StringType),
                      StructField("cloud-id", StringType),
                      StructField("delta_counters", StructType(
                        Array(
                          StructField("collisions", IntegerType),
                          StructField("multicast", IntegerType),
                          StructField("rx_bytes", LongType),
                          StructField("rx_dropped", LongType),
                          StructField("rx_errors", LongType),
                          StructField("rx_packets", LongType),
                          StructField("tx_bytes", LongType),
                          StructField("tx_dropped", LongType),
                          StructField("tx_errors", LongType),
                          StructField("tx_packets", LongType),
                          StructField("tx_failed", LongType),
                          StructField("tx_retries",LongType)
                        )
                      )),
                      StructField("ssid", StringType),
                      StructField("bssid", StringType),
                      StructField("mode", StringType)
                    )))),
                  StructField("uptime", StringType),
                )
              ),
              )),
              StructField("link-state", StructType(
                Array(
                  //                  StructField("downstream", StringType),
                  StructField("upstream", StructType(
                    Array(
                      StructField("WAN", StructType(
                        Array(
                          StructField("delta_counters", StructType(
                            Array(
                              StructField("rx_bytes", LongType),
                              StructField("rx_errors", LongType),
                              StructField("rx_packets", LongType),
                              StructField("tx_bytes", LongType),
                              StructField("tx_errors", LongType),
                              StructField("tx_packets", LongType)
                            )
                          ))
                        )
                      ))
                    )
                  ))
                )
              )),
              StructField("lldp-peers", StringType),
              StructField("mac-forwarding-table",
                MapType(
                  StringType,StringType
                )
              ),
              StructField("mac-address-list",
                MapType(
                  StringType,StringType
                )
              ),
              StructField("radios", ArrayType(StructType(
                Array(
                  StructField("band", ArrayType(StringType)),
                  StructField("channel", IntegerType),
                  StructField("channel_width", IntegerType),
                  StructField("channels", ArrayType(IntegerType)),
                  StructField("frequency", ArrayType(IntegerType)),
                  //                  StructField("phy", StringType),
                  StructField("neighbors", MapType(StringType, ArrayType(StructType(
                    Array(
                      StructField("bssid", StringType),
                      StructField("channel", IntegerType),
                      StructField("in_network", BooleanType),
                      StructField("last_seen_secs_ago", IntegerType),
                      StructField("rssi", IntegerType)
                    )
                  )))),
                  StructField("survey", ArrayType(StructType(
                    Array(
                      StructField("active_ms", FloatType),
                      StructField("busy_ms", FloatType),
                      StructField("busy_pct", FloatType),
                      StructField("busy_self_ms", FloatType),
                      StructField("busy_rx_ms", FloatType),
                      StructField("busy_tx_ms", FloatType),
                      StructField("channel", IntegerType),
                      StructField("on-chan", BooleanType),
                      StructField("on_chan", BooleanType),
                      StructField("noise_floor", FloatType),
                      StructField("rrm_airtime_pct", FloatType),
                      StructField("busy_transmit_pct", FloatType),
                      StructField("last_on_chan_secs_ago", LongType)
                    )
                  ))),
                  StructField("temperature", FloatType),
                  StructField("tx_power", FloatType)
                )
              ))),
              StructField("unit", StructType(
                Array(
                  StructField("boottime", IntegerType),
                  StructField("cpu_load", ArrayType(FloatType)),
                  StructField("load", ArrayType(FloatType)),
                  StructField("localtime", StringType),
                  StructField("memory", StructType(
                    Array(
                      StructField("buffered", LongType),
                      StructField("cached", LongType),
                      StructField("free", LongType),
                      StructField("total", LongType)
                    )
                  )),
                  StructField("temperature", ArrayType(IntegerType)),
                  StructField("uptime", LongType)
                )
              )
              )
            )
          ))
        )))
        )
      ))
    )
  )


  val UNIT_SCHEMA: StructType = StructType(
    Array(
      StructField("boottime", IntegerType),
      StructField("cpu_load", ArrayType(FloatType)),
      StructField("load", ArrayType(FloatType)),
      StructField("localtime", StringType),
      StructField("memory", StructType(
        Array(
          StructField("buffered", IntegerType),
          StructField("cached", IntegerType),
          StructField("free", IntegerType),
          StructField("total", IntegerType)
        )
      )),
      StructField("temperature", ArrayType(IntegerType)),
      StructField("uptime", IntegerType)
    )
  )


  val DEVICE_EVENT_QUEUE_SCHEMA: StructType = StructType(
    Array(
      StructField("system", StringType),
      StructField("payload", StructType(
        Array(
          StructField("payload", StringType),
          StructField("serial", StringType),
          StructField("timestamp", StringType),
          StructField("type", StringType)
        )
      ))
    )
  )

  val CLOUD_EVENT_QUEUE_SCHEMA: StructType = StructType(
    Array(
      StructField("id", StringType),
      StructField("message", StructType(
        Array(
          StructField("category", StringType),
          StructField("data", StructType(
            Array(
              StructField("system", StringType),
              StructField("payload", StructType(
                Array(
                  StructField("payload", StringType),
                  StructField("serial", StringType),
                  StructField("timestamp", StringType),
                  StructField("type", IntegerType),
                  StructField("configuration", StringType),
                  StructField("orgs", StringType)
                )
              ))
            )
          ))
        )
      ))
    )
  )

  val STATE_SCHEMA_FOR_AP: StructType = StructType(
    Array(
      StructField("system", StringType),
      StructField("payload", StructType(
        Array(
          StructField("serial", StringType),
          StructField("cloud-header", StructType(
            Array(
              StructField("shasta-org", IntegerType),
              StructField("shasta-venue", IntegerType),
              StructField("shasta-infra", IntegerType),
              StructField("shasta-infra-category", IntegerType)
            )
          )),
          StructField("state", StructType(
            Array(
              StructField("interfaces", ArrayType(StructType(
                Array(
                  StructField("name", StringType),
                  StructField("vlan_id", IntegerType),
                  StructField("clients", ArrayType(StructType(
                    Array(
                      StructField("ipv4_addresses", ArrayType(StringType)),
                      StructField("ipv6_addresses", ArrayType(StringType)),
                      StructField("ports", ArrayType(StringType)),
                      StructField("mac", StringType),
                      StructField("vlan_id", IntegerType)
                    )
                  ))),
                  StructField("ssids", ArrayType(StructType(
                    Array(
                      StructField("associations", ArrayType(StructType(
                        Array(
                          StructField("aaa_radius_attributes", ArrayType(
                            StructType(Seq(
                              StructField("attr", IntegerType),
                              StructField("desc", StringType),
                              StructField("val", StringType)
                            ))
                          )),
                          StructField("connected", LongType),
                          StructField("ipaddr_v4", StringType),
                          StructField("dynamic_vlan",IntegerType),
                          StructField("rssi", IntegerType),
                          StructField("station", StringType),
                          StructField("rx_rate", StructType(
                            Array(
                              StructField("bitrate", LongType),
                              StructField("chwidth", LongType)
                            )
                          )),
                          StructField("tx_rate", StructType(
                            Array(
                              StructField("bitrate", LongType),
                              StructField("chwidth", LongType)
                            )
                          )),
                          StructField("delta_counters", StructType(
                            Array(
                              StructField("rx_bytes", LongType),
                              StructField("rx_packets", LongType),
                              StructField("tx_bytes", LongType),
                              StructField("tx_packets", LongType)
                            )
                          )),
                          StructField("authserver", StringType),
                          StructField("authport", IntegerType),
                          StructField("aaa_username", StringType),
                          StructField("aaa_replymsg", StringType),
                          StructField("roundtrip", IntegerType)
                        )
                      )
                      )),
                      StructField("band", StringType),
                      StructField("cloud-id", StringType),
                      StructField("phy", StringType),
                      StructField("ssid", StringType),
                    )))),
                )
              ),
              )),
              StructField("mac-forwarding-table",
                MapType(
                  StringType,StringType
                )
              ),
              StructField("radios", ArrayType(StructType(
                Array(
                  StructField("band", ArrayType(StringType)),
                  StructField("channel", StringType),
                  StructField("channel_width", IntegerType),
                  StructField("phy", StringType),
                )
              ))),
              StructField("unit", StructType(
                Array(
                  StructField("fw_version", StringType),
                  StructField("localtime", LongType)
                )
              )
              )
            )
          ))
        )
      ))
    )
  )



  val STATE_SCHEMA_FOR_AP_CGW: StructType = StructType(
        Array(
          StructField("serial", StringType),
          StructField("state", StructType(
            Array(
              StructField("interfaces", ArrayType(StructType(
                Array(
                  StructField("name", StringType),
                  StructField("vlan_id", IntegerType),
                  StructField("clients", ArrayType(StructType(
                    Array(
                      StructField("ipv4_addresses", ArrayType(StringType)),
                      StructField("ipv6_addresses", ArrayType(StringType)),
                      StructField("ports", ArrayType(StringType)),
                      StructField("mac", StringType),
                      StructField("vlan_id", IntegerType)
                    )
                  ))),
                  StructField("ssids", ArrayType(StructType(
                    Array(
                      StructField("associations", ArrayType(StructType(
                        Array(
                          StructField("aaa_radius_attributes", ArrayType(
                            StructType(Seq(
                              StructField("attr", IntegerType),
                              StructField("desc", StringType),
                              StructField("val", StringType)
                            ))
                          )),
                          StructField("connected", LongType),
                          StructField("ipaddr_v4", StringType),
                          StructField("dynamic_vlan",IntegerType),
                          StructField("rssi", IntegerType),
                          StructField("station", StringType),
                          StructField("rx_rate", StructType(
                            Array(
                              StructField("bitrate", LongType),
                              StructField("chwidth", LongType)
                            )
                          )),
                          StructField("tx_rate", StructType(
                            Array(
                              StructField("bitrate", LongType),
                              StructField("chwidth", LongType)
                            )
                          )),
                          StructField("delta_counters", StructType(
                            Array(
                              StructField("rx_bytes", LongType),
                              StructField("rx_packets", LongType),
                              StructField("tx_bytes", LongType),
                              StructField("tx_packets", LongType)
                            )
                          )),
                          StructField("authserver", StringType),
                          StructField("authport", IntegerType),
                          StructField("aaa_username", StringType),
                          StructField("aaa_replymsg", StringType),
                          StructField("roundtrip", IntegerType)
                        )
                      )
                      )),
                      StructField("band", StringType),
                      StructField("cloud-id", StringType),
                      StructField("phy", StringType),
                      StructField("ssid", StringType),
                    )))),
                )
              ),
              )),
              StructField("mac-forwarding-table",
                MapType(
                  StringType,StringType
                )
              ),
              StructField("radios", ArrayType(StructType(
                Array(
                  StructField("band", ArrayType(StringType)),
                  StructField("channel", StringType),
                  StructField("channel_width", IntegerType),
                  StructField("phy", StringType),
                )
              ))),
              StructField("unit", StructType(
                Array(
                  StructField("fw_version", StringType),
                  StructField("localtime", LongType)
                )
              )
              )
            )
          ))
        )
  )

  val STATE_SCHEMA_FOR_SWITCH: StructType = StructType(
    Array(
      StructField("system", StringType),
      StructField("payload", StructType(
        Array(
          StructField("serial", StringType),
          StructField("cloud-header", StructType(
            Array(
              StructField("shasta-org", IntegerType),
              StructField("shasta-venue", IntegerType),
              StructField("shasta-infra", IntegerType),
              StructField("shasta-infra-category", IntegerType)
            )
          )),
          StructField("state", StructType(
            Array(
              StructField("mac-forwarding-table",
                MapType(
                  StringType,StringType
                )
              ),
              StructField("mac-address-list",
                MapType(
                  StringType,StringType
                )
              ),
              StructField("unit", StringType)
            )
          ))
        )
      ))
    )
  )


  val STATE_SCHEMA_FOR_SWITCH_CGW: StructType = StructType(
        Array(
          StructField("serial", StringType),
          StructField("state", StructType(
            Array(
              StructField("mac-forwarding-table",
                MapType(
                  StringType,StringType
                )
              ),
              StructField("mac-address-list",
                MapType(
                  StringType,StringType
                )
              ),
              StructField("unit", StringType)
            )
          ))
        )
  )


}








