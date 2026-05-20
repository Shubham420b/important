package shasta.telemetry.datapipeline
package configManager

import org.apache.orc.protobuf.Timestamp


case class OpensearchDocument (
                                timestamp: Timestamp,
                                env: String,
                                total: ShastaTotalStats
                              )


case class ShastaStats (
                         timestamp: Timestamp,
                         env: String,
                         traffic_bytes_upload: Integer,
                         traffic_bytes_download: Integer,
                         ue_count: Integer,
                         demo_infra: Integer,
                         pending_infra: Integer,
                         online_infra: Integer,
                         offline_infra: Integer,
                         total_infra: Integer,
                         average_uptime: Integer
                       ) {
  def toOpensearchNested: OpensearchDocument = OpensearchDocument(timestamp, env, ShastaTotalStats(demo_infra, pending_infra, online_infra, offline_infra, total_infra, ue_count, traffic_bytes_upload, traffic_bytes_download, average_uptime))
}

case class ShastaTotalStats (
                              demo_infra: Integer,
                              pending_infra: Integer,
                              online_infra: Integer,
                              offline_infra: Integer,
                              total_infra: Integer,
                              ue_count: Integer,
                              traffic_bytes_upload: Integer,
                              traffic_bytes_download: Integer,
                              average_uptime: Integer
                            )
