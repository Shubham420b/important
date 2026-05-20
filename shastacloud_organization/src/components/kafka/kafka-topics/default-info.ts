export const defaultConfig = {
    numPartitions: process.env.NUM_PARTITIONS!,
    replicationFactor: process.env.REPLICATION_FACTOR!,
    rtentionPeriodMs: process.env.RETENTION_PERIOD_MS!
};
