import { defaultConfig } from "../default-info";

export default (() => {
    switch (process.env.NODE_ENV) {
        case 'local':
            return { numPartitions: '10', replicationFactor: '1', rtentionPeriodMs: '7200000', };
        case 'cgw':
            return { numPartitions: '10', replicationFactor: '1', rtentionPeriodMs: '7200000', };
        case 'dev':
            return { numPartitions: '10', replicationFactor: '2', rtentionPeriodMs: '7200000', };
        case 'qa':
            return { numPartitions: '10', replicationFactor: '2', rtentionPeriodMs: '7200000', };
        case 'dogfood':
            return { numPartitions: '10', replicationFactor: '2', rtentionPeriodMs: '7200000', };
        case 'staging':
            return { numPartitions: '10', replicationFactor: '3', rtentionPeriodMs: '7200000', };
        case 'prod':
            return { numPartitions: '10', replicationFactor: '3', rtentionPeriodMs: '7200000', };
        case 'qa01':
            return {numPartitions: '10',replicationFactor: '3',rtentionPeriodMs: '7200000',};    
        default:
            return defaultConfig;
    }
})();