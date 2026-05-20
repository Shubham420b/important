import { defaultConfig } from "../default-info";

export default (() => {
    switch(process.env.NODE_ENV){
        case 'local':
            return {numPartitions: '1',replicationFactor: '1',rtentionPeriodMs: '3600000',};
        case 'dev':
            return {numPartitions: '1',replicationFactor: '1',rtentionPeriodMs: '3600000',};
        case 'qa':
            return {numPartitions: '1',replicationFactor: '1',rtentionPeriodMs: '3600000',};
        case 'dogfood':
            return {numPartitions: '1',replicationFactor: '1',rtentionPeriodMs: '3600000',};
        case 'staging':
            return {numPartitions: '1',replicationFactor: '1',rtentionPeriodMs: '3600000',};
        case 'prod':
            return {numPartitions: '1',replicationFactor: '1',rtentionPeriodMs: '3600000',};
        case 'qa01':
            return {numPartitions: '1',replicationFactor: '1',rtentionPeriodMs: '3600000',};    
        default:
            return defaultConfig;
    }
})();