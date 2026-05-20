import { defaultConfig } from "../default-info";

export default (() => {
    switch(process.env.NODE_ENV){
        case 'local':
            return {numPartitions: '30',replicationFactor: '1',rtentionPeriodMs: '14400000',};
        case 'dev':
            return {numPartitions: '30',replicationFactor: '2',rtentionPeriodMs: '14400000',};
        case 'qa':
            return {numPartitions: '30',replicationFactor: '2',rtentionPeriodMs: '14400000',};
        case 'dogfood':
            return {numPartitions: '30',replicationFactor: '2',rtentionPeriodMs: '14400000',};
        case 'staging':
            return {numPartitions: '30',replicationFactor: '3',rtentionPeriodMs: '14400000',};
        case 'prod':
            return {numPartitions: '30',replicationFactor: '3',rtentionPeriodMs: '14400000',};
        case 'qa01':
            return {numPartitions: '30',replicationFactor: '3',rtentionPeriodMs: '14400000',};    
        default:
            return defaultConfig;
    }
})();