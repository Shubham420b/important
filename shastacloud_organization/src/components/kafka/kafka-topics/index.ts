import cloud_organization from './cloud-topics/cloud_organization';
import cloud_venue from './cloud-topics/cloud_venue';
import cloud_event_queue from './cloud-topics/cloud_event_queue';
import cloud_infra_type_refresh from './cloud-topics/cloud_infra_type_refresh';
import cloud_infrastructure_status from './cloud-topics/cloud_infrastructure_status';
import cloud_marketplace from './cloud-topics/cloud_marketplace';
import cloud_identity from './cloud-topics/cloud_identity';
import cloud_email from './cloud-topics/cloud_email';
import cloud_infrastructure from './cloud-topics/cloud_infrastructure';
import cloud_websocket from './cloud-topics/cloud_websocket';
import cloud_session from './cloud-topics/cloud_session';
import cloud_ue_event_queue from './cloud-topics/cloud_ue_event_queue';
import cloud_firebase from './cloud-topics/cloud_firebase';
import cloud_webhook from './cloud-topics/cloud_webhook';
import cloud_command_history from './cloud-topics/cloud_command_history';
import cloud_job from './cloud-topics/cloud_job';
import cloud_network from './cloud-topics/cloud_network';

import connection from './controller-topics/connection';
import device_event_queue from './controller-topics/device_event_queue';
import state from './controller-topics/state';
import service_events  from './controller-topics/service_events';
import cnc_res from './cgw-topics/cgw-cnc-res';
import { defaultConfig } from './default-info';


type TopicInfoType = {
    [attribute: string]: {
        numPartitions: string,
        replicationFactor: string,
        rtentionPeriodMs: string
    }
}
export const topicList:TopicInfoType = (() => {
    const _topics: TopicInfoType = {
        'cloud_organization': cloud_organization,
        'cloud_venue': cloud_venue,
        'cloud_infrastructure': cloud_infrastructure,
        'cloud_identity': cloud_identity,
        'cloud_event_queue': cloud_event_queue,
        'cloud_websocket': cloud_websocket,
        'cloud_email': cloud_email,
        'cloud_infra_type_refresh': cloud_infra_type_refresh,
        'cloud_infrastructure_status': cloud_infrastructure_status,
        'cloud_marketplace': cloud_marketplace,
        'cloud_session': cloud_session,
        'cloud_ue_event_queue': cloud_ue_event_queue,
        'cloud_firebase': cloud_firebase,
        'cloud_webhook': cloud_webhook,
        'cloud_command_history': cloud_command_history,
        'cloud_job': cloud_job,
        'cloud_network': cloud_network,        
        'connection': connection,
        'device_event_queue': device_event_queue,
        'state': state,
        'service_events': service_events,

        'cnc_res': cnc_res
    }
    return new Proxy(_topics, {
        get: function (obj: TopicInfoType, prop: string) {
            if(obj.hasOwnProperty(prop))
                return obj[prop]
            console.warn(`Default kafka topic config is selected for topic: ${prop}`)
            return defaultConfig;
        }
    });
})();