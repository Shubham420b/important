import {BindingScope, ContextTags, inject, injectable} from '@loopback/core';
import {repository} from '@loopback/repository';
import {BaseLogger} from '../../../logging';
import {Infrastructure} from '../../../models';
import {InfrastructureRepository} from '../../../repositories';
import {CGW_TYPE, CgwEventType} from '../../cgw';
import {DeviceCapabilities} from '../../kafka/message-processors/extractors/device-capabilities-extractors';
import {UtilBindings} from '../keys';
import {InfraProcessUtil} from './infraprocess-util.service';
import {ModelMismatchUtil} from './model-mismatch.service';

export interface DeviceConnectionEventPayload {
    capabilities?: DeviceCapabilities;
    changes?: Array<{changed?: string; new?: unknown; old?: unknown}>;
    siteId?: number;
}

@injectable({tags: {[ContextTags.KEY]: UtilBindings.DEVICE_CONNECTION_OBSERVER}, scope: BindingScope.SINGLETON})
export class DeviceConnectionObserverUtil extends BaseLogger {
    constructor(
        @repository(InfrastructureRepository)
        private infrastructureRepository: InfrastructureRepository,
        @inject(UtilBindings.MODEL_MISMATCH_UTIL)
        private modelMismatchUtil: ModelMismatchUtil,
        @inject(UtilBindings.INFRA_PROCESS_UTIL)
        private infraProcessUtil: InfraProcessUtil,
    ) {
        super({identifier: 'DeviceConnectionObserverUtil'});
    }

    /**
     * Single entry point any Kafka processor calls when a CGW connection-topic
     * event is received. Resolves Infrastructure once, then fires each registered
     * side effect — wrapped individually so a failing side effect cannot block
     * the others or block message ack.
     *
     * Today's side effects:
     *  - Model-mismatch detection (whenever capabilities are present).
     *  - Config re-push (when a `capabilities_changed` event reports a `uuid` change).
     */
    async onConnectionEvent(
        macAddress: string | undefined,
        eventType: CgwEventType,
        payload: DeviceConnectionEventPayload,
    ): Promise<void> {
        this.info(
            `onConnectionEvent: mac:${macAddress} eventType:${eventType} ` +
            `caps:${payload.capabilities ? 'present' : 'absent'} ` +
            `changes:${payload.changes?.length ?? 0} siteId:${payload.siteId}`,
        );

        if (!macAddress) {
            this.info(`onConnectionEvent: skip — no macAddress (eventType:${eventType})`);
            return;
        }

        const normalizedMac = macAddress.trim().toLowerCase().replace(/[:-]/g, '');

        let infra: Infrastructure | null;
        try {
            infra = await this.infrastructureRepository.findOne({where: {macAddress: normalizedMac, isActive: true}});
        } catch (e) {
            this.error(`onConnectionEvent: [${normalizedMac}] Infrastructure lookup failed: `, e);
            return;
        }
        if (!infra) {
            this.info(`onConnectionEvent: [${normalizedMac}] no Infrastructure — skipping side effects (eventType:${eventType})`);
            return;
        }

        if (payload.capabilities) {
            try {
                await this.modelMismatchUtil.detectAndPersist(infra, payload.capabilities);
            } catch (e) {
                this.error(`onConnectionEvent: [${normalizedMac}] modelMismatch side effect failed: `, e);
            }
        }

        if (eventType === CGW_TYPE.CAPABILITIES && this.hasUuidChange(payload.changes)) {
            try {
                await this.infraProcessUtil.pushConfigOnCapabilitiesUuidChange(infra, payload.siteId);
            } catch (e) {
                this.error(`onConnectionEvent: [${normalizedMac}] configPush side effect failed: `, e);
            }
        }
    }

    private hasUuidChange(changes: DeviceConnectionEventPayload['changes']): boolean {
        return Array.isArray(changes) && changes.some(c => c?.changed === 'uuid');
    }
}
