import {BindingScope, ContextTags, inject, injectable} from '@loopback/core';
import {repository} from '@loopback/repository';
import {BaseLogger} from '../../../logging';
import {CommandHistory} from '../../../models';
import {CommandHistoryRepository} from '../../../repositories';
import {UtilBindings} from '../../util/keys';
import {CloudEventUtil} from '../../util/sevices/cloudevent-util.service';
import {CommandHistoryBindings} from '../keys';

export type CommandHistoryKey = {
    infraItemId: number;
    macAddress: string;
    uuid: string;
};

/**
 * Publishes CommandHistory change events to the `cloud_websocket` Kafka topic
 * so the WebSocket gateway can fan them out to subscribed clients in real time.
 *
 * Single broadcast hook for every command-history write — Kafka processors and
 * smart-retry callbacks both go through here so UI clients see consistent live
 * updates regardless of which path mutated the row. Envelope construction is
 * delegated to {@link CloudEventUtil.sendWsEvent} so the on-wire shape lives in
 * exactly one place.
 */
@injectable({
    tags: {[ContextTags.KEY]: CommandHistoryBindings.BROADCASTER},
    scope: BindingScope.SINGLETON,
})
export class CommandHistoryBroadcaster extends BaseLogger {
    constructor(
        @inject(UtilBindings.CLOUD_EVENT_UTIL)
        private readonly cloudEvent: CloudEventUtil,
        @repository(CommandHistoryRepository)
        private readonly commandHistoryRepository: CommandHistoryRepository,
    ) {
        super({identifier: 'CommandHistoryBroadcaster'});
    }

    /**
     * Broadcast a record you already hold in memory. Use after `create()` or
     * when you can merge the existing row with the update diff to avoid a
     * second DB roundtrip.
     */
    async broadcast(record: CommandHistory | object | null | undefined, identityId: string): Promise<void> {
        if (!record) {
            this.debug(`broadcast: [${identityId}] no record provided — skipping`);
            return;
        }
        await this.cloudEvent.sendWsEvent(identityId, KAFKA.CATEGORY.COMMAND_HISTORY_UPDATE, record);
    }

    /**
     * Look the row up by its (infraItemId, macAddress, uuid) key and broadcast
     * it. Use when the caller doesn't already hold the post-update row.
     */
    async broadcastByKey(key: CommandHistoryKey, identityId: string): Promise<void> {
        try {
            const record = await this.commandHistoryRepository.findOne({where: key});
            if (!record) {
                this.debug(`broadcastByKey: [${identityId}] no record for uuid=${key.uuid}`);
                return;
            }
            await this.broadcast(record, identityId);
        } catch (e) {
            this.error(`broadcastByKey: [${identityId}] failed for uuid=${key.uuid}`, e);
        }
    }
}
