import {BindingScope, injectable} from "@loopback/core";
import {repository} from "@loopback/repository";
import {CommandHistoryRepository} from "../repositories";
import {BaseLogger} from "../logging";
import {CommandRequestPayload, EntityResponsePayload} from '../components/entity';

@injectable({scope: BindingScope.SINGLETON})
export class CommandHistoryService extends BaseLogger {
    constructor(
        @repository(CommandHistoryRepository)
        private commandHistoryRepository: CommandHistoryRepository
    ) {
        super({method: 'command-history', identifier: 'command-history-service'});
    }

    recordCommand(payload: CommandRequestPayload): Promise<EntityResponsePayload> {
        return new Promise<EntityResponsePayload>(async (resolve, reject) => {
            try {

                this.info('recordCommand: Recording command history', JSON.stringify(payload));

                let commandHistoryPayload = {
                    macAddress: payload.macAddress,
                    status: payload.status,
                    payload: payload.payload,
                    result: payload.result,
                    statusDetails: payload.statusDetails,
                    email: payload.email,
                    userName: payload.userName,
                    identityId: payload.identityId,
                    commandName: payload.command,
                    ingestionTimeStamp: new Date().toISOString(),
                    createdAt: payload.createdAt,
                    uuid: payload.uuid,
                    completedAt: payload.completedAt,
                    executedAt: payload.executedAt,
                    infraItemId: payload.infraItemId,
                    orgId: payload.orgId,
                    venueId: payload.venueId,
                }

                const commandHistory = await this.commandHistoryRepository.create(commandHistoryPayload);
                resolve({data: {id: commandHistory.commandHistoryId || 0}, error: null})

            } catch (err) {
                this.error('recordCommand: Error in recording command history', err);
                resolve({data: null, error: err})
            }
        })
    }
    updateRecordCommand(id: number, payload: CommandRequestPayload): Promise<EntityResponsePayload> {
        return new Promise<EntityResponsePayload>(async (resolve, reject) => {
            try {

                this.info('recordCommand: Recording command history', payload);

                let commandHistoryPayload = {
                    status: payload.status,
                    result: payload.result,
                    statusDetails: payload.statusDetails,
                    uuid: payload.uuid,
                    completedAt: payload.completedAt,
                }

                const commandHistory = await this.commandHistoryRepository.updateById(id,commandHistoryPayload);
                resolve({data: {id: id || 0}, error: null})

            } catch (err) {
                this.error('recordCommand: Error in recording command history', err);
                resolve({data: null, error: err})
            }
        })
    }
}
