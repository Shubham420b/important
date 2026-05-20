/***
 *
 * Service class for Bulk import infra
 * @file bulkManager.service.ts
 * @description Service class for bulk import.
 * @author Abhishek Verma
 * @since 14 August 2024
 */
import {BindingScope, inject, injectable} from '@loopback/core';
import {BaseLogger} from '../logging';
import { AuthenticationBindings } from '@loopback/authentication';
import { ServiceBindings } from '../keys';
import { KafkaBindings, KafkaProducerHandler } from '../components';

export interface BulkData {
    bulkActionId: string,
    bulkActionStatus: string,
    completedSofar: number,
    failedSofar: number,
    total: number,
    messageBody: any
}

export const BULK_CATEGORY = {
    IMPORT: "BULK_IMPORT_VENUE",
    MOVE: "BULK_MOVE",
    DELETE: "BULK_DELETE",
}
export interface BulkInfra {
    id: string,
    bulkActionId: string,
    batch: number,
    count: number,
    data: BulkData | undefined,
    timestamp: Date,
    store: number
}

export const BULK_OPERATION_STATUS = {
    COMPLETED: "Completed",
    FAILED: "Failed",
    REJECTED: "Rejected",
    CREATED: "Created",
    INPROCESS: "Processing",
}
let bulkMap:Map<string, BulkInfra> = new Map()
@injectable({ scope: BindingScope.TRANSIENT })
export class BulkManager extends BaseLogger {
    //bulkMap = new Map()
    constructor(
        @inject(KafkaBindings.PRODUCER_HANDLER) private producer: KafkaProducerHandler,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true }) private currentUser: IdentityContext = {} as IdentityContext,
    ) 
        {
            super({method: currentUser.method, identifier: `${currentUser?.tokenType} user:${currentUser?.identityId}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser})
        }
    init(indentityId: string, bulkActionId: string, count: number) {
        if (!indentityId || !bulkActionId || !count) {
            return
        }
        if (bulkMap.get(bulkActionId)) {
            this.error(`init: [${indentityId}] bulkActionId: [${bulkActionId}]: already exist`)
            return
        }
        let bulkInra: BulkInfra = {
            id: indentityId,
            bulkActionId: bulkActionId,
            batch: this._getBatchSize(count),
            count: count,
            data: undefined,
            timestamp: new Date(),
            store: 0
        }
        bulkMap.set(bulkActionId, bulkInra)
        this.info(`init: [${indentityId}] bulkActionId: [${bulkActionId}]: added`)
    }
    onQueue(userId: string, cateogry: string, bulkActionId: string, total: number, completedSofar: number, failedSofar: number, messageBody: any) {
        try {
            let bulkInfra = this._search(userId, bulkActionId)
            if (!bulkInfra) {
                return
            }
            let {store, data} = this._append(bulkInfra.data, userId, bulkActionId, total, completedSofar, failedSofar, messageBody)

            if (store == 0) {
                return
            }

            if (store == bulkInfra.batch || data?.bulkActionStatus == BULK_OPERATION_STATUS.COMPLETED) {
                bulkInfra.data = undefined
                bulkInfra.store = 0
                if (data?.bulkActionStatus == BULK_OPERATION_STATUS.COMPLETED) {
                   // bulkInfraCount.send(userId)
                    this.onDequeue(userId, bulkActionId)
                } else {
                    bulkMap.set(bulkActionId, bulkInfra)
                }
                this.info(`onQueue: [${userId}] bulkActionId: [${bulkActionId}]: bulkMapLength: ${bulkMap.size}`)
                this.info(`onQueue: [${userId}] bulkActionId: [${bulkActionId}]: data: ${JSON.stringify(data)}`)
                this._send(userId, data, cateogry)

            } else {
                bulkInfra.store = store
                bulkInfra.data = data
                bulkMap.set(bulkActionId, bulkInfra)
            }
        } catch (e) {
            this.error(`_append: [${userId}] bulkActionId: [${bulkActionId}]: Error: ${e}`)
        }
    }
    onDequeue(id: string, bulkActionId: string) {
        try {
            if (!id || !bulkActionId) {
                return
            }
            bulkMap.delete(bulkActionId)
            this.info(`onDequeue: [${id}] bulkActionId: [${bulkActionId}]: removed`)
        } catch (e) {
            this.error(`onDequeue: [${id}] bulkActionId: [${bulkActionId}]: Error: ${e}`)
        }
    }
    _send(userId: string, data: BulkData | undefined, category: string) {

        try {
            if (!userId || !data) {
                return
            }
            let body: any = {
                id: userId,
                message: {
                    category: category,
                    data: data
                }
            }
            this.producer.send(
                KAFKA.TOPIC.CLOUD_WEB_SOCKET,
                userId,
                [{value: JSON.stringify( {
                    id: userId,
                    message: {
                        category: KAFKA.TOPIC.CLOUD_WEB_SOCKET,
                        data: body
                    }
                })}]
            );
        } catch (e) {
            console.log(`_send: [${userId}] Error: ${e}`)
        }

    }

    _append(bulkData: BulkData | undefined, userId: string, bulkActionId: string, total: number, completedSofar: number, failedSofar: number, messageBody: any) {
        try {
            let _bulkData: BulkData = {
                bulkActionId: bulkActionId,
                bulkActionStatus: total == (completedSofar + failedSofar) ? BULK_OPERATION_STATUS.COMPLETED : BULK_OPERATION_STATUS.INPROCESS,
                completedSofar: completedSofar,
                failedSofar: failedSofar,
                total: total,
                messageBody: [messageBody]
            }
            if (!bulkData) {
                return {store: 1, data: _bulkData}
            } else {
                let messageBody = bulkData.messageBody
                _bulkData.messageBody = messageBody.concat(_bulkData.messageBody)
                return {store: _bulkData.messageBody.length, data: _bulkData}
            }
        } catch (e) {
            this.error(`_append: [${userId}] bulkActionId: [${bulkActionId}]: Error: ${e}`)
            return {store: 0, data: undefined}
        }
    }
    _search(id: string, bulkActionId: string) {
        try {
            if (!id || !bulkActionId) {
                return undefined
            }
            const bulkInfra: BulkInfra | undefined = bulkMap.get(bulkActionId)
            if (bulkInfra == undefined) {
                this.info(`_search: [${id}] bulkActionId: [${bulkActionId}]: id does not exist`)
            }
            return bulkInfra
        } catch (e) {
            this.error(`_search: [${id}] bulkActionId: [${bulkActionId}]: Error: ${e}`)
        }
    }
    _getBatchSize(count: number) {
        if (count <= 50) {
            return 1
        } else if (count <= 100) {
            return 2
        } else if (count <= 200) {
            return Math.round(count * 0.02)
        } else if (count <= 500) {
            return Math.round(count * 0.015)
        } else {
            return Math.round(count * 0.01)
        }
    }



}