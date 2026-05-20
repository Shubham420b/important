/***
 *
 * Service class for Bulk import infra
 * @file bulkManager.service.ts
 * @description Service class for bulk import.
 * @author Ajay Kumawat
 * @since 06 Jan 2023
 */
import {inject} from '@loopback/core';
import {BaseLogger} from '../logging';
import {KafkaBindings, KafkaProducerHandler} from '../components/kafka';

export interface BulkData {
    bulkActionId: string,
    bulkActionStatus: string,
    completedSofar: number,
    failedSofar: number,
    total: number,
    messageBody: any
}

export const BULK_CATEGORY = {
    IMPORT: "BULK_IMPORT",
    MOVE: "BULK_MOVE",
    DELETE: "BULK_DELETE",
    UPDATE_STATE: "BULK_UPDATE_STATE"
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
    DELETED: 'Deleted'
}
export class BulkManager extends BaseLogger {
    bulkMap = new Map()
    constructor(
        @inject(KafkaBindings.PRODUCER_HANDLER) private producer: KafkaProducerHandler,) {
        super({
            method: 'bulkinfra',
            identifier: 'BulkInfraManager',
            url: "URL//"
        })

    }
    init(indentityId: string, bulkActionId: string, count: number) {
        if (!indentityId || !bulkActionId || !count) {
            this.debug(`init: indentityId: [${indentityId}] bulkActionId: [${bulkActionId}]: count: [${count}]: invalid`)
            return
        }
        if (this.bulkMap.get(bulkActionId)) {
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
        this.bulkMap.set(bulkActionId, bulkInra)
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
                    this.onDequeue(userId, bulkActionId)
                } else {
                    this.bulkMap.set(bulkActionId, bulkInfra)
                }
                this.info(`onQueue: [${userId}] bulkActionId: [${bulkActionId}]: bulkMapLength: ${this.bulkMap.size}`)
                this.info(`onQueue: [${userId}] bulkActionId: [${bulkActionId}]: data: ${JSON.stringify(data)}`)
                this.send(userId, data, cateogry)

            } else {
                bulkInfra.store = store
                bulkInfra.data = data
                this.bulkMap.set(bulkActionId, bulkInfra)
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
            this.bulkMap.delete(bulkActionId)
            this.info(`onDequeue: [${id}] bulkActionId: [${bulkActionId}]: removed`)
        } catch (e) {
            this.error(`onDequeue: [${id}] bulkActionId: [${bulkActionId}]: Error: ${e}`)
        }
    }
    send(userId: string, data: BulkData | undefined, category: string) {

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
                KAFKA.TOPIC.SEND_EVENT,
                userId,
                [{value:JSON.stringify({
                    id: userId,
                    message: {
                        category: KAFKA.TOPIC.SEND_EVENT,
                        data: body
                    }
                })}]
            );
        } catch (e) {
            this.error(`send: [${userId}] Error:`,e)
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
    sendStartPayload(category: string, userId: string, bulkActionId: string, total: number,){
        const payload = {
            bulkActionId: bulkActionId,
            bulkActionStatus: BULK_OPERATION_STATUS.INPROCESS,
            completedSofar: 0,
            failedSofar: 0,
            total: total,
            messageBody: []
        }
        this.send(userId, payload, category)
    }
    _search(id: string, bulkActionId: string) {
        try {
            if (!id || !bulkActionId) {
                return undefined
            }
            const bulkInfra: BulkInfra | undefined = this.bulkMap.get(bulkActionId)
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
