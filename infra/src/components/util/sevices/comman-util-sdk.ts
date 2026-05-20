import {
    BindingScope,
    ContextTags,
    inject,
    injectable
} from "@loopback/core";
import {UtilBindings} from "../keys";
import {BaseLogger} from "../../../logging";
import {DbDataSource} from '../../../datasources';
import {KafkaBindings} from '../../kafka/keys';
import {KafkaProducerHandler} from '../../kafka';


/**
 * @class SDKMigrationUtil
 *
 */
@injectable({tags: {[ContextTags.KEY]: UtilBindings.COMMON_UTIL_SDK}, scope: BindingScope.SINGLETON})
export class CommonUtilSDK extends BaseLogger {

    /**
     * Initializes the SDKMigrationUtil service with logging capabilities.
     *
     * @constructor
     * @private
     */
    constructor(@inject('datasources.db')
        private db: DbDataSource,
        @inject(KafkaBindings.PRODUCER_HANDLER)
        private producer: KafkaProducerHandler,
    ) {
        super({identifier: 'common-util-sdk'});
    }
    parseCloudHeader(infra_group_id: number, cloudHeader: string | object) {
        try {
            if (!cloudHeader) return {};
            if (typeof cloudHeader === 'object') return cloudHeader;
            return JSON.parse(cloudHeader);
        } catch (e) {
            this.error(`[${infra_group_id}] ${cloudHeader} Error parsing cloud header: `, e);
            return {};
        }
    }
    // Online Javascript Editor for free
    // Write, Edit and Run your Javascript code using JS Online Compiler

    /**
     * Calculates and returns a human-readable duration between a given timestamp and the current time.
     *
     * @param {string} createdAtString - The ISO 8601 formatted timestamp string (e.g., "2025-07-31T13:53:15.738Z").
     * @returns {string} A human-readable duration string (e.g., "5 minutes ago", "2 hours ago", "3 days ago").
     */
    getHumanReadableDuration(createdAtString: string): string {
        // Parse the created_at timestamp string into a Date object
        const createdAt = new Date(createdAtString);

        // Get the current date and time
        const now = new Date();

        // Calculate the difference in milliseconds
        const diffMs = now.getTime() - createdAt.getTime();

        // Handle future dates (though the prompt implies "ago")
        if (diffMs < 0) {
            return "in the future"; // Or handle as "X seconds from now" if needed
        }

        // Calculate total seconds
        let totalSeconds = Math.floor(diffMs / 1000);

        const parts = [];

        // Calculate days
        const days = Math.floor(totalSeconds / (24 * 60 * 60));
        if (days > 0) {
            parts.push(`${days} day${days === 1 ? '' : 's'}`);
            totalSeconds %= (24 * 60 * 60);
        }

        // Calculate hours
        const hours = Math.floor(totalSeconds / (60 * 60));
        if (hours > 0) {
            parts.push(`${hours} hour${hours === 1 ? '' : 's'}`);
            totalSeconds %= (60 * 60);
        }

        // Calculate minutes
        const minutes = Math.floor(totalSeconds / 60);
        if (minutes > 0) {
            parts.push(`${minutes} minute${minutes === 1 ? '' : 's'}`);
            totalSeconds %= 60;
        }

        // Remaining seconds
        const seconds = totalSeconds;
        if (seconds > 0 || parts.length === 0) { // Always show seconds if nothing else, or if there are seconds left
            parts.push(`${seconds} second${seconds === 1 ? '' : 's'}`);
        }

        if (parts.length === 0) {
            return "just now";
        }

        // Join the parts with commas and "and" for the last part
        let humanReadableString = "";
        if (parts.length === 1) {
            humanReadableString = parts[0];
        } else if (parts.length === 2) {
            humanReadableString = `${parts[0]} and ${parts[1]}`;
        } else {
            humanReadableString = parts.slice(0, -1).join(', ') + `, and ${parts[parts.length - 1]}`;
        }

        return humanReadableString;
    }


    async updateProgress(auditSDK: any, sdkType: string, result: any) {
        try {
            this.info(`[${sdkType}] Updating progress ${JSON.stringify(result)}`);
            const res = await this.db.execute(`update "audit_sdk_migration" set result = $1, updated_at = $2 where asm_id = $3`, [result, JSON.stringify(new Date()), auditSDK.asm_id]);
            if (res.error) {
                this.error(`[${sdkType}] Error updating progress: `, res.error);
                return {message: "Error updating progress", data: null, error: res.error};
            }
            this.info(`[${sdkType}] Updated progress`);
            let body: any = {
                id: auditSDK.executed_by.identity_id,
                message: {
                    category: 'SDK',
                    data: {...result, created_at: auditSDK.created_at, updated_at: new Date().toJSON(), duration: this.getHumanReadableDuration(auditSDK.created_at)}
                }
            }
            await this.producer.send(
                KAFKA.TOPIC.SEND_EVENT,
                auditSDK.executed_by.identity_id,
                [{
                    value: JSON.stringify({
                        id: auditSDK.executed_by.identity_id,
                        message: {
                            category: KAFKA.TOPIC.SEND_EVENT,
                            data: body
                        }
                    })
                }]
            );
            return {message: "Progress updated successfully", data: null, error: null};
        } catch (e) {
            this.error(`[${sdkType}] Error updating progress: `, e);
            return {message: "Error updating progress", data: null, error: e};
        }
    }


    mergeObjects(obj1: any, obj2: any) {
        const merged = {
            ...obj1
        }; // Create a shallow copy of the first object

        for (const key in obj2) {
            if (key == 'total') {
                continue;
            }
            if (obj2.hasOwnProperty(key)) {
                if (merged.hasOwnProperty(key) && typeof merged[key] === 'number' && typeof obj2[key] === 'number') {
                    // If the key exists in both objects and both values are numbers, sum them
                    merged[key] += obj2[key];
                } else {
                    // Otherwise, add or overwrite the key from the second object
                    merged[key] = obj2[key];
                }
            }
        }

        return merged;
    }
    mapCounter(infra: any, prefixLog: string) {
        return infra.reduce((acc: {total: number, create_success: number, create_error: number, update_success: number, update_error: number, match: number, unknown: number}, item: any) => {
            if (item.event == 'update_error') {
                acc.update_error++;
            } else if (item.event == 'update_success') {
                acc.update_success++;
            } else if (item.event == 'match') {
                acc.match++;
            } else if (item.event == 'create_error') {
                acc.create_error++;
            } else if (item.event == 'create_success') {
                acc.create_success++;
            } else {
                console.log(`${prefixLog} infra event not found: ${item.event}`);
                acc.unknown++;
            }
            return acc;
        }, {total: infra.length, create_success: 0, create_error: 0, update_success: 0, update_error: 0, match: 0, unknown: 0});
    }
}
