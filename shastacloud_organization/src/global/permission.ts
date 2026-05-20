const HIERARCHY: any = {
    MANAGE: '4:hierarchy',
    VIEW: '1:hierarchy',
    NONE: '0:hierarchy',
    TAG: 'hierarchy'
}

const ORG_STATS: any = {
    VIEW: '1:orgstats',
    NONE: '0:orgstats',
    TAG: 'orgstats'
}

const VENUE_STATS: any = {
    VIEW: '1:venuestats',
    NONE: '0:venuestats',
    TAG: 'venuestats'
}
const INFRA_STATS: any = {
    VIEW: '1:infrastats',
    NONE: '0:infrastats',
    TAG: 'infrastats'
}
const NOTIFICATION_STATS: any = {
    VIEW: '1:notificationstats',
    NONE: '0:notificationstats',
    TAG: 'notificationstats'
}

const QUOTE_STATS: any = {
    VIEW: '1:quoteastats',
    NONE: '0:quotestats',
    TAG: 'quotestats'
}
const LEVEL: LEVEL = {
    SHASTA: 'level:shasta',
    MSP: 'level:msp',
    BUSINESS: 'level:business',
    TAG: 'level'
}
/**
 * This function generates a map of permission constants for various entities in the application.
 * It includes permissions for managing, deleting, updating, viewing, and none actions.
 *
 * @remarks
 * The function takes an array of entity names and generates a map where each entity name is transformed to uppercase.
 * For each entity, it creates a nested object with permission constants for different actions.
 *
 * @param {string[]} entities - An array of entity names.
 *
 * @returns {object} - A map of permission constants for the given entities.
 *
 * @example
 * ```typescript
 * const entityPermissions = generateEntityPermissions([
 *     'organization', 'venue', 'infra', 'scan',
 *     'network', 'profile', 'ticket', 'firmware',
 *     'quote', 'cart', 'order', 'payment',
 *     'invoice', 'device', 'identity', 'itype',
 *     'rrm', 'product', 'integration', 'platform'
 * ]);
 *
 * console.log(entityPermissions.ORG.MANAGE); // Output: 4:organization
 * console.log(entityPermissions.VENUE.VIEW); // Output: 1:venue
 * ```
 */
const entityPermissions = [  'organization', 'venue', 'infra', 'scan',
                'network', 'profile', 'ticket', 'firmware',
                'quote', 'cart', 'order', 'payment',
                'invoice', 'device', 'identity', 'itype',
                'rrm', 'product', 'integration','platform', 'billing', 'schedule','tos','pan','vstack','troubleshoot','billing_price','product_price','passpoint','advanced_passpoint']
                .reduce((acc: any, it: string) => {
                    const key = it === 'organization' ? 'org' : it;
                    acc[key.toUpperCase()] = {
                        MANAGE: '4:' + it,
                        DELETE: '3:' + it,
                        UPDATE: '2:' + it,
                        VIEW: '1:' + it,
                        NONE: '0:' + it,
                        TAG: it
                    };
                    return acc;
                }, {});
/**
 * This object contains various permission constants used throughout the application.
 * It includes permissions related to organization, venue, infrastructure, and other entities.
 * It also includes permissions for viewing and managing statistics for different entities.
 *
 * @remarks
 * The permissions are organized into categories such as LEVEL, HIERARCHY, ORG_STATS, etc.
 * Each category contains permission constants for different actions (e.g., MANAGE, DELETE, UPDATE, VIEW, NONE).
 *
 * @example
 * ```typescript
 * import { PERMISSION } from './global/permission';
 *
 * // Example usage:
 * const canManageOrganization = userPermissions.includes(PERMISSION.ORG.MANAGE);
 * ```
 */
export const PERMISSION: any = {
    LEVEL: LEVEL,
    HIERARCHY: HIERARCHY,
    ORG_STATS: ORG_STATS,
    VENUE_STATS: VENUE_STATS,
    INFRA_STATS: INFRA_STATS,
    QUOTE_STATS: QUOTE_STATS,
    NOTIFICATION_STATS: NOTIFICATION_STATS,
    ...entityPermissions
}
    