import { PromisePool } from '@supercharge/promise-pool';
import { BindingScope, inject, injectable } from '@loopback/core';
import { AuthenticationBindings } from '@loopback/authentication';
import { BaseLogger } from '../logging';
import { InfraDbDataSource } from '../datasources';
import { EntityHandler, EntityBindings } from '../components/entity';
import { CGWBindings, CGW_ERROR_MESSAGE, CGW_ERROR_CODE } from '../components/cgw';

@injectable({ scope: BindingScope.REQUEST })
export class APCommandsService extends BaseLogger {
    constructor(
        @inject('datasources.infra_db') private infraDataSource: InfraDbDataSource,
        @inject(AuthenticationBindings.CURRENT_USER, { optional: true })
        private currentUser: IdentityContext = {} as IdentityContext,
        @inject(EntityBindings.ENTITY_HANDLER) private entityHandler: EntityHandler,
        @inject(CGWBindings.CGW_ENABLED, {optional: true}) private CGW_ENABLED: boolean,
    ) {
        super({
            method: currentUser?.method,
            identifier: `${currentUser?.tokenType} user:${currentUser?.identityId || 'unknown'}`,
            url: currentUser?.url,
            os: currentUser?.os,
            browser: currentUser?.browser,
        });
    }

    /**
     * Sends a deauth command to all active infrastructures associated with a network,
     * targeting the specified client mac address, panId, and passphraseIds.
     */
    async disconnectClientForPAN(
        networkId: number,
        panId?: number | null,
        passphraseId?: number[] | null,
        email?: string,
        userName?: string,
    ): Promise<void> {
        try {
            const infraQuery = `
                SELECT
                    infra.org_id as "orgId",
                    infra.venue_id as "venueId",
                    infra.mac_address as "macAddress",
                    infra.infra_item_id as "infraItemId",
                    venue.site_id as "siteId"
                FROM "AttachedNetwork" an
                INNER JOIN "Venue" venue ON venue.venue_id = an.venueid AND venue.is_active = true
                INNER JOIN "Infrastructure" infra ON infra.venue_id = venue.venue_id
                    AND infra.is_active = true AND infra.real_infra = true AND infra.infra_category = 1
                WHERE an.networkid = $1

                UNION

                SELECT
                    infra.org_id as "orgId",
                    infra.venue_id as "venueId",
                    infra.mac_address as "macAddress",
                    infraNetwork.infra_item_id as "infraItemId",
                    venue.site_id as "siteId"
                FROM "InfraNetwork" infraNetwork
                INNER JOIN "Infrastructure" infra ON infra.infra_item_id = infraNetwork.infra_item_id
                    AND infra.is_active = true AND infra.real_infra = true AND infra.infra_category = 1
                INNER JOIN "Venue" venue ON venue.venue_id = infra.venue_id AND venue.is_active = true
                WHERE infraNetwork.network_id = $1
            `;

            const infras: any[] = await this.infraDataSource.execute(infraQuery, [networkId]);

            if (!infras || infras.length === 0) {
                this.info(`disconnectClientForPAN: No active infrastructures found for network ${networkId}`);
                return;
            }

            await this.clientDisconnectFromInfras(infras, networkId, null, panId, passphraseId, email, userName);
        } catch (error: any) {
            this.error(`disconnectClientForPAN: Error: ${error.message}`);
            throw error;
        }
    }


    async clientDisconnectFromInfras(
        infras: {orgId: number; venueId: number, macAddress: string; siteId: number; infraItemId: number; [key: string]: any }[],
        networkId?: number | null,
        clientMac?: string | null,
        panId?: number | null,
        passphraseId?: number[] | null,
        email?: string,
        userName?: string,
    ): Promise<void> {
        try {
            if (!this.CGW_ENABLED) {
                this.error(`clientDisconnectFromInfras: CGW is disabled. Cannot execute client disconnect commands for infras: ${infras.map(i => i.infraItemId).join(', ')}`);
                Util.throwInternalError({ message: CGW_ERROR_MESSAGE, code: CGW_ERROR_CODE.DISABLED });
            }

            const now = new Date().toISOString()

            await PromisePool
                .for(infras)
                .withConcurrency(Math.min(infras.length, 10))
                .process(async infra => {
                    const payload: any = {
                        orgId: infra.orgId,
                        venueId: infra.venueId,
                        macAddress: infra.macAddress,
                        command: 'rrm',
                        data: {
                            serial: infra.macAddress.match(/.{2}/g)?.join(':'),
                            actions: [
                                {
                                    action: "kick",
                                    force_deauth: true,
                                    ...((panId != null || passphraseId != null) && { delay: 10, ban_time: 300 }),
                                    ...(networkId != null && { db_name: `network_${networkId}` }),
                                    ...(clientMac != null && { addr: clientMac }),
                                    ...(panId != null && { pan_ids: [panId] }),
                                    ...(passphraseId != null && { psk_ids: passphraseId })
                                }
                            ]
                        },
                        siteId: infra.siteId,
                        infraItemId: infra.infraItemId,
                        identityId: this.currentUser?.identityId,
                        email,
                        userName,
                        createdAt: now,
                        executedAt: now
                    };

                    let options = {
                            ignoreFirstSuccessResponse: true
                    }

                    await this.entityHandler.executeTrigger(payload, options);
                });
        } catch (error: any) {
            this.error(`clientDisconnectFromInfras: Error: ${error.message}`);
            throw error;
        }
    }
}
