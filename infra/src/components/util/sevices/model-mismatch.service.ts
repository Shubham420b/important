import {BindingScope, ContextTags, inject, injectable} from '@loopback/core';
import {repository} from '@loopback/repository';
import {BaseLogger} from '../../../logging';
import {Infrastructure} from '../../../models';
import {InfrastructureRepository, ModelMismatchRepository} from '../../../repositories';
import {CacheBindings} from '../../cache';
import {InfraModelCache} from '../../cache/services';
import {DeviceCapabilities} from '../../kafka/message-processors/extractors/device-capabilities-extractors';
import {UtilBindings} from '../keys';
import {CloudEventUtil} from './cloudevent-util.service';

export {DeviceCapabilities};

@injectable({tags: {[ContextTags.KEY]: UtilBindings.MODEL_MISMATCH_UTIL}, scope: BindingScope.SINGLETON})
export class ModelMismatchUtil extends BaseLogger {
    constructor(
        @repository(InfrastructureRepository)
        private infrastructureRepository: InfrastructureRepository,
        @repository(ModelMismatchRepository)
        private modelMismatchRepository: ModelMismatchRepository,
        @inject(CacheBindings.INFRA_MODEL_CACHE)
        private infraModelCache: InfraModelCache,
        @inject(UtilBindings.CLOUD_EVENT_UTIL)
        private cloudEvent: CloudEventUtil,
    ) {
        super({identifier: 'ModelMismatchUtil'});
    }

    /**
     * Compare device-reported capabilities against the configured InfraType. Persist
     * a row when they diverge, clear an existing row when they realign.
     *
     * Caller (today: DeviceConnectionObserverUtil) supplies the pre-resolved
     * Infrastructure so this service stays focused on the comparison itself and
     * doesn't repeat a MAC → Infrastructure lookup.
     */
    async detectAndPersist(
        infra: Infrastructure,
        capabilities: DeviceCapabilities | undefined,
        identityId = 'CAPABILITIES',
    ): Promise<void> {
        let infraItemId: number | undefined;
        try {
            const reportedCompatible = capabilities?.compatible?.trim();
            const reportedModel = capabilities?.model?.trim();

            if (!infra || infra.infraItemId === undefined || !reportedCompatible) {
                this.info(`detectAndPersist: skip — infraItemId:${infra?.infraItemId} reportedCompatible:${reportedCompatible}`);
                return;
            }
            infraItemId = infra.infraItemId;

            const configuredType = await this.infraModelCache.get(infra.infraTypeId);
            const expectedCompatible = configuredType?.tipDeviceType?.trim();
            if (!expectedCompatible) {
                this.info(`detectAndPersist: infraItemId:${infraItemId} configured InfraType ${infra.infraTypeId} has no tipDeviceType — cannot compare`);
                return;
            }

            if (expectedCompatible.toLowerCase() === reportedCompatible.toLowerCase()) {
                await this.clear(infraItemId, infra, identityId);
                return;
            }

            const suggested = await this.infraModelCache.getModelFromTipDeviceType(reportedCompatible);
            const suggestedInfraTypeId = suggested?.infraTypeId;

            const upsertSql = `
                INSERT INTO public."ModelMismatch" (infra_item_id, reported_model, suggested_infra_type_id, detected_at)
                VALUES ($1, $2, $3, NOW())
                ON CONFLICT (infra_item_id)
                DO UPDATE SET reported_model = EXCLUDED.reported_model,
                              suggested_infra_type_id = EXCLUDED.suggested_infra_type_id
                RETURNING (xmax = 0) AS inserted
            `;
            const upsertRes = await this.modelMismatchRepository.execute(upsertSql, [infraItemId, reportedModel ?? null, suggestedInfraTypeId ?? null]);
            const inserted = Array.isArray(upsertRes) && upsertRes[0]?.inserted === true;
            this.info(`detectAndPersist: infraItemId:${infraItemId} mismatch ${inserted ? 'detected' : 'updated'} expected:${expectedCompatible} reported:${reportedCompatible}`);

            if (inserted) {
                await this.cloudEvent.createModelMismatchAlarm(infra, {
                    reportedModel,
                    suggestedInfraTypeId,
                    suggestedModelName: suggested?.infraType,
                    suggestedTipDeviceType: suggested?.tipDeviceType,
                }, identityId);
            }
        } catch (e) {
            this.error(`detectAndPersist: infraItemId:${infraItemId ?? 'unknown'} Error: `, e);
        }
    }

    /**
     * Delete the mismatch row for an Infrastructure if one exists, and emit a
     * "Model Mismatch Cleared" CloudEvent. Safe to call when no row exists.
     *
     * Called from detectAndPersist when reported aligns with configured, and from
     * the SKU-change flow (SW-6528) after a successful model correction.
     */
    async clear(infraItemId: number, infra?: unknown, identityId = 'CAPABILITIES'): Promise<void> {
        try {
            if (!infraItemId) return;

            const existing = await this.modelMismatchRepository.findOne({where: {infraItemId}});
            if (!existing) return;

            await this.modelMismatchRepository.deleteById(infraItemId);
            this.info(`clear: infraItemId:${infraItemId} mismatch row removed`);

            const infraData = infra ?? await this.infrastructureRepository.findOne({where: {infraItemId, isActive: true}});
            if (infraData) {
                await this.cloudEvent.createModelMismatchAck(infraData, identityId);
            }
        } catch (e) {
            this.error(`clear: infraItemId:${infraItemId} Error: `, e);
        }
    }
}
