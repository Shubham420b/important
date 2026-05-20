import {BindingScope, ContextTags, inject, injectable} from '@loopback/core';
import {PkiBindings} from '../keys';
import {DeviceConfig, PkiRoute} from '../types';
import {BaseLogger} from '../../../logging';
import axios, {AxiosInstance} from 'axios';
import {CERT_TIMEOUT} from '../../../utils/error';

const CDS_MAX_RETRIES = 2;
const CDS_RETRY_BASE_MS = 1000;

@injectable({tags: {[ContextTags.KEY]: PkiBindings.CDS_SERVICE}, scope: BindingScope.SINGLETON})
export class CdsService extends BaseLogger {
    private client: AxiosInstance;
    private baseUrl: string;
    private apiKey: string;

    constructor(
        @inject(PkiBindings.ROUTE) private route: PkiRoute,
        @inject(PkiBindings.APIKEY) private apiKeyValue: string,
    ) {
        super({method: 'cdsService', identifier: 'pki-cds-service'});
        this.baseUrl = this.route.CDS;
        this.apiKey = this.apiKeyValue;

        this.client = axios.create({
            baseURL: this.baseUrl,
            headers: {
                'X-API-Key': this.apiKey,
                'Content-Type': 'application/json',
            },
            timeout: CERT_TIMEOUT,
        });
    }

    async createDevice(device: {
        mac_address: string;
        controller_endpoint: string;
        metadata?: string;
    }): Promise<DeviceConfig> {
        this.info(`Creating device: ${device.mac_address}`);
        const res = await this.client.post(`/v1/devices`, device);
        return res.data;
    }

    async getDevice(mac: string): Promise<DeviceConfig> {
        this.info(`Fetching device: ${mac}`);
        try {
            const res = await this.client.get(`/v1/devices/${mac}`);
            return res.data;
        } catch (error: any) {
            if (error.response?.status === 404) {
                throw new Error(`Device with MAC ${mac} not found`);
            }
            throw error;
        }
    }

    async updateDevice(mac: string, update: {
        controller_endpoint?: string;
        metadata?: string;
    }): Promise<DeviceConfig> {
        this.info(`Updating device: ${mac}`);
        try {
            const res = await this.client.put(`/v1/devices/${mac}`, update);
            return res.data;
        } catch (error: any) {
            if (error.response?.status === 404) {
                throw new Error(`Device with MAC ${mac} not found`);
            }
            throw error;
        }
    }

    async transferDevice(mac: string, payload: {
        organization_id: string
    }): Promise<DeviceConfig> {
        this.info(`Transferring device: ${mac} to new organization: ${payload.organization_id}`);
        try {
            const res = await this.client.post(`/v1/devices/${mac}/transfer`, payload);
            return res.data;
        } catch (error: any) {
            if (error.response?.status === 404) {
                throw new Error(`Device with MAC ${mac} not found`);
            }
            throw error;
        }
    }

    async listDevices(): Promise<DeviceConfig[]> {
        this.info(`Listing all devices`);
        const res = await this.client.get(`/v1/devices`);
        return res.data.devices;
    }

    async deleteDevice(mac: string): Promise<{message: string}> {
        this.info(`Deleting device: ${mac}`);
        const res = await this.client.delete(`/v1/devices/${mac}`);
        return res.data;
    }

    /**
     * Transfers a device to the given organization and updates its controller endpoint.
     * If the device doesn't exist in CDS, creates it instead.
     * Retries on transient errors (timeouts, 5xx, 429).
     *
     * @returns true if the device was validated, false otherwise
     */
    async provisionDevice(mac: string, organizationId: string, controllerEndpoint: string, logPrefix: string): Promise<boolean> {
        const registered = await this.transferWithRetry(mac, organizationId, controllerEndpoint, logPrefix);
        if (!registered) return false;

        return this.updateWithRetry(mac, controllerEndpoint, logPrefix);
    }

    private async transferWithRetry(mac: string, organizationId: string, controllerEndpoint: string, logPrefix: string): Promise<boolean> {
        for (let attempt = 1; attempt <= CDS_MAX_RETRIES; attempt++) {
            try {
                await this.transferDevice(mac, {organization_id: organizationId});
                this.info(`${logPrefix} CDS provisioning: transfer successful (attempt ${attempt})`);
                return true;
            } catch (error: any) {
                if (this.isNotFoundError(error)) {
                    return this.createDeviceFallback(mac, controllerEndpoint, logPrefix);
                }
                if (this.isTransientError(error) && attempt < CDS_MAX_RETRIES) {
                    this.info(`${logPrefix} CDS provisioning: transfer transient error on attempt ${attempt}/${CDS_MAX_RETRIES}, retrying...`);
                    await new Promise(r => setTimeout(r, CDS_RETRY_BASE_MS * attempt));
                    continue;
                }
                this.error(`${logPrefix} CDS provisioning: transfer failed (attempt ${attempt}/${CDS_MAX_RETRIES})`, error);
                return false;
            }
        }
        return false;
    }

    private async updateWithRetry(mac: string, controllerEndpoint: string, logPrefix: string): Promise<boolean> {
        for (let attempt = 1; attempt <= CDS_MAX_RETRIES; attempt++) {
            try {
                await this.updateDevice(mac, {controller_endpoint: controllerEndpoint});
                this.info(`${logPrefix} CDS provisioning: update successful (attempt ${attempt})`);
                return true;
            } catch (error: any) {
                if (this.isTransientError(error) && attempt < CDS_MAX_RETRIES) {
                    this.info(`${logPrefix} CDS provisioning: update transient error on attempt ${attempt}/${CDS_MAX_RETRIES}, retrying...`);
                    await new Promise(r => setTimeout(r, CDS_RETRY_BASE_MS * attempt));
                    continue;
                }
                this.error(`${logPrefix} CDS provisioning: update failed (attempt ${attempt}/${CDS_MAX_RETRIES})`, error);
                return false;
            }
        }
        return false;
    }

    private async createDeviceFallback(mac: string, controllerEndpoint: string, logPrefix: string): Promise<boolean> {
        this.info(`${logPrefix} CDS provisioning: device not found, creating new mapping`);
        for (let attempt = 1; attempt <= CDS_MAX_RETRIES; attempt++) {
            try {
                await this.createDevice({mac_address: mac, controller_endpoint: controllerEndpoint});
                this.info(`${logPrefix} CDS provisioning: device created (attempt ${attempt})`);
                return true;
            } catch (createError: any) {
                if (this.isTransientError(createError) && attempt < CDS_MAX_RETRIES) {
                    this.info(`${logPrefix} CDS provisioning: create transient error on attempt ${attempt}/${CDS_MAX_RETRIES}, retrying...`);
                    await new Promise(r => setTimeout(r, CDS_RETRY_BASE_MS * attempt));
                    continue;
                }
                this.error(`${logPrefix} CDS provisioning: createDevice failed (attempt ${attempt}/${CDS_MAX_RETRIES})`, createError);
                return false;
            }
        }
        return false;
    }

    private isNotFoundError(error: any): boolean {
        return error instanceof Error && error?.message?.includes('not found');
    }

    private isTransientError(error: any): boolean {
        if (error?.code === 'ECONNABORTED' || error?.code === 'ETIMEDOUT' || error?.message?.includes('timeout')) return true;
        const status = error?.response?.status;
        return status !== undefined && (status === 429 || status >= 500);
    }

    private normalizeMac(mac: string): string {
        let cleaned = mac.trim().toUpperCase().replace(/[^A-F0-9]/g, '');
        if (cleaned.length !== 12) {
        throw new Error(`Invalid MAC address: ${mac}`);
        }
        return cleaned.match(/.{1,2}/g)!.join(':');
    }

}
