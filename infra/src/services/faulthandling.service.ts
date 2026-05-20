/***
 *
 * Service class for Fault Handling of other dependent external service
 * @file faulthandling.service.ts
 * @description Maintain running status of other dependent service like tip provision , organization etc.
 * @author Ajay Kumawat
 * @since 18 Jan 2023
 */
import {inject} from "@loopback/core";

import {BaseLogger} from "../logging";

export const SERVICETAG = {
    ORG: 'Organization',
    VENUE: 'Venue',
    INFRA: 'Infra',
    NETWORK: 'Network',
    TIP_AUTH: 'Tip Auth',
    TIP_PROV: 'Tip Provision',
    TIP_GTW: 'Tip Gateway',
    AUTH0: 'Auth0',
    TIPCERT_AUTH : 'TipCert Auth'
}
const FaultStatusMessage = {
    UP: 'Up',
    DOWN: 'Down',
    OTHER: 'Something went wrong'
}
export interface FaultStatus {
    running: boolean,
    status: string,
    lastUpTime?: number,
}
interface FaultItem {
    name: string,
    status: FaultStatus,
}
export class FaultHandler extends BaseLogger {
    items: Map<string, FaultItem>
    constructor() {
        super({
            method:'fault',
            identifier:'FaultHandler',
            url:"URL//"
        })
        this.items = new Map()
        this.init()
    }

    async init() {
        try {
            this.onQueue(SERVICETAG.AUTH0, {running: true, status: FaultStatusMessage.UP})
            this.onQueue(SERVICETAG.ORG, {running: true, status: FaultStatusMessage.UP})
            this.onQueue(SERVICETAG.TIP_AUTH, {running: true, status: FaultStatusMessage.UP})
            this.onQueue(SERVICETAG.TIP_PROV, {running: true, status: FaultStatusMessage.UP})
            this.onQueue(SERVICETAG.TIP_GTW, {running: true, status: FaultStatusMessage.UP})
            this.onQueue(SERVICETAG.TIPCERT_AUTH, {running: true, status: FaultStatusMessage.UP})
        } catch (e) {

        }
    }
    onQueue(name: string, faultStatus: FaultStatus) {
        try {
            if (!name) {
                return
            }
            var faultItem: FaultItem = {name: name, status: faultStatus}
            this.items.set(name, faultItem)
        } catch (e) {
            this.error(`onQueue: name: [${name}], Error: ${e}`)
        }
    }
    status(name: string): FaultStatus {
        var faultStatus: FaultStatus = {running: false, status: FaultStatusMessage.OTHER}
        try {
            if (!name) {
                return faultStatus
            }
            const faultItem: FaultItem | undefined = this.items.get(name)
            if (!faultItem) {
                return faultStatus
            }
            return faultItem.status
        } catch (e) {
            this.error(`status: name: [${name}], Error: ${e}`)
            return faultStatus
        }
    }
}
export class BatchFaultHandler {
    items: Map<string, FaultItem>
    constructor() {
        this.items = new Map()
        this.init()
    }

    async init() {
        try {
            this.onQueue(SERVICETAG.AUTH0, {running: true, status: FaultStatusMessage.UP})
            this.onQueue(SERVICETAG.ORG, {running: true, status: FaultStatusMessage.UP})
            this.onQueue(SERVICETAG.TIP_AUTH, {running: true, status: FaultStatusMessage.UP})
            this.onQueue(SERVICETAG.TIP_PROV, {running: true, status: FaultStatusMessage.UP})
            this.onQueue(SERVICETAG.TIP_GTW, {running: true, status: FaultStatusMessage.UP})
            this.onQueue(SERVICETAG.TIPCERT_AUTH, {running: true, status: FaultStatusMessage.UP})
        } catch (e) {

        }
    }set(name: string, running: boolean = false) {
        try {
            if (!name) {
                return
            }
            var faultItem: FaultItem = {name: name, status: {running: running, status: running ? FaultStatusMessage.UP : FaultStatusMessage.DOWN}}
            this.items.set(name, faultItem)
        } catch (e) {
        }
    }
    onQueue(name: string, faultStatus: FaultStatus) {
        try {
            if (!name) {
                return
            }
            var faultItem: FaultItem = {name: name, status: faultStatus}
            this.items.set(name, faultItem)
        } catch (e) {
        }
    }
    status(name: string): FaultStatus {
        var faultStatus: FaultStatus = {running: false, status: FaultStatusMessage.OTHER}
        try {
            if (!name) {
                return faultStatus
            }
            const faultItem: FaultItem | undefined = this.items.get(name)
            if (!faultItem) {
                return faultStatus
            }
            return faultItem.status
        } catch (e) {
            return faultStatus
        }
    }
    async statusTipAuth() {
        var tipProvAuthFault: FaultStatus = faultHandler.status(SERVICETAG.TIP_AUTH)
        if (!tipProvAuthFault.running) {
            return {
                error: {
                    statusCode: 503,
                    message: ErrorMessage.TIP_AUTH_DOWN,
                    code: ErrorCode.TIP_AUTH_DOWN
                },
                data: null
            }
        } else {
            tipProvAuthFault = this.status(SERVICETAG.TIP_AUTH)
            if (!tipProvAuthFault.running) {
                return {
                    error: {
                        statusCode: 503,
                        message: ErrorMessage.TIP_AUTH_DOWN,
                        code: ErrorCode.TIP_AUTH_DOWN
                    },
                    data: null
                }
            } else {
                return {data: tipProvAuthFault, error: null}
            }
        }
    }
    async statusTipCertAuth() {
        var tipCertAuthFault: FaultStatus = faultHandler.status(SERVICETAG.TIPCERT_AUTH)
        if (!tipCertAuthFault.running) {
            return {
                error: {
                    statusCode: 503,
                    message: ErrorMessage.TIPCERT_AUTH_DOWN,
                    code: ErrorCode.TIPCERT_AUTH_DOWN
                },
                data: null
            }
        } else {
            tipCertAuthFault = this.status(SERVICETAG.TIPCERT_AUTH)
            if (!tipCertAuthFault.running) {
                return {
                    error: {
                        statusCode: 503,
                        message: ErrorMessage.TIPCERT_AUTH_DOWN,
                        code: ErrorCode.TIPCERT_AUTH_DOWN
                    },
                    data: null
                }
            } else {
                return {data: tipCertAuthFault, error: null}
            }
        }
    }
    async statusTipProv() {
        const tipProvAuthFaultRes: any = await this.statusTipAuth()
        if (tipProvAuthFaultRes.error) {
            throw tipProvAuthFaultRes
        } else {
            var tipProvFault: FaultStatus = faultHandler.status(SERVICETAG.TIP_PROV)
            if (!tipProvFault.running) {
                throw {
                    error: {
                        statusCode: 503,
                        message: ErrorMessage.TIP_PROV_DOWN,
                        code: ErrorCode.TIP_PROV_DOWN
                    },
                    data: null
                }
            } else {
                tipProvFault = this.status(SERVICETAG.TIP_PROV)
                if (!tipProvFault.running) {
                    throw {
                        error: {
                            statusCode: 503,
                            message: ErrorMessage.TIP_PROV_DOWN,
                            code: ErrorCode.TIP_PROV_DOWN
                        },
                        data: null
                    }
                } else {
                    return {error: null, data: tipProvFault}
                }
            }
        }
    }
    async statusTipGTW() {
        const tipProvAuthFaultRes: any = await this.statusTipAuth()
        if (tipProvAuthFaultRes.error) {
            throw tipProvAuthFaultRes
        } else {
            var tipProvGTWFault: FaultStatus = faultHandler.status(SERVICETAG.TIP_GTW)
            if (!tipProvGTWFault.running) {
                throw {
                    error: {
                        statusCode: 503,
                        message: ErrorMessage.TIP_GTW_DOWN,
                        code: ErrorCode.TIP_GTW_DOWN
                    },
                    data: null
                }
            } else {
                tipProvGTWFault = this.status(SERVICETAG.TIP_GTW)
                if (!tipProvGTWFault.running) {
                    throw {
                        error: {
                            statusCode: 503,
                            message: ErrorMessage.TIP_GTW_DOWN,
                            code: ErrorCode.TIP_GTW_DOWN
                        },
                        data: null
                    }
                } else {
                    return {error: null, data: tipProvGTWFault}
                }
            }
        }
    }
    async statusFaultTip() {
        await this.statusTipProv()
        await this.statusTipGTW()
    }
    setFaultTip(err: any) {
        try {
            let errorValue = err?.error || err
            let code = Util.extractErrorCode(errorValue)
            if (code == ErrorCode.TIP_AUTH_DOWN ||
                code == (ErrorCode.TIP_AUTH_DOWN + ErrorCode.TIP_AUTH_OFFSET) ||
                code == (ErrorCode.TIP_AUTH_DOWN + ErrorCode.TIP_PROV_OFFSET) ||
                code == (ErrorCode.TIP_AUTH_DOWN + ErrorCode.TIP_GTW_OFFSET)) {
                this.set(SERVICETAG.TIP_AUTH)
            } else if (code == ErrorCode.TIP_PROV_DOWN ||
                code == (ErrorCode.TIP_PROV_DOWN + ErrorCode.TIP_PROV_OFFSET)) {
                this.set(SERVICETAG.TIP_PROV)
            } else if (code == ErrorCode.TIP_GTW_DOWN ||
                code == (ErrorCode.TIP_GTW_DOWN + ErrorCode.TIP_GTW_OFFSET)) {
                this.set(SERVICETAG.TIP_GTW)
            }
        } catch (e) {

        }

    }

}
