export interface FQDN_URL {
    ASB_SERVER: string;
    ASB_PORT: number,
    isShasta: boolean;
    rootOrg: {
        orgId: number,
        orgTypeId: number
    }
}
