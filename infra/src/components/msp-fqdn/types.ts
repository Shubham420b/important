export interface FQDN_URL {
    RTTY_URL: string;
    CERT_URL: string;
    RTTY_PORT: number;
    isShasta: boolean;
    rootOrg: {
        orgId: number,
        orgTypeId: number
    }
}
