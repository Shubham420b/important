export interface TokenResponse {
    access_token: string;
    expires_in: number;
    refresh_token?: string;
    token_type: string;
}
export interface Creds {
    userId: string;
    password: string;
}
export interface TipRoute {
    INVENTORY: string;
    VENUE: string;
    DEVICE: string;
    ENTITY: string;
    CERTIFICATE: string;
    TRANSFER: string;
    AUTH: string;
    DEVICEMODEL: string;
    CERTAUTH: string;
    GATEWAY: string;
}
