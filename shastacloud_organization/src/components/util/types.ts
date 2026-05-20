
export interface CipherConfig {
    ALGORITHM: string,
    AES_KEY_BUFFER: Buffer,
    AES_IV_BUFFER: Buffer
    STRING_LENGTH: number
}

export interface RetryOptions {
    waitingPeriodMS?: number | number[],
    maxRetry?: number,
    retryHandler?: Function,
    tag?: string,
    invokeErrorMode?: 'throw' | 'wrapped'
}

export interface TokenResponse {
    access_token: string;
    expires_in: number;
    refresh_token?: string;
    token_type: string;
    [key: string]: any; // Allow additional properties
}