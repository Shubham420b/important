import { UtilBindings } from "./keys"
import { CipherConfig } from "./types";

export const ConfigMap = {
    /**
     * Configuration for Cipher encryption and decryption
     * 
     * It is mandatory to provide AES_KEY and AES_IV environment variables.
     * 
     * @param {Object} [options] - Optional configuration
     * @property {string} [options.ALGORITHM=aes-256-cbc] - Algorithm to use for Cipher
     * @property {Buffer} [options.AES_KEY_BUFFER] - AES key as a Buffer
     * @property {Buffer} [options.AES_IV_BUFFER] - AES IV as a Buffer
     * @property {number} [options.STRING_LENGTH=32] - Length of the string to be encrypted
     * 
     * @returns {CipherConfig} - Cipher configuration
     */
    [UtilBindings.CIPHER_CONFIG.key]: (options?: {}): CipherConfig => {
        return {
            ALGORITHM: "aes-256-cbc",
            AES_KEY_BUFFER: Buffer.from(process.env.AES_KEY!, "hex"),
            AES_IV_BUFFER: Buffer.from(process.env.AES_IV!, "hex"),
            STRING_LENGTH: 32,
            ...options
        }
    },   
}
