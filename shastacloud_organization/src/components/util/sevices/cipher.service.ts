/***
 *
 * Service class for Encryption and Decription
 * @file cipher.service.ts
 * @description Encrypting and Decrypting API Key.
 * @author Parth Patel
 * @since 24 July 2024
 */

import { BindingScope, ContextTags, inject, injectable } from "@loopback/core";
import { BaseLogger } from "../../../logging";
import { UtilBindings } from "../keys";
import { CipherConfig } from "../types";

const crypto = require("crypto");

@injectable({tags: {[ContextTags.KEY]: UtilBindings.CIPHER_HANDLER}, scope: BindingScope.SINGLETON })
export class CipherHandler extends BaseLogger {
  constructor(
    @inject(UtilBindings.CIPHER_CONFIG) private config: CipherConfig
  ) {
    super( {method: 'cipher', identifier: 'Cipher'})
  }

  encrypt(str: string, identityId: string = "unknown") {
	try {
		let cipher = crypto.createCipheriv(this.config.ALGORITHM, this.config.AES_KEY_BUFFER, this.config.AES_IV_BUFFER);
		let encrypted = cipher.update(str);
		encrypted = Buffer.concat([encrypted, cipher.final()]);
		return encrypted.toString("hex");	
	} catch (e) {
		this.error(`encrypt: [${identityId}]: `,e)	
        throw e;
	}
  }

  decrypt(str: string, identityId: string = "unknown") {
	try {
		let encryptedText = Buffer.from(str, "hex");
		let decipher = crypto.createDecipheriv(this.config.ALGORITHM, this.config.AES_KEY_BUFFER, this.config.AES_IV_BUFFER);
		let decrypted = decipher.update(encryptedText);
		decrypted = Buffer.concat([decrypted, decipher.final()]);
		return decrypted.toString();
	} catch (e) {
		this.error(`decrypt: [${identityId}]: `,e)	
        throw e;
	}
    
  }

  generateApiKey(stringLength: number, identityId: string = "unknown") {
	try {
		return this.encrypt(crypto.randomBytes(stringLength || this.config.STRING_LENGTH).toString("hex"), identityId);
	} catch (e) {
		this.error(`generateApiKey: [${identityId}]: `,e)
        throw e;
	}
  }

  getDecryptedAPIKey(str:string, identityId: string = "unknown"){
	try {
		return this.decrypt(str, identityId);
	} catch (e) {
		this.error(`getDecryptedAPIKey: [${identityId}]: `,e)
        throw e;
	}
  }
}
