import {inject, BindingScope, injectable, bind, ContextTags} from '@loopback/core';
import { FirebaseBindings } from '../keys';
import { FirebaseAdmin } from '../types';
import { BaseLogger } from '../../../logging';

@bind({
    tags: { [ContextTags.KEY]: FirebaseBindings.NOTIFICATION_HANDLER },
    scope: BindingScope.SINGLETON,
})

export class NotificationHandler extends BaseLogger {
    constructor(
        @inject(FirebaseBindings.FIREBASE) 
        private firebaseApp: FirebaseAdmin,
    ) {
        super({method: 'firebase', identifier: 'notification-handler'})
    }

    async sendPushNotification(
        deviceTokens: string[], 
        title: string, 
        body: string, 
        data: { [attribute: string]: any }
        
    ): Promise<void> {
        if (!deviceTokens.length) {
            this.warn("No device tokens provided.");
            return;
        }

        const formattedData: { [key: string]: string } = {};
        for (const key in data) {
            if (data[key] != undefined) {
                formattedData[key] = typeof data[key] == "object" ? JSON.stringify(data[key]) : String(data[key]);
            }
        }

        const message = {
            notification: { title, body },
            data: formattedData,
            tokens: deviceTokens,
        };

        this.debug("Final Firebase Payload:", JSON.stringify(message));
        try {
            const response = await this.firebaseApp.messaging().sendEachForMulticast(message);
            this.info(`Notification sent. Success: ${response.successCount}, Failures: ${response.failureCount}`);
    
            if (response.failureCount > 0) {
                const failedTokens: string[] = [];
        
                response.responses.forEach((res, index) => {
                    if (!res.success && index < deviceTokens.length) { 
                        this.debug(`Failed to send notification to ${deviceTokens[index]}: [${res.error?.code}]`, res.error?.message);
                        failedTokens.push(deviceTokens[index]);
                    }
                });
        
                this.debug(`Summary: ${failedTokens.length} device tokens failed.`);
            } else {
                this.info("All notifications sent successfully.");
            }
    
            // return response.responses.map((res, i) => (res.success ? deviceTokens[i] : null)).filter(Boolean) as string[];
        } catch (error) {
            console.error("Error sending notifications:", error);
            throw error;
        }
    }
    


}
