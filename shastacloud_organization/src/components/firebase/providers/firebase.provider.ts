import {Provider, inject, BindingScope, bind, ContextTags} from '@loopback/core';
import * as admin from 'firebase-admin';
import { FirebaseAdmin, FirebaseConfig } from '../types';
import { FirebaseBindings } from '../keys';

/**
 * This provider initializes and provides the Firebase Admin SDK instance.
 */

@bind({
    tags: { [ContextTags.KEY]: FirebaseBindings.FIREBASE },
    scope: BindingScope.SINGLETON,
})

export class FirebaseProvider implements Provider<FirebaseAdmin> {
    private firebaseApp: FirebaseAdmin | null = null;
    
    constructor(@inject(FirebaseBindings.CONFIG) public config: FirebaseConfig) {
        this.firebaseApp = admin.initializeApp({
            credential: admin.credential.cert(config as admin.ServiceAccount),
        });

        console.log('Firebase initialized successfully');
    }
    
    value(): FirebaseAdmin {
        // if (!this.firebaseApp) {
        //     this.initializeFirebase();
        // }
        return this.firebaseApp!;
    }
}
