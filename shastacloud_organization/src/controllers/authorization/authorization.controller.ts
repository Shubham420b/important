/***
 * 
 * Controller class for login
 * @file login.controller.ts
 * @description To get access-token.
 * @author Ajay Kumawat
 * @since 08 May 2023
 */

import { authenticate, AuthenticationBindings } from '@loopback/authentication';
import { inject } from '@loopback/core';
import {
    post
} from '@loopback/rest';


export class AuthController {
    @authenticate({strategy: 'auth0-jwt', options: {scopes: []}})
    @post('/identity/authorize')
    authorize(
        @inject(AuthenticationBindings.CURRENT_USER,{optional:true})
        currentUser: any = {}
    ): any {
        return Util._objectWithoutProperties(currentUser,['method','url','os','browser','validateSession','getPermissionId'])    
    }
}
