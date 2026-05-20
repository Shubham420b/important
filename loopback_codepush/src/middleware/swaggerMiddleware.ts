import { FindRoute, Middleware, Request, SequenceActions } from "@loopback/rest";
import { PGErrorCodeMapping } from "../global";
import { APIClientBindings, MetricAPICollector, APIHeaders, APIInfo, MetricsBindings } from "../components";
import { AuthenticationBindings } from "@loopback/authentication";

/***
 * 
 * 
 * @file swaggerMiddleware.ts
 * @description Middleware for Swagger UI Protection
 * @author Ajay Kumawat
 * @since 16 Nov 2022
 */
let findRoute: FindRoute | null = null;
let apiCollector: MetricAPICollector | null = null;

const allowedOrigin = process.env?.ALLOWED_ORIGINS?.split(',')?.map((item) => item.trim())
const BASE_URL = process.env?.BASE_URL ?? '';
export const swaggerMiddle: Middleware = async (middlewareCtx, next) => {
    const startTime = new Date().getTime();
    const { request, response } = middlewareCtx;
    const apiInfo: APIInfo = {
        method: request.method,
        url: request.url,
        os: Util.currentOS(request.headers),
        browser: Util.currentBrowser(request.headers)
    };
    let currentUser:IdentityContext = {} as IdentityContext;
    if(findRoute == null){
        findRoute = await middlewareCtx.getBinding(SequenceActions.FIND_ROUTE).getValue(middlewareCtx);
    }
    if(!apiCollector){
        apiCollector = await middlewareCtx.get(MetricsBindings.API_COLLECTOR)
    }
    try {

        const origin = request?.headers['origin'];
        if(origin && allowedOrigin){
            if(allowedOrigin.includes(origin)){
               response.set('Access-Control-Allow-Origin', origin);
            }else if(!origin.startsWith('http://localhost') && !BASE_URL.startsWith(origin)){
               console.log(`${Util.formatDate(new Date())} ${process.env.NODE_ENV} error ${apiInfo.os} ${apiInfo.browser} ${apiInfo.method} ${apiInfo.url} -- JWT user:${'unknown'}: origin `,origin)
               return response.sendStatus(403)
            }
        }

        if (request.url.includes('/explorer/')) {
            let cred = extractCredentials(request)
            if (cred.valid == false) {
                response.set('WWW-Authenticate', `Basic`)
                Util.throwCustomError(401, cred.message, ErrorCode.NOT_AUTHORIZED)
            }
        } else {
            response.removeHeader('WWW-Authenticate')
        }
        let _headers: APIHeaders = {};
        if (request?.headers['session-id'])
            _headers.sessionId = parseInt(request?.headers['session-id'] as string) || 0;
        if (
            request?.headers?.authorization &&
            request?.headers?.authorization.split(' ')[0] === 'Bearer'
        ) {
            _headers.token = request.headers.authorization.split(' ')[1] as string;
        }
        middlewareCtx.bind(APIClientBindings.HEADERS).to(_headers);
        middlewareCtx.bind(APIClientBindings.API_INFO).to(apiInfo);
        const result = await next();
        currentUser = (await middlewareCtx.get(AuthenticationBindings.CURRENT_USER, { optional: true }) || {}) as IdentityContext;
        return result;
    } catch (err) {
        currentUser = (await middlewareCtx.get(AuthenticationBindings.CURRENT_USER, { optional: true }) || {}) as IdentityContext;
        const prefix = `${apiInfo?.os} ${apiInfo?.browser} ${apiInfo?.method} ${apiInfo?.url} -- ${currentUser?.tokenType} user:${currentUser?.identityId}`
        apiCollector.errorWithPrefix(prefix,err)
        err = Util.mapErrorMessage(err)
        let errorObject: any = Util.getInternalError(err)
        const _pgError: any = PGErrorCodeMapping[errorObject?.code || errorObject?.errorCode]
        if (_pgError) {
            errorObject.message = ErrorMessage.DB_DOWN
            errorObject.code = _pgError.code
        }
        response.status(errorObject.statusCode || 500);
        if (typeof errorObject.code == 'number') {
            errorObject.code = `0x${errorObject.code.toString(16).toUpperCase()}`
            errorObject.message = `${errorObject.message.trim()} (Error code: ${errorObject.code})`
        } else if (Util.isNumeric(errorObject.code)) {
            errorObject.code = `0x${Number(errorObject.code).toString(16).toUpperCase()}`
            if (!errorObject.message.includes(errorObject.code))
                errorObject.message = `${errorObject.message.trim()} (Error code: ${errorObject.code})`
        }
        else {
            if (!errorObject.message.includes(errorObject.code.toString()))
                errorObject.message = `${errorObject.message.trim()} (Error code: ${errorObject.code})`
        }
        apiCollector.errorWithPrefix(prefix,errorObject)
        return response.send({
            error: errorObject
        });
    }
    finally {
        const route = findRoute(request)
        if(route?.spec?.tags && route?.spec?.tags?.length > 0 && route?.spec?.tags[0] === 'APIs'){
            const prefix = currentUser ? `${apiInfo?.os} ${apiInfo?.browser} ${route?.verb} ${apiInfo.url} -- ${currentUser?.tokenType} user:${currentUser?.identityId}`: ''
            const avgDurationMs = new Date().getTime() - startTime;
            apiCollector.debugWithPrefix(prefix,`api_response_ms: ${avgDurationMs}`)
            apiCollector.add({name: route.path, method: route.verb, avg_duration_ms: avgDurationMs });
        }
    }
};
function extractCredentials(request: Request): BasicAuth {
    var basicAuth: BasicAuth = { valid: false, message: '', username: '', password: '' }
    if (!request.headers.authorization) {
        basicAuth.message = "Authorization header not found."
        return basicAuth
    }

    const authHeaderValue = request.headers.authorization ? request.headers.authorization : '';

    if (!authHeaderValue.startsWith('Basic')) {
        basicAuth.message = "Authorization header is not of type 'Basic'."
        return basicAuth
    }

    //split the string into 2 parts. We are interested in the base64 portion
    const parts = authHeaderValue.split(' ');
    if (parts.length !== 2) {
        basicAuth.message = "Authorization header value has too many parts. It must follow the pattern: 'Basic xxyyzz' where xxyyzz is a base64 string."
        return basicAuth
    }
    const encryptedCredentails = parts[1];

    // decrypt the credentials. Should look like :   'username:password'
    const decryptedCredentails = Buffer.from(
        encryptedCredentails,
        'base64',
    ).toString('utf8');

    //split the string into 2 parts
    const decryptedParts = decryptedCredentails.split(':');

    if (decryptedParts.length !== 2) {
        basicAuth.message =
            `Authorization header 'Basic' value does not contain two parts separated by ':'.`
        return basicAuth
    }

    basicAuth.username = decryptedParts[0],
        basicAuth.password = decryptedParts[1]
    basicAuth.valid = false;

    if (basicAuth.username === process.env.SWAGGER_USER && basicAuth.password === process.env.SWAGGER_PASSWORD) {
        basicAuth.valid = true
    }

    return basicAuth

}

interface BasicAuth {
    valid: Boolean,
    message: string,
    username: string,
    password: string
}