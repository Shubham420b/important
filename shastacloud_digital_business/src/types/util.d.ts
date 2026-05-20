
export declare global {
  ///<reference path="../util/index.ts" />
  namespace Util {
    function throwCustomError(statusCode: number, message: string, errorCode: number): void
    function throwError(statusCode: number, message: string): void
    function throwAuth0Error(err: any): void
    function getAuth0Error(err: any): customErrorBody
    function throwInternalError(err: any): void
    function getInternalError(err: any): customErrorBody
    function decodeToken(token: any): any
    function accessToken(req: Request): string
    function getAuthIdentityId(token: any): string | null
    function shrinkString(val: string): string
    function getRandomInt(min: number, max: number): number
    function _objectWithoutProperties(obj: any, keys: Array<string>): any
    function _objectWithProperties(obj: any, keys: Array<string>): any
    function getHierarchyFilter(where: object, fields: object, relation: string, cLevel: number): any
    function isValidPhone(phoneNumber: string): any
    function convertMultipleSpace(data: any): any
    function currentBrowser(headers: any): string
    function currentOS(headers: any): string
    function extractErrorMessage(err: any): string
    function buildErrorMessage(message: any, statusCode: number): string
    function extractErrorCode(err: any): any
    function extractStatusCode(err: any): any
    function extractStatusCodeWithAnyType(err: any): any
    function isHttpError(err: any): boolean
    function getTipAuthError(err: any): customErrorBody
    function mapErrorMessage(err: any): any
    function extractString(val: any, spit: string = '/'): string
    function stringifyError(err: any): any
    function isNumeric(str: any): boolean
    function getGithubError(err: any): customErrorBody
    function getTipGTWError(err: any): customErrorBody
    function validatVenueName(name: string): boolean
    function getOrgError(err: any): customErrorBody
    function getVenueError(err:any): customErrorBody
    function getFreshdeskError(err: any): customErrorBody
    function throwFreshdeskError(err: any): void
    function _objectWithoutUndefined(obj: any, keys: Array<string>): any
    function formatDate(date: Date): string
    function extractKafkaPayload(kafkaMessageString: string): any
    function toArray(data: string, isNumber: boolean = true): any

    function getPermissionId(session_id: number = 0, orgs: {orgId: number}[] = []): number | void
    function sessionId(req: Request): number
    function converPermissionToJson(list: string[]): object

    function vfunForSession(this: any, sessionId: number): number | void
    function vfunForPermission(this: any, sessionId: number): number | void

    const emailVerify: any
    const codeList: any
    const EError: string[]
  }
}
