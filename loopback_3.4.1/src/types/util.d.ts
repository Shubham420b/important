
export declare global {
    namespace Util {
        function throwError(statusCode: number, message: string):void
        function throwCustomError(statusCode: number, message: string, errorCode: number): void
        function getHierarchyFilter(where: object, fields: object, relation: string, cLevel: number): any
        function isNumeric(str: any): boolean
        function getTipError(err: any):customErrorBody
        function throwTipError(err: any): void
        function getTipAuthError(err: any): customErrorBody
        function throwAuth0Error(err: any): void
        function getAuth0Error(err: any): customErrorBody
        function getOrgError(err: any): customErrorBody
        function throwInternalError(err: any): void
        function formatDate(date: Date): string
        function getInternalError(err: any): customErrorBody
        function decodeToken(token: any): any
        function accessToken(req: Request): string
        function getAuthIdentityId(token: any): any
        function shrinkString(val: string): string        
        function getRandomInt(min: number, max: number): number
        function _objectWithoutProperties(obj: any, keys: Array<string>): any
        function _objectWithProperties(obj: any, keys: Array<string>): any
        function _objectWithoutUndefined(obj: any, keys: Array<string>): any
        function convertMultipleSpace(data: any): any
        function validatVenueName(name: string): any
        function currentBrowser(headers: any): string
        function currentOS(headers: any): string
        function extractErrorMessage(err: any): any
        function buildErrorMessage(message: any, statusCode: number): string
        function extractErrorCode(err: any): any
        function extractStatusCode(err: any): any
        function extractStatusCodeWithAnyType(err: any): any
        function isHttpError(err: any): boolean
        function mapErrorMessage(err: any): any
        function extractString(val: any, spit: string = '/'): any
        function stringifyError(err: any): string
        function getInfraError(err: any): customErrorBody
        function getVenueError(err: any): customErrorBody
        function processDate(startDate: string, endDate: string, offset: number, fillGap: boolean = false, realTime: boolean = false): any
        function processDateWithInputEndDate(startDate: string, endDate: string, offset: number, fillGap: boolean = false, realTime: boolean = false): any
        function getDatesWithDaysGap(offset: number, days: number, utcWithTime: boolean = false): any
        function processDatewithGraph(startDate: string, endDate: string, offset: number, fillGap: boolean = false, realTime: boolean = false): any
        function getTipGTWError(err: any): customErrorBody
        function toArray(data: string, isNumber: boolean = true, toLowerCase: boolean = false): any
        function extractKafkaPayload(kafkaMessageString: string): any
        function getPermissionId(session_id: number = 0, orgs: {orgId: number}[] = []): number | void
        function sessionId(req: Request): number
        function converPermissionToJson(list: string[]): object
        function _objectWithoutUndefined(obj: any, keys: Array<string>): any
        function notificationDate(date: string, timeOffset: number): any
        function add30minutesToLabel(objArray: any)
        function add1hourToLabel(objArray: any)
        function add5minutesToLabel(objArray: any)
        function createNotificationQuery(obj:any, infraId): Promise<any>
        function buildSelectorFields(set:any, map:any): Promise<string[]>
        function processDatePortStatisticsTrend(interval:number): any
        function processDatePortStatisticsGraph(interval:number): any
        function adjustTimeWithOffset(objArray:any, offset:number)
        function flushAlertsById(idsArray: any)
        
        function vfunForSession(this: any, sessionId: number): number | void
        function vfunForPermission(this: any, sessionId: number): number | void
        const emailVerify: any
        const codeList: any

    }
}