
export declare global {
  namespace Util {
    function throwError(statusCode: number, message: string): void
    function throwCustomError(statusCode: number, message: string, errorCode: number): void
    function getHierarchyFilter(where: object, fields: object, relation: string, cLevel: number): any
    function isNumeric(str: any): boolean
    function getTipError(err: any): customErrorBody
    function throwTipError(err: any): void
    function getTipAuthError(err: any): customErrorBody
    function throwAuth0Error(err: any): void
    function getAuth0Error(err: any): customErrorBody
    function getOrgError(err: any): customErrorBody
    function getTelemetryError(err: any): customErrorBody
    function throwInternalError(err: any): void
    function formatDate(date: Date): string
    function getInternalError(err: any): customErrorBody
    function decodeToken(token: any): any
    function accessToken(req: Request): string
    function getAuthIdentityId(token: any): any
    function shrinkString(val: string): string
    function getRandomInt(min: number, max: number): number
    function getRandomString(length: number): string
    function _objectWithoutProperties(obj: any, keys: Array<string>): any
    function _objectWithProperties(obj: any, keys: Array<string>): any
    function _objectWithoutUndefined(obj: any, keys: Array<string>): any
    function convertMultipleSpace(data: any): any
    function validatVenueName(name: string): any
    function currentBrowser(headers: any): string
    function currentOS(headers: any): string
    function extractErrorMessage(err: any): any
    function buildErrorMessage(message: any, statusCode: number): string
    function buildParentPath(orgId: number): string
    function extractErrorCode(err: any): any
    function extractStatusCode(err: any): any
    function extractStatusCodeWithAnyType(err: any): any
    function isHttpError(err: any): boolean
    function mapErrorMessage(err: any): any
    function extractString(val: any, spit: string = '/'): any
    function stringifyError(err: any): string
    function toLowerCase(value: any): any
    function toArray(data: string, isNumber: boolean = true, toLowerCase: boolean = false): any
    function errorJson(error: any): any
    function getInfrastructureOfOrganization(where: string, order: string, orderBy: string, fields: string[], limit: number, offset: number, infratypes: number[], searchableInfraType: number[], venueIds: number[], search?: string): string
    function getInfrastructureOfVenue(where: string, order: string, orderBy: string, fields: string[], limit: number, offset: number, infratypes: number[], searchableInfraType: number[], search?: string): string
    function applyQuery(where: string, orderBy: string, order: string, fields: string[], limit: number, offset: number, search?: string): any
    function applyQueryOnArray(tableName: string, where: string, fields: string[], limit: number = 0, offset: number = 0): any
    function getTipGTWError(err: any): any
    function throwTipGTWError(err: any): any
    function getVenueError(err: any): any
    function throwOrgError(err: any): any
    function buildError(err: any, forWhat: string): any
    function getOrder(order: string = ''): any
    function getProfilesOfOrg(
      orgId: number,
      orgIds: any,
      children: boolean,
      profileType: any,
      order: string,
      orderBy: string,
      limit: number,
      offset: number,
      search?: string
    ): string
    function getProfilesOfVenue(
      orgId: number,
      venueId: number,
      venueIds: any,
      children: boolean,
      profileType: any,
      order: string,
      orderBy: string,
      limit: number,
      offset: number,
      search?: string
    ): string
    function getProfilesCount(
      orgId: number,
      orgIds: any,
      venueIds: any,
      venueId: number,
      children: boolean,
      search?: string
    ): string
    function getInfraError(err: any): any
    async function getISOCountryCode(address: string, infraTypeId: number): Promise<string>
    function getVenueCount(networkId: number): string
    function getInfrastructureCount(networkId: number): string
    function extractKafkaPayload(kafkaMessageString: string): any

    function converPermissionToJson(list: string[]): object
    function sessionId(req: Request): number
    function getPermissionId(session_id: number = 0, orgs: {orgId: number}[] = []): number | void

    function vfunForSession(this: any, sessionId: number): number | void
    function vfunForPermission(this: any, sessionId: number): number | void


    const emailVerify: any
    const codeList: any
    const orderDict: any
    const orderDictForOrg: any
    const orderDictProfile: any

  }
}
