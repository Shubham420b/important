import { customErrorBody } from '../util/error'

export * from './util'
export * from './errorcode'
export * from './errormessage'
export * from './kafka'
export * from './redisclient'
export * from './constant'
export * from './permission'
export * from './faulthandler';
declare global {
    var error:any;
    var FaultHandler: FaultHandler;
    var Util: Util
    var ErrorCode: ErrorCode
    var ErrorMessage: ErrorMessage
    var KAFKA: KAFKA
    var CONSTANT: CONSTANT
    var PERMISSION: PERMISSION
}

export {};