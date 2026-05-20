/* eslint-disable no-var */




/***
 * 
 * Define global variables
 * @file index.d.ts
 * @description Define global variables
 * @author Ajay Kumawat
 * @since 24 Jun 2022
 */
export * from './util'
export * from './interface'
export * from './errorcode'
export * from './errormessage'
export * from './kafka'
export * from './constant'
export * from './permission'
export * from './socket'
export * from './type'
declare global {
    var faultHandler: FaultHandler;
    var Util: Util
    var ErrorCode: ErrorCode
    var ErrorMessage: ErrorMessage
    var KAFKA: KAFKA
    var CONSTANT: CONSTANT
    var PERMISSION: PERMISSION
}


  