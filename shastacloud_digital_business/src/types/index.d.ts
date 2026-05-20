/* eslint-disable no-var */
export * from './constant';
export * from './errorcode';
export * from './errormessage';
export * from './interface';
export * from './kafka';
export * from './util';
export * from './session';
export * from './permission';

declare global {
  var faultHandler: FaultHandler;
  var Util: Util
  var ErrorCode: ErrorCode;
  var ErrorMessage: ErrorMessage;
  var KAFKA: KAFKA;
  var CONSTANT: CONSTANT,
  var PERMISSION: PERMISSION
}


