export * from './util'
export * from './logger'
export * from './timer'
export * from './tiptoken'
export * from './errorcode'
export * from './errormessage'
export * from './kafka'
export * from './constant'
export * from './permission'
declare global {
  var TipToken: TipToken;
  var Logger: Logger;
  var Timer: Timer
  var ErrorCode: ErrorCode
  var ErrorMessage: ErrorMessage
  var Util: Util
  var KAFKA: KAFKA
  var CONSTANT: CONSTANT

  var infraTypeCache: InfraTypeCaching;
  var networkTypeCache: NetworkTypeCaching;
  var faultHandler: FaultHandler;
  var PERMISSION: PERMISSION
}

export { };

