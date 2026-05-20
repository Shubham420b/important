export declare global {
  namespace FaultHandler {
    var triggerDBAction: Function | undefined;
    var triggerMasterDBAction: Function | undefined;

    function onError(tag: string, err: any): void
    function onConnect(tag: string): void
    function status(name: string): FaultStatus

  }
}
