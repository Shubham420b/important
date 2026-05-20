export declare global {


  interface switchDefaultProfile {
    portsConfiguration: object;
    stpProtocol: string,
    staticRouting: object,
    ieee8021x: object,
    vlans: object,
    routes: object,
    "portIsolation":object,
    customize: boolean,
    jumboFrames: boolean,
    ntp: object,
    portMirror: object,
    ipSrcGuard: object
  }

}
