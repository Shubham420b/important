import {CGWRequestOptions} from "../cgw/types";

export type EntityRequestOptions = CGWRequestOptions

export type EntityResponsePayload = {
  data?: {downLoadURL: string | any, serialNumber: string | any, token: string | any, uuid?: string | any } | null;
  error?: any | null;
}
export type EntityRequestPayload = {
  macAddress: string,
  orgId: number,
  siteId: number,
  uri: string,
  usePut?: boolean,
  cmdHistory?: any
}
