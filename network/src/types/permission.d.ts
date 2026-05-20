interface _SCOPE{
  MANAGE: string
  VIEW: string
  NONE: string
  TAG: string
}
export declare global {

  interface LEVEL{
      SHASTA: string,
      MSP: string,
      BUSINESS: string,
      TAG: string
  }
  namespace PERMISSION{
      const ORG: _SCOPE,
      const VENUE: _SCOPE,
      const INFRA: _SCOPE,
      const SCAN: _SCOPE,
      const NETWORK: _SCOPE,
      const PROFILE: _SCOPE,
      const RRM: _SCOPE,
      const TICKET: _SCOPE,
      const FIRMWARE: _SCOPE,
      const HIERARCHY: _SCOPE,
      const QUOTE: _SCOPE,
      const CART: _SCOPE,
      const ORDER: _SCOPE,
      const PAYMENT: _SCOPE,
      const INVOICE: _SCOPE,
      const DEVICE: _SCOPE,
      const STATS:  {
          VIEW: string,
          NONE: string,
          TAG: string
      }
      const IDENTITY: _SCOPE & {
          SELF_MANAGE: string
      },
      const LEVEL: LEVEL
  }
}
