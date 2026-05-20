export declare global {
  interface AUTH0 {
    ORG_ID: string;
    PERMISSION: string;
    SESSION_EXPIRY: number;
  }
  interface TIP_ROUTE {
    INVENTORY: string;
    VENUE: string;
    DEVICE: string;
    AUTH: string;
  }
  namespace CONSTANT {
    const TIP_ROUTE: TIP_ROUTE;
    const AUTH0: AUTH0;
    const SCOPE: SCOPE;
    const HIERARCHY: HIERARCHY;
    const LEVEL_TYPE: LEVEL_TYPE;
    const MAX_HIERARCHY_LEVEL: number;
  }

  interface SCOPE {
    MANAGE: number;
    DELETE: number;
    UPDATE: number;
    VIEW: number;
    NONE: number;
  }
  interface LEVEL_TYPE {
    SHASTA: {
      TAG: string
      ADMIN: string
      ID: number
      ADMIN_ID: number
    }
    MSP: {
      TAG: string
      ADMIN: string
      ID: number
      ADMIN_ID: number
    }
    BUSINESS: {
      TAG: string
      ADMIN: string
      ID: number
      ADMIN_ID: number
    }
    VIRTUAL_WAREHOUSE: {
      TAG: string
      ADMIN: string
      ID: number
      ADMIN_ID: number
    }
  }
  interface HIERARCHY {
    INVALID: number;
    NEED_VALIDATION: number;
    VALIDATED: number;
  }

  interface portConfigBody {
    name: string;
    vlan: number;
    speed: number | string;
    duplex: string;
    status: boolean;
    ieee8021x: boolean
  }

  interface speedDuplexBody {
    speed: number,
    duplex: string,
  }
}
