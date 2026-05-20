export declare global {
	interface AUTH0 {
		ORG_ID: string
		PERMISSION: string
		SESSION_EXPIRY: number
	}
	interface TIP_ROUTE {
		AUTH: string,
		DEVICE: string,
	}
	interface TICKET_ROUTE {
		SELF: string,
		TICKET: string,
		CONTACT: string,
		COMPANY: string,
		AGENT: string,
		SOLUTION: string,
		ATTACHMENT: string,
		SEARCH_TICKET: string,
		SEARCH_SOLUTION: string,
		//FIELDS: string
	}
	interface FRESHDESK_ROUTE {
		SELF: string,
		TICKET: string,
		ATTACHMENT: string
	}

	interface SCOPE {
		MANAGE: number
		DELETE: number
		UPDATE: number
		VIEW: number
		NONE: number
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
		INVALID: number
		NEED_VALIDATION: number
		VALIDATED: number
	}

	namespace CONSTANT {
		const TIP_ROUTE: TIP_ROUTE,
		const TICKET_ROUTE: TICKET_ROUTE,
		const FRESHDESK_ROUTE: FRESHDESK_ROUTE,
		const AUTH0: AUTH0,
		const SCOPE: SCOPE
		const HIERARCHY: HIERARCHY
		const LEVEL_TYPE: LEVEL_TYPE
		const MAX_HIERARCHY_LEVEL: number
		const MQTT_ARTICLE_ID: number
	}

}
