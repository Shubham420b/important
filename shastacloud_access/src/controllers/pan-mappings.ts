/**
 * Column mappings for PAN list queries
 * These mappings are used to translate user-friendly column names to database column expressions
 */

/**
 * Maps user-friendly column names to SQL SELECT expressions
 * Used for building the SELECT clause in PAN list queries
 */
export const columnMapping: Record<string, string> = {
    'Pan': 'p.pan',
    'Contact': 'p.name, p.email', // Contact expands to both name and email
    'Phone Number': 'p.phone_number AS "phoneNumber"',
    'Unit Name': 'p.unit_name AS "unitName"',
    'Friendly Name': 'p.friendly_name AS "friendlyName"',
    'VLAN': 'p.vlan',
    'Upload Rate': 'p.upload_rate AS "uploadRate"',
    'Download Rate': 'p.download_rate AS "downloadRate"',
    'Expires On': 'p.expires_at AS "expiresAt"',
    'Status': `CASE 
        WHEN p.enabled = false THEN 'disabled'
        WHEN p.enabled = true 
            AND (p.expires_at IS NULL OR NOW() < p.expires_at) THEN 'active'
        ELSE 'expired'
    END AS "status"`,
    'Last Login': 'p.last_login AS "lastLogin"'
};

/**
 * Maps user-friendly column names to searchable column names
 * Used for building the WHERE clause for search functionality
 * Note: Integer/numeric fields are cast to text for ILIKE compatibility
 */
export const searchableColumnMapping: Record<string, string> = {
    'Pan': 'pan',
    'Contact': '(name||email)', // Contact searches in both name and email fields (special handling needed)
    'Phone Number': '"phoneNumber"',
    'Unit Name': '"unitName"',
    'Friendly Name': '"friendlyName"',
    'VLAN': 'CAST(vlan AS TEXT)'
};

/**
 * Builds an ORDER BY clause from user-friendly column names
 * Handles multiple columns, NULLS LAST directive, and column mapping
 * 
 * @param columnKeys - Array of user-friendly column names (e.g., ['Pan', 'Contact'])
 * @param order - Sort order ('ASC' or 'DESC')
 * @returns Complete ORDER BY clause
 * 
 * @example
 * buildOrderByFromMapping(['Pan'], 'ASC') 
 * // Returns: "ORDER BY "pan" ASC NULLS LAST"
 * 
 * buildOrderByFromMapping(['Contact', 'VLAN'], 'DESC')
 * // Returns: "ORDER BY "name" DESC, "email" DESC NULLS LAST, "vlan" DESC"
 */
export function buildOrderByFromMapping(orderBy: string, order: string, defaultOrder: string): string {
    
    const mapping = orderByColumnMapping[orderBy];
        
    if (!mapping) {
        // Default to panId if mapping doesn't exist
        return (`ORDER BY "${defaultOrder}" ${order}`);
    }

    const orderByClauses: string[] = [];
    let hasNullsLast = false;

    // Split the mapping by comma to get individual columns
    const parts = mapping.split(',').map(part => part.trim());
    
    parts.forEach(part => {
        // Check if this part is the "nulls last" directive
        if (part.toLowerCase() === 'nulls last') {
            hasNullsLast = true;
        } else {
            // It's a column name, add it with the order
            orderByClauses.push(`${part} ${order}`);
        }
    });

    // Build the final ORDER BY clause
    const orderByPart = orderByClauses.join(', ');
    
    return hasNullsLast 
        ? `ORDER BY ${orderByPart} NULLS LAST`
        : `ORDER BY ${orderByPart}`;
}

/**
 * Maps user-friendly column names to ORDER BY column names
 * Used for building the ORDER BY clause in PAN list queries
 */
export const orderByColumnMapping: Record<string, string> = {
    'Pan': '"pan", nulls last',
    'Contact': '"name","email", nulls last',
    'Phone Number': '"phoneNumber", nulls last',
    'Unit Name': '"unitName", nulls last',
    'Friendly Name': '"friendlyName", nulls last',
    'VLAN': '"vlan"',
    'Upload Rate': '"uploadRate", nulls last',
    'Download Rate': '"downloadRate", nulls last',
    'Expires On': '"expiresAt", nulls last',
    'Status': '"status"'
};

/**
 * Default columns that are always included in PAN list queries
 */
export const defaultColumns: string[] = [
    'p.pan_id AS "panId"',
    'p.org_id AS "orgId"',
    'p.network_id AS "networkId"',
    'p.enabled'
];

/**
 * Default columns that are always included in PAN list queries
 */
export const defaultCountColumns: string[] = [
    'p.pan_id AS "panId"',
    'p.expires_at AS "expiresAt"',
    'p.enabled'
];