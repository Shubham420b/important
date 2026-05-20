type sessionIdType = `${number}`

/**
 * Represents the relationship between a socket and its associated organizations.
 * It uses a Map where the key is the session ID and the value is a Set of socket IDs.
 */
type SocketOrgRel = Map<sessionIdType, Set<string>>

/**
 * Represents a list of socket IDs associated with a specific organization.
 * It contains the organization ID and an array of socket IDs.
 */
type SocketsWithOrg = { orgId: string | number, socketIds: string[] }

/**
 * Represents a map of identity IDs to their respective socket information.
 *
 * @typedef {Map<string, SocketInfo>} SocketMap
 */
type SocketMap = Map<string, SocketInfo>

/**
 * Represents an interface for managing socket information related to an identity.
 *
 * @interface SocketInfo
 * @property {string} identityId - The unique identifier of the identity.
 * @property {SocketOrgRel} sockets - A map of session IDs to sets of socket IDs associated with the identity.
 * @property {function} total - A function that returns the total number of sockets associated with the identity.
 * @property {function} socketList - A function that returns a list of socket IDs associated with the identity, optionally filtered by an organization ID.
 * @property {function} switch - A function that switches the association of a socket with the identity to a different organization.
 */
interface SocketInfo {
    /**
     * The unique identifier of the identity associated with the sockets.
     */
    identityId: string,

    /**
     * A map representing the relationship between session IDs and sets of socket IDs.
     */
    sockets: SocketOrgRel,

    /**
     * Returns the total number of sockets associated with the identity.
     *
     * @returns The total number of sockets.
     */
    total(): number,

    /**
     * Returns a list of socket IDs associated with a specific organization.
     * If no organization ID is provided, it returns a list of socket IDs for all organizations.
     *
     * @param orgId - The optional organization ID.
     * @returns An array of objects, each containing an organization ID and an array of socket IDs.
     */
    socketList(orgId?: number): SocketsWithOrg[],

    /**
     * Switches the association of a socket with a specific organization.
     *
     * @param orgId - The organization ID to switch to.
     * @param socketId - The socket ID to switch.
     */
    switch(orgId: sessionIdType, socketId: string): void
}

/**
 * Represents a payload sent or received over a socket connection.
 *
 * @interface SocketPayload
 * @property {string} category - The category or type of the payload.
 * @property {any} data - The actual data being transmitted.
 * @property {number | string | undefined} orgId - The optional organization ID associated with the payload.
 */
interface SocketPayload {
    category: string
    data: any
    orgId?: number | string
}


