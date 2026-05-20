import { Organization } from "../../models";

export type VenueOptions = {
    org?: Pick<Organization, 'orgTypeId' | 'orgId' | 'tipEntityId'>,
    addressCache?: Map<string, { latitude: number; longitude: number; country: string, timeZone: string }>,
    verifyEntity?: (orgId?: number, venueId?: number, checkResource?: boolean) => Promise<boolean>,
    schedulePermission?: boolean,
    duplicateOptions?: {
        profiles: 'default' | 'inherit' | 'duplicate',
        networks: 'inherit' | 'duplicate' | 'none',
        infrastructureShells: 'duplicate' | 'none',
        firmwareRelease: 'venue_release' | 'msp_default',    
    },
    hardDelete?: boolean,
}