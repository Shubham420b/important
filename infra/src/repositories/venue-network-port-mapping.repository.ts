import {bind, BindingScope, inject} from '@loopback/core';
import {DefaultCrudRepository} from '@loopback/repository';
import {DbDataSource} from '../datasources';
import {
    VenueNetworkPortMapping,
    VenueNetworkPortMappingRelations
} from '../models/venue-network-port-mapping';

export type VenueNetworkPortMappingId = {
    venueId: typeof VenueNetworkPortMapping.prototype.venueId;
    networkId: typeof VenueNetworkPortMapping.prototype.networkId;
    infraTypeId: typeof VenueNetworkPortMapping.prototype.infraTypeId;
    portId: typeof VenueNetworkPortMapping.prototype.portId;
};

@bind({scope: BindingScope.SINGLETON})
export class VenueNetworkPortMappingRepository extends DefaultCrudRepository<
    VenueNetworkPortMapping,
    VenueNetworkPortMappingId,
    VenueNetworkPortMappingRelations
> {

    constructor(
        @inject('datasources.db') dataSource: DbDataSource,
    ) {
        super(VenueNetworkPortMapping, dataSource);
    }
}
