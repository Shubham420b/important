
import {bind, BindingScope, Getter, inject} from '@loopback/core';
import {BelongsToAccessor, DefaultCrudRepository, repository} from '@loopback/repository';
import {DbDataSource} from '../datasources';
import {Venue, VStack, VStackRelations} from '../models';
import {VenueRepository} from './venue.repository';

@bind({scope: BindingScope.SINGLETON})
export class VStackRepository extends DefaultCrudRepository<
  VStack,
  typeof VStack.prototype.vStackId,
  VStackRelations
> {

  public readonly belongsToVenue: BelongsToAccessor<Venue, typeof VStack.prototype.vStackId>;

  constructor(
    @inject('datasources.db') dataSource: DbDataSource,
    @repository.getter('VenueRepository') protected venueRepositoryGetter: Getter<VenueRepository>,

  ) {
    super(VStack, dataSource);


    this.belongsToVenue = this.createBelongsToAccessorFor('belongsToVenue', venueRepositoryGetter,);
    this.registerInclusionResolver('belongsToVenue', this.belongsToVenue.inclusionResolver);
  }
}
