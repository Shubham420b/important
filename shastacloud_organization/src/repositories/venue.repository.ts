import {bind, BindingScope, inject} from '@loopback/core';
import {DefaultCrudRepository} from '@loopback/repository';
import {DbDataSource, ReaderDbDataSource} from '../datasources';
import {Venue, VenueRelations} from '../models';

/***
 * 
 * Repository class for Venue
 * @file venue.repository.ts
 * @description Define Venue Repository class to Connect to db.
 * @author Ajay Kumawat
 * @since 24 Jun 2022
 */
@bind({scope: BindingScope.SINGLETON})
export class VenueRepository extends DefaultCrudRepository<
  Venue,
  typeof Venue.prototype.venueId,
  VenueRelations
> {

  
  constructor(
    @inject('datasources.db') dataSource: DbDataSource
    ) {
    super(Venue, dataSource);
   }
}
@bind({scope: BindingScope.SINGLETON})
export class ReaderVenueRepository extends DefaultCrudRepository<
  Venue,
  typeof Venue.prototype.venueId,
  VenueRelations
> {  
  constructor(
    @inject('datasources.reader_db') dataSource: ReaderDbDataSource
    ) {
    super(Venue, dataSource);
   }
}
