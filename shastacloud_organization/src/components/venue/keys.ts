import { BindingKey } from "@loopback/core";
import { VenueComponent } from "./venue.component";
import { VenueHandler } from "./services";

export namespace VenueBindings {
    export const COMPONENT = BindingKey.create<VenueComponent>('components.VenueComponent');   
    export const VENUE_HANDLER = BindingKey.create<VenueHandler>('services.VenueHandler');
}
