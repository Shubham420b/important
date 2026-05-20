import { BindingKey } from "@loopback/core";
import {vStackComponent} from './vstack.component';
import {vStackService} from './services';


export namespace vStackBindings {

    export const COMPONENT = BindingKey.create<vStackComponent>('components.vStackComponent');
    export const VSTACK_SERVICE = BindingKey.create<vStackService>('services.vStack');
  }
