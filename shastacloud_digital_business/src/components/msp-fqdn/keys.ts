import { BindingKey } from "@loopback/core";
import { FQDN_URL } from "./types";
import { FQDNResolver } from "./services";
import {MSPFQDNComponent} from './msp-fqdn.component';

export namespace MSPFQDNBindings {
    export const COMPONENT = BindingKey.create<MSPFQDNComponent>('components.MSPFQDNComponent');
    export const FQDN = BindingKey.create<FQDN_URL>('msp-fqdn.fqdn')
    export const FQDN_RESOLVER = BindingKey.create<FQDNResolver>('msp-fqdn.FQDNResolver');
}
