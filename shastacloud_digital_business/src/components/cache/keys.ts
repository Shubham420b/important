import { BindingKey } from "@loopback/core";
import { CacheComponent } from "./cache.component";
import { OrgCache } from "./services/org-cache.service";
import {InfraTypeCache, StatusCache} from './services';

export namespace CacheBindings {
    export const COMPONENT = BindingKey.create<CacheComponent>('components.CacheComponent');
    export const ORG_CACHE = BindingKey.create<OrgCache>('components.OrgCache');
    export const STATUS_CACHE = BindingKey.create<StatusCache>('components.StatusCache');
    export const INFRA_TYPE_CACHE = BindingKey.create<InfraTypeCache>('components.InfraTypeCache');
}
