import {
  Binding,
  BindingScope,
  Component,
  ContextTags,
  injectable,
  ProviderMap,
  ServiceOrProviderClass,
} from '@loopback/core';

import {PkiBindings} from './keys';
import {ConfigMap} from './config';
import {CdsService, CertService} from './services';



@injectable({tags: {[ContextTags.KEY]: PkiBindings.COMPONENT}, scope: BindingScope.SINGLETON})
export class PkiComponent implements Component {
  providers: ProviderMap = {};

  services: ServiceOrProviderClass[] = [
    CdsService,
    CertService,
  ];

  bindings: Binding<any>[] = Object.keys(ConfigMap).map((key: string) =>
    Binding.bind(key).to(ConfigMap[key]()),
  );
}


