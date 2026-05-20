import {BindingKey} from '@loopback/core';
import {PkiComponent} from './pki.component';
import {CdsService, CertService} from './services';
import {PkiRoute} from './types';

export namespace PkiBindings {
  export const COMPONENT = BindingKey.create<PkiComponent>('components.PkiComponent');

  export const CDS_SERVICE = BindingKey.create<CdsService>('pki.CdsService');
  export const CERT_SERVICE = BindingKey.create<CertService>('pki.CertService');

  export const ROUTE = BindingKey.create<PkiRoute>('pki.route');
  export const APIKEY = BindingKey.create<string>('pki.apikey');
}

