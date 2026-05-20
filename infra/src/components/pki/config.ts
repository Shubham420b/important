import {PkiBindings} from './keys';
import {PkiRoute} from './types';

export const ConfigMap = {
  [PkiBindings.ROUTE.key]: (options?: {}): PkiRoute => {
    return {
      CDS: process.env.PKI_CDS_URL || '',
      CERTAUTH: process.env.PKI_CERTAUTH_URL || '',
    };
  },
  [PkiBindings.APIKEY.key]: (options?: {}): string => {
    return process.env.PKI_API_KEY!;
  },
};

