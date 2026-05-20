import {BindingScope, ContextTags, inject, injectable} from '@loopback/core';
import {PkiBindings} from '../keys';
import {PkiRoute} from '../types';
import {BaseLogger} from '../../../logging';



@injectable({tags: {[ContextTags.KEY]: PkiBindings.CERT_SERVICE}, scope: BindingScope.SINGLETON})
export class CertService extends BaseLogger {
    constructor(
        @inject(PkiBindings.ROUTE) private route: PkiRoute,

    ) {
        super({method: 'certService', identifier: 'cert-service'});
    }

}
