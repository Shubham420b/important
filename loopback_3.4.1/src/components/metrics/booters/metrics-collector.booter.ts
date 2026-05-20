// Copyright IBM Corp. 2018,2020. All Rights Reserved.
// Node module: @loopback/boot
// This file is licensed under the MIT License.
// License text available at https://opensource.org/licenses/MIT

import { ArtifactOptions, BaseArtifactBooter, BootBindings, booter } from '@loopback/boot';
import {
    BindingKey,
    config,
    createBindingFromClass,
    inject,
} from '@loopback/context';
import { ApplicationMetadata, CoreBindings } from '@loopback/core';
import { RestApplication } from '@loopback/rest';
import { MerticsOptions } from '../types';
import {getMetricsMetadata } from '../decorators';

@booter('metrics-collector')
export class MetricsCollectorBooter extends BaseArtifactBooter {

    constructor(
        @inject(CoreBindings.APPLICATION_INSTANCE)
        public app: RestApplication,
        @inject(BootBindings.PROJECT_ROOT) projectRoot: string,
        @config()
        public metricsProcessorConfig: ArtifactOptions = {},
    ) {
        super(
            projectRoot,
            // Set Provider Booter Options if passed in via bootConfig
            Object.assign({}, MetricsCollectorDefaults, metricsProcessorConfig),
        );
    }

    async load(): Promise<void> {
        let metricsOptions: MerticsOptions[] = [];
        await super.load();
        for (const cls of this.classes) {
            const metricsOption = getMetricsMetadata(cls)
            if (!metricsOption) {
                console.log("No metrics.metricsOption decorator attached to %s, hence ignoring it: ", cls.name);
                continue;
            }
            if(metricsOptions.some((it: MerticsOptions) => it.category === metricsOption.category)){
                console.log(`Duplicate category ${metricsOption.category}`);
                throw `Duplicate category ${metricsOption.category}`;
            }
            //const binding = createBindingFromClass(cls, {...metricsOption.processorBindingKey })
            const binding = createBindingFromClass(cls)
            console.log('Creating binding for class: %j', binding);
            this.app.add(binding);
            metricsOption.processorBindingKey = BindingKey.create<typeof cls>(binding.key);
            console.log('Binding created for class: %j', binding);
            metricsOptions.push(metricsOption)

        }
        
        const appMetadata: ApplicationMetadata = await this.app.get(CoreBindings.APPLICATION_METADATA)
        const service = appMetadata.name + '-' + process.env.NODE_ENV
        metricsOptions = metricsOptions.map(options => {
            options.service = service
            options.intervalSeconds = 300;
            options.enableMetrics = process.env[options.category.toUpperCase()+'_METRICS_'+'ENABLED'] == 'true'
            options.maxSize = 500
            this.app.configure(options.processorBindingKey).to(options)
            return options
        })
    }
}


/**
 * Default ArtifactOptions for MetricsCollectorBooter.
 */
export const MetricsCollectorDefaults: ArtifactOptions = {
    dirs: ['components'],
    extensions: ['.collector.js'],
    nested: true,
};
