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
    MetadataInspector,
} from '@loopback/context';
import { ApplicationMetadata, CoreBindings } from '@loopback/core';
import { RestApplication } from '@loopback/rest';
import { KafkaConsumerOptions } from '../types';
import { validateConsumerOptions } from '../utils';
import { KafkaBindings } from '../keys';
import { getConsumerMetadata } from '../decorators';
import { CGWBindings } from '../../cgw/keys';
import { CGW_TAG_PREFIX } from '../../cgw';

/**
 * A class responsible for bootstrapping Kafka message processors.
 * It extends the BaseArtifactBooter class and loads Kafka message processor classes from specified directories.
 * Each processor class is bound to the application using a unique binding key.
 * It also validates and configures Kafka consumer options.
 */
@booter('message-processor')
export class MessageProcessorBooter extends BaseArtifactBooter {
    /**
     * Constructor for MessageProcessorBooter.
     *
     * @param app - The RestApplication instance.
     * @param projectRoot - The root directory of the project.
     * @param messageProcessorConfig - Optional configuration for the message processor booter.
     *                                If not provided, the default configuration is used.
     */
    constructor(
        @inject(CoreBindings.APPLICATION_INSTANCE)
        public app: RestApplication,
        @inject(BootBindings.PROJECT_ROOT) projectRoot: string,
        @config()
        public messageProcessorConfig: ArtifactOptions = {},
        @inject(CGWBindings.CGW_ENABLED, {optional: true}) private CGW_ENABLED: boolean,

    ) {
        super(
            projectRoot,
            // Set Provider Booter Options if passed in via bootConfig
            Object.assign({}, MessageProcessorDefaults, messageProcessorConfig),
        );
    }

    /**
     * Loads Kafka message processors from specified directories and configures them.
     * It extends the BaseArtifactBooter class and iterates through the loaded classes.
     * For each class, it extracts the binding key and consumer options from the class metadata.
     * If the binding key is not present, it logs a message and ignores the class.
     * It then creates a binding for the class, configures the Kafka consumer options,
     * validates the consumer options, and binds them to the application.
     *
     * @returns {Promise<void>} A promise that resolves when all message processors are loaded and configured.
     */
    async load(): Promise<void> {
        let consumerOptions: KafkaConsumerOptions[] = [];
        await super.load();
        for (const cls of this.classes) {
            const consumerOption = getConsumerMetadata(cls)
            if (!consumerOption) {
                console.log("No kafka.consumerOption decorator attached to %s, hence ignoring it: ", cls.name);
                continue;
            }
            if(!this.CGW_ENABLED && consumerOption?.tag?.includes(CGW_TAG_PREFIX)){
                console.log("This class belong to CGW message processor, tag: %s hence ignoring it: %s",CGW_TAG_PREFIX, cls.name);
                continue;
            }
            if(!consumerOption.processorBindingKey){
                const bindingKey = `message-processor.${cls.name}`;
                consumerOption.processorBindingKey = BindingKey.create<typeof cls>(bindingKey)
            }
            
            consumerOption.maxConsumer = consumerOption?.maxConsumer || 1;
            consumerOptions.push(consumerOption)
            const binding = createBindingFromClass(cls, {...consumerOption.processorBindingKey })
            this.app.add(binding);
            console.log('Binding created for class: %j', binding);
        }
        const errors = validateConsumerOptions(consumerOptions)
        if (errors.length > 0) {
            console.log('ConsumerOptions have wrong configs, ', errors);
            throw errors
        }
        const appMetadata: ApplicationMetadata = await this.app.get(CoreBindings.APPLICATION_METADATA)
        const groupIdPrefix = appMetadata.name + '-' + process.env.NODE_ENV + '-'
        consumerOptions = consumerOptions.map(options => {
            options.config.groupId = groupIdPrefix + options.config.groupId + (options.useRandomGroupId ? '-'+(Math.floor(Math.random() * 90000) + 10000) : '')
            options.fromBeginning = options.useRandomGroupId ? false : options.fromBeginning;
            this.app.configure(options.processorBindingKey).to(options)
            return options
        })
        this.app.configure(KafkaBindings.CONSUMER_OBSERVER).to(consumerOptions)
    }
}


/**
 * Default ArtifactOptions for MessageProcessorBooter.
 */
export const MessageProcessorDefaults: ArtifactOptions = {
    dirs: ['components'],
    extensions: ['.processor.js'],
    nested: true,
};
