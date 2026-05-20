// Copyright IBM Corp. 2018,2020. All Rights Reserved.
// Node module: @loopback/boot
// This file is licensed under the MIT License.
// License text available at https://opensource.org/licenses/MIT

import { ArtifactOptions, BaseArtifactBooter, BootBindings, booter } from '@loopback/boot';
import {
    BINDING_METADATA_KEY,
    config,
    Constructor,
    createBindingFromClass,
    inject,
    MetadataInspector,
} from '@loopback/context';
import { CoreBindings } from '@loopback/core';
import { RestApplication } from '@loopback/rest';

/**
 * A class that extends BaseArtifactBooter to boot the 'Provider' artifact type.
 * Discovered DataSources are bound using `app.controller()`.
 *
 * Supported phases: configure, discover, load
 *
 * @param app - Application instance
 * @param projectRoot - Root of User Project relative to which all paths are resolved
 * @param bootConfig - Provider Artifact Options Object
 */
@booter('providers')
export class ProviderBooter extends BaseArtifactBooter {
    constructor(
        @inject(CoreBindings.APPLICATION_INSTANCE)
        public app: RestApplication,
        @inject(BootBindings.PROJECT_ROOT) projectRoot: string,
        @config()
        public providerConfig: ArtifactOptions = {},
    ) {
        super(
            projectRoot,
            // Set Provider Booter Options if passed in via bootConfig
            Object.assign({}, ProviderDefaults, providerConfig),
        );
    }

    /**
     * Uses super method to get a list of Artifact classes. Boot each file by
     * creating a DataSourceConstructor and binding it to the application class.
     */
    async load() {
        await super.load();
        for (const cls of this.classes) {
            if (!isBindableClass(cls)) continue;
            console.log('Bind class: %s', cls.name);
            const binding = createBindingFromClass(cls)
            this.app.add(binding);
            console.log('Binding created for class: %j', binding);
        }
    }
}

/**
 * Default ArtifactOptions for ProviderBooter.
 */
export const ProviderDefaults: ArtifactOptions = {
    dirs: ['providers'],
    extensions: ['.provider.js'],
    nested: true,
};


/**
 * Checks if a class is bindable by examining its metadata for binding decorators.
 * A class is considered bindable if it has been decorated with `@bind` or similar
 * binding decorators that add binding metadata.
 * 
 * @param cls - The class constructor to check for binding metadata
 * @returns {boolean} True if the class has binding metadata, false otherwise
 * 
 * @example
 * ```ts
 * @bind({scope: BindingScope.SINGLETON})
 * class MyService {}
 * 
 * isBindableClass(MyService); // returns true
 * ```
 */
function isBindableClass(cls: Constructor<unknown>) {
    if (MetadataInspector.getClassMetadata(BINDING_METADATA_KEY, cls)) {
        return true;
    }

    console.log('Skip class not decorated with @bind: %s', cls.name);
    return false;
}