import { ClassDecoratorFactory, Constructor, DecoratorFactory, MetadataInspector } from "@loopback/core";
import { MerticsOptions } from "../types";
import { MetricsBindings } from "../keys";


export function metrics(
) {
}

function metricsProcessor(
    options: MerticsOptions) {
    return function DecoratorForClass(
        target: any,
        method?: string,
        methodDescriptor?: TypedPropertyDescriptor<any>,
    ) {

        if (typeof target === 'function' && !method && !methodDescriptor) {
            // Class
            return ClassDecoratorFactory.createDecorator<MerticsOptions>(
                MetricsBindings.METRICS_OPTION_METADATA_CLASS_KEY, options, {
                decoratorName: '@metrics.merticsOption',
            })(target);
        }
        // Not on a class
        throw new Error(
            '@metrics.merticsOption cannot be used on a property or method: ' +
            DecoratorFactory.getTargetName(target, method, methodDescriptor),
        );
    };
}

export namespace metrics {
    export const merticsOption = metricsProcessor;
}
function getMetadata<T>(
    targetClass: Constructor<{}>,
    methodName: string,
    key: string,
): T | undefined {
    // First check method level
    let metadata = MetadataInspector.getMethodMetadata<T>(
        key,
        targetClass.prototype,
        methodName,
    );
    if (metadata) return metadata;
    // Check if the class level has `@authenticate`
    metadata = MetadataInspector.getClassMetadata<T>(
        key,
        targetClass,
    );
    return metadata;
}

export const getMetricsMetadata = (targetClass: Constructor<{}>,):MerticsOptions | undefined =>  {
    return getMetadata<MerticsOptions>(targetClass,'',MetricsBindings.METRICS_OPTION_METADATA_CLASS_KEY.key)
}


