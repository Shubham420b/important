import { KafkaBindings } from "../keys";
import { ClassDecoratorFactory, Constructor, DecoratorFactory, MetadataInspector, MethodDecoratorFactory } from "@loopback/core";
import { KafkaConsumerOptions } from "../types";
import { KafkaConfig } from "kafkajs";
import { KafkaProducerProvider, KafkaProvider } from "../providers";


export function kafka(
) {
}

function messageProcessor(
    options: KafkaConsumerOptions) {
    return function DecoratorForClass(
        target: any,
        method?: string,
        methodDescriptor?: TypedPropertyDescriptor<any>,
    ) {

        if (typeof target === 'function' && !method && !methodDescriptor) {
            // Class
            return ClassDecoratorFactory.createDecorator<KafkaConsumerOptions>(
                KafkaBindings.CONSUMER_OPTION_METADATA_CLASS_KEY, options, {
                decoratorName: '@kafka.consumerOption',
            })(target);
        }
        // Not on a class
        throw new Error(
            '@kafka.consumerOption cannot be used on a property or method: ' +
            DecoratorFactory.getTargetName(target, method, methodDescriptor),
        );
    };
}
function kafkaConfig(
    options: Omit<KafkaConfig, 'brokers'>) {
    return function DecoratorForClass(
        target: any,
        method?: string,
        methodDescriptor?: TypedPropertyDescriptor<any>,
    ) {
        if (typeof target === 'function' && !method && !methodDescriptor) {
            // Class
            return ClassDecoratorFactory.createDecorator<Omit<KafkaConfig, 'brokers'>>(
                KafkaBindings.KAFKA_OPTION_METADATA_CLASS_KEY, options, {
                decoratorName: '@kafka.config',
            })(target);
        }
        // Not on a class
        throw new Error(
            '@kafka.config cannot be used on a property or method: ' +
            DecoratorFactory.getTargetName(target, method, methodDescriptor),
        );
    };
}

/**
 * Decorator to ensure Kafka is connected before executing a method
 */
function ensureConnected(preCheck: string = '') {
    return function (target: any, propertyKey: string, descriptor: PropertyDescriptor) {
        const originalMethod = descriptor.value;
        
        descriptor.value = async function(this: any, ...args: any[]) {
            if(preCheck && !(this as {[preCheck: string]: boolean})?.[preCheck]){
                return originalMethod.apply(this, args);
            }
            if(!(this as {isConnected: boolean})?.isConnected){
                if('establishConnection' in this && this.establishConnection instanceof Function) {
                    await this.establishConnection();
                }
            }
            return originalMethod.apply(this, args);
        };
        
        return descriptor;
    };
}
export namespace kafka {
    export const config = kafkaConfig;
    export const consumerOption = messageProcessor;
    export const EnsureConnected = ensureConnected;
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
    // Check if the class level
    metadata = MetadataInspector.getClassMetadata<T>(
        key,
        targetClass,
    );
    return metadata;
}
export const getKafkaMetadata = ():Omit<KafkaConfig, 'brokers'> | undefined =>  {
    return getMetadata<Omit<KafkaConfig, 'brokers'>>(KafkaProvider,'',KafkaBindings.KAFKA_OPTION_METADATA_CLASS_KEY.key)
}
export const getConsumerMetadata = (targetClass: Constructor<{}>,):KafkaConsumerOptions | undefined =>  {
    return getMetadata<KafkaConsumerOptions>(targetClass,'',KafkaBindings.CONSUMER_OPTION_METADATA_CLASS_KEY.key)
}


