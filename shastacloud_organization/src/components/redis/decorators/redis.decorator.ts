


export function redis(
) {
}

/**
 * Decorator to ensure Redis client is connected before method execution.
 * If the client is not connected, it attempts to establish a connection by
 * calling an 'establishConnection' method on the target, if available.
 *
 * @param target - The target object for the method to be decorated.
 * @param propertyKey - The name of the method being decorated.
 * @param descriptor - The property descriptor for the method.
 */
function ensureRedisConnected(target: any, propertyKey: string, descriptor: PropertyDescriptor) {
    const originalMethod = descriptor.value;
  
    descriptor.value = async function (...args: any[]) {
        if(!(this as {isConnected: boolean})?.isConnected){
            if('establishConnection' in this && this.establishConnection instanceof Function) {
                await this.establishConnection();
            }
        }
        return originalMethod.apply(this, args);
    };
  }
export namespace redis {
    export const EnsureRedisConnected = ensureRedisConnected;
}
