


export function util(
) {
}

function loadDataIfNotPresent(target: any, propertyKey: string, descriptor: PropertyDescriptor) {
    const originalMethod = descriptor.value;
  
    descriptor.value = async function (...args: any[]) {
        if(!(this as {isCacheInitialized: boolean})?.isCacheInitialized){
            if('initializeCache' in this && this.initializeCache instanceof Function) {
                await this.initializeCache();
            }
        }
        return originalMethod.apply(this, args);
    };
  }
export namespace util {
    export const LoadDataIfNotPresent = loadDataIfNotPresent;
}
