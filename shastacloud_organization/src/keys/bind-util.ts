import { BindingKey } from "@loopback/core";

export const createBinding = (namespace: string) => {
    const keySet: Set<string> = new Set<string>();
    return <T>(key: string) => {    
        if(keySet.has(key)){
            throw new Error(`Binding key '${namespace}.${key}' already exists`);
        }
        keySet.add(key);
        return BindingKey.create<T>(`${namespace}.${key}`);
    }
}