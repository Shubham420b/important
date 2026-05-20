import { CGWBindings } from "./keys";

export const ConfigMap = {
    [CGWBindings.CGW_ENABLED.key]: (options?: {}):boolean => {
        return process.env?.CGW_ENABLED == 'true';
    },
}
