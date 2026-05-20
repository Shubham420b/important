import {CGW_TYPE, CgwEventType} from '../../../cgw';

export interface DeviceCapabilities {
  compatible?: string;
  model?: string;
  [k: string]: unknown;
}

type CapabilitiesExtractor = (rawData: any) => DeviceCapabilities | undefined;

const isPlainObject = (val: unknown): val is Record<string, unknown> =>
  val !== null && typeof val === 'object';

const extractFromCapabilitiesChanged: CapabilitiesExtractor = rawData => {
  const direct = rawData?.capabilities;
  if (isPlainObject(direct)) return direct as DeviceCapabilities;

  const changes: any[] = Array.isArray(rawData?.changes) ? rawData.changes : [];

  const capChange = changes.find(c => c?.changed === 'capabilities' && isPlainObject(c?.new));
  if (capChange) return capChange.new as DeviceCapabilities;

  const compatibleChange = changes.find(c => c?.changed === 'compatible' && typeof c?.new === 'string');
  const modelChange = changes.find(c => c?.changed === 'model' && typeof c?.new === 'string');
  if (compatibleChange || modelChange) {
    return {
      compatible: compatibleChange?.new,
      model: modelChange?.new,
    };
  }
  return undefined;
};

const extractFromInfraJoin: CapabilitiesExtractor = rawData => {
  const caps = rawData?.connect_message_payload?.params?.capabilities;
  return isPlainObject(caps) ? (caps as DeviceCapabilities) : undefined;
};

const registry: Partial<Record<CgwEventType, CapabilitiesExtractor>> = {
  [CGW_TYPE.CAPABILITIES]: extractFromCapabilitiesChanged,
  [CGW_TYPE.INFRA_JOIN]: extractFromInfraJoin,
};

export function hasExtractor(type: string | undefined): type is CgwEventType {
  return typeof type === 'string' && type in registry;
}

export function extractDeviceCapabilities(
  type: CgwEventType,
  rawData: any,
): DeviceCapabilities | undefined {
  return registry[type]?.(rawData);
}
