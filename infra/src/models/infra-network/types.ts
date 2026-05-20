export const NETWORK_BANDS = ['2G', '6G', '5G'] as const;
export type NetworkBand = typeof NETWORK_BANDS[number];
