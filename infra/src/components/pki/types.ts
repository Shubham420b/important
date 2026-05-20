export interface PkiRoute {
  CDS: string;        // Cloud Discovery Service URL
  CERTAUTH: string;   // Cert Authority endpoint (EST / OAuth2)
}

export interface DeviceConfig {
  mac_address: string;
  controller_endpoint?: string;
  metadata?: string;
  organization_id?: string;
  created_at?: string;
  updated_at?: string;
}
