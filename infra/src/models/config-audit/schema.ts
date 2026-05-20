export const configAuditIdProperty = {
  type: "integer",
};

const operationProperty = {
  type: "array",
  items: {
    type: "string",
    enum: ["APPROFILE", "RFPROFILE", "NETWORK"],
  },
};

const orgIdProperty = {
  type: "integer",
};

const infraItemIdProperty = {
  type: "integer",
};

const configDifferencesProperty = {
  type: "array",
  items:{
    type:"object"
  }
};

const macAddressProperty = {
  type: "string",
};

const createdAtProperty = {
  type: "string",
};

const updatedAtProperty = {
  type: "string",
};

export const configAuditProperty = {
  configAuditId: configAuditIdProperty,
  configDifferences: configDifferencesProperty,
  updatedAt: createdAtProperty,
  createdAt: updatedAtProperty,
  macAddress: macAddressProperty,
  infraItemId: infraItemIdProperty,
  orgId: orgIdProperty,
  venueName: {type: "string"},
  venueId: {type: "integer"}
};
