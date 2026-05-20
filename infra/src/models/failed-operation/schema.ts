export const failedOperationIdProperty = {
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

const nextRetryTimeProperty = {
  type: "integer",
};

const macAddressProperty = {
  type: "string",
};

export const failedOperationProperty = {
  failedOperationId: failedOperationIdProperty,
  nextRetryTime: nextRetryTimeProperty,
  operation: operationProperty,
  macAddress: macAddressProperty,
  infraItemId: infraItemIdProperty,
  orgId: orgIdProperty,
  venueName: {type: "string"},
  venueId: {type: "integer"}
};
