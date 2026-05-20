export const networkTypeIdProperty = {
  type: 'integer'
}

export const networkTypeNameProperty = {
  type: 'string'
}

export const networkTypeProperty = {
  networkId: networkTypeIdProperty,
  networkTypeName: networkTypeNameProperty
}
export const networkTypeQueryProperty: any = {
  name: 'networkType',
  in: 'query',
  required: false,
  description: 'NetworkType must be comma seperated',
  schema: {type: 'string', maxLength: 100}
}
export const bandTypeQueryProperty: any = {
  name: 'bandType',
  in: 'query',
  required: false,
  description: 'BandType must be comma seperated',
  schema: {type: 'string', maxLength: 100}
}
