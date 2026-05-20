import {addressLineMaxLength, minLengthString} from '../../constants/string';
/***
 *
 * Address constraint
 * @file address.model.ts
 * @description Address and its fields definitions
 * @author Ajay Kumawat
 * @since 24 Jun 2022
 */
const addressLineProperty = {
  type: 'string',
  maxLength: addressLineMaxLength,
  minLength: minLengthString,
  // pattern:"^[a-zA-Z0-9]+(([',. -][a-zA-Z0-9 ])?[a-zA-Z0-9]*)*$"
}
const latitudeProperty = {
  type: 'number',
  minimum: -90,
  maximum: 90
}
const longitudeProperty = {
  type: 'number',
  minimum: -180,
  maximum: 180
}
export const AddressProperty = {
  addressLine: addressLineProperty,
  latitude: latitudeProperty,
  longitude: longitudeProperty
}
export const AddressSchemaRequest = {
  title: 'AddressRequest',
  type: 'object',
  additionalProperties: false,
  required: ['addressLine'],
  properties: AddressProperty
}
export const AddressSchemaResponse = {
  title: 'AddressResponse',
  type: 'object',
  additionalProperties: false,
  properties: AddressProperty
}
