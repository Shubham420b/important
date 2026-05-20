import {dateProperty, infraItemIdProperty, macAddressProperty, orgIdProperty, venueIdProperty} from '../infrastructure';

const uuidProperty = {
  type: 'string',
  format: 'uuid',
}

const objectProperty = {
  type: 'object',
}

const statusProperty = {
  type: 'string',
  enum: ['COMPLETED', 'FAILED', 'INITIATED', 'IN_PROGRESS', 'ABORTED'],
}

const emailProperty = {
  type: 'string',
  format: 'email',
}

const userNameProperty = {
  type: 'string',
}

const commandNameProperty = {
  type: 'string',
  enum: ['REBOOT', 'BLINK', 'FACTORY_RESET', 'CONFIGURE', 'WIFI_SCAN', 'UPGRADE', 'SCRIPT', 'RTTY', 'POWER_CYCLE', 'CABLE_DIAGNOSTIC']
}

export const commandSearchProperty: any = {
    name: 'search',
    in: 'query',
    required: false,
    description: 'Search by Command Name, Status, User',
    schema: {type: 'string'}
}

export const commandHistoryOrderByProperty: any = {
    name: 'orderBy',
    in: 'query',
    required: true,
    description: 'Sort data by venueId, orgId, commandName, commandHistoryId, status, userName, executedAt, completedAt',
    schema: {
        type: 'string',
        default: 'commandHistoryId',
        maxLength: 100,
        enum: ['orgId', 'venueId', 'commandName', 'commandHistoryId', 'status', 'userName', 'executedAt', 'completedAt']
    }
}

export const commandHistoryProperty = {
  commandHistoryId: infraItemIdProperty,
  macAddress: macAddressProperty,
  status: statusProperty,
  payload: objectProperty,
  result: objectProperty,
  email: emailProperty,
  userName: userNameProperty,
  identityId: userNameProperty,
  commandName: commandNameProperty,
  ingestionTimeStamp: dateProperty,
  createdAt: dateProperty,
  uuid: uuidProperty,
  completedAt: dateProperty,
  executedAt: dateProperty,
  infraItemId: infraItemIdProperty,
  orgId: orgIdProperty,
  venueId: venueIdProperty,
}

