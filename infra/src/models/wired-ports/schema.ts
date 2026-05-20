import {apDuplexInheritProperty, apSpeedInheritProperty, apStatusInheritProperty, apTaggedVlansInheritProperty, apVlanInheritProperty, booleanDefaultFalseProperty} from '../approfile';
import {bpduGuardInheritProperty, inheritProp, lldpInheritProperties, poeInheritProperty, stormControlInheritProperty, switchDuplexInheritProperty, switchEnableInheritProperty, switchSpeedInheritProperty, switchTaggedVlansInheritProperty, switchUntaggedVlanInheritProperty, trustInheritProperty, voiceVlanInheritProperty} from '../switch-config';

const portIdProperty = {
  type: 'number',
  minimum: 1,
}

const portNameProperty = {
  type: 'string'
}

export const notesProperty = {
  type: 'string',
  maxLength: 255
}

const apPortConfigProperty = {
  type: 'object',
  additionalProperties: false,
  properties: {
    speed:  apSpeedInheritProperty,
    duplex: apDuplexInheritProperty,
    status: apStatusInheritProperty,
    vlan: apVlanInheritProperty,
    taggedVlans: apTaggedVlansInheritProperty
  }
}

const edgePortInheritProperty = {
  default: "inherit",
  anyOf: [inheritProp, booleanDefaultFalseProperty],
}

const ipSrcGuardInheritProperty = {
  default: "inherit",
  anyOf: [inheritProp, booleanDefaultFalseProperty],
}

const switchPortConfigProperty = {
  type: 'object',
  additionalProperties: false,
  properties: {
    speed:  switchSpeedInheritProperty,
    duplex: switchDuplexInheritProperty,
    enabled: switchEnableInheritProperty,
    vlan: switchUntaggedVlanInheritProperty,
    taggedVlans: switchTaggedVlansInheritProperty,
    poe: poeInheritProperty,
    lldp: lldpInheritProperties,
    voiceVlan: voiceVlanInheritProperty,
    bpduGuard: bpduGuardInheritProperty,
    stormControl: stormControlInheritProperty,
    trustedPort:  trustInheritProperty,
    edgePort: edgePortInheritProperty,
    ipSrcGuard: ipSrcGuardInheritProperty,

  }
}

export const wiredAPPortProperty:any = {
  type: "object",
  additionalProperties: false,
  required: ['portId'],
  properties: {
    portId: portIdProperty,
    portName: portNameProperty,
    portConfig: apPortConfigProperty,
    notes: notesProperty
  },
}

export const wiredSwitchPortProperty:any = {
  type: "object",
  additionalProperties: false,
  required: ['portId'],
  properties: {
    portId: portIdProperty,
    portName: portNameProperty,
    portConfig: switchPortConfigProperty,
    notes: notesProperty
  },
}

export const portIdQueryProperty: any = {
  name: 'portId',
  in: 'query',
  required: false,
  description: 'Filter by specific port ID',
  schema: {type: 'integer', minimum: 1}
}
