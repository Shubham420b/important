import {Entity, model, property, belongsTo} from '@loopback/repository';
import {TrieRouter} from '@loopback/rest';
import {descriptionMaxLength, referenceMaxLength, subjectMaxLength} from '../constants';
import {Identity} from './identity.model';
import {Organization} from './organization.model';

export const searchProperty: any = {
  name: 'search',
  in: 'query',
  required: false,
  description: 'Search by Ticket Name, Requester Name, Status, Severity, Organization, Venue, Category, UpdatedAt, External Reference',
  schema: {type: 'string', minimum: 3}
}

export const offsetProperty: any = {
  name: 'offset',
  in: 'query',
  description: 'Offset',
  schema: {type: 'integer', minimum: 0, default: 0}
}

export const limitProperty: any = {
  name: 'limit',
  in: 'query',
  description: 'Limit max tickets',
  schema: {type: 'integer', minimum: 1, default: 10}
}

export const ticketIdProperty = {
  type: 'number'
}

export const subjectProperty = {
  type: 'string',
  maxLength: subjectMaxLength
}

export const descriptionProperty = {
  type: 'string'
}

export const statusProperty = {
  type: 'number',
}

export const priorityProperty = {
  type: 'number',
  enum: [1, 2, 3, 4]
}

export const severityProperty = {
  type: 'number',
  enum: [1, 2, 3]
}

export const typeProperty = {
  type: 'string',
  enum: ['Bug', 'Improvement', 'New Feature', 'Incident', 'Others']
}

export const sourceProperty = {
  type: 'integer'
}

export const createdAtProperty = {
  type: 'string'
}

export const updatedAtProperty = {
  type: 'string'
}

export const resolutionDateProperty = {
  type: 'string'
}

export const tagsProperty = {
  type: 'array',
  items: {type: 'string'}
}

export const attachmentsProperty = {
  type: 'array',
  items: {
    type: 'object',
    additionalProperties: false,
    properties: {
      "filename": {
        type: 'string'
      }
    }
  }
}
export const macAddressProperty = {
  type: 'string'
}

export const orgIdProperty = {
  type: 'integer'
}

export const deviceIdProperty = {
  type: 'integer'
}

export const networkIdProperty = {
  type: 'integer'
}

export const infraIdProperty = {
  type: 'integer'
}

export const venueIdProperty = {
  type: 'integer'
}

export const orgNameProperty = {
  type: 'string'
}

export const venueNameProperty = {
  type: 'string'
}

export const deviceNameProperty = {
  type: 'string'
}

export const networkNameProperty = {
  type: 'string'
}

export const infraNameProperty = {
  type: 'string'
}

export const ticketReferenceProperty = {
  type: 'string',
  maxLength: referenceMaxLength
}

export const identityIdProperty = {
  type: 'string'
}

export const bodyProperty = {
  type: 'string'
}

export const ticketColumnProperty: any = {
  name: "columns",
  in: "query",
  description:
    "List of columns with comma separated [Status, Severity, Title, Description, Organization, Venue, Updated, Comment, Reportedby, Category, Sub-Category, Ticket reference, Committed Release]",
  schema: {type: "string", default: "Title,Status"},

};

export const orderProperty: any = {
  name: 'order',
  in: 'query',
  required: false,
  description: 'Sorting order',
  schema: {type: 'string', enum: ['DESC', 'ASC']}
}

export const orderkeyProperty: any = {
  name: 'orderkey',
  in: 'query',
  required: false,
  description: 'Sorting key',
  schema: {type: 'string', enum: ['subject', 'status', 'severity', 'requesterName', 'createdAt', 'updatedAt', 'category', 'subCategory', 'ticketReference', 'orgName', 'venueName', 'committedRelease']}
}

export const categoryProperty = {
  type: 'string',
  enum: ['Network', 'Business', 'Deployment', 'Roadmap']
}

export const subCategoryProperty = {
  type: 'string',
  enum: ['Organization', 'Venue', 'Devices', 'Infrastructure', 'Orders', 'Billing', 'Web UI', 'Hardware', 'Deployment', 'Clients', 'Subscription', 'Invoice', 'Hardware Delivery', 'Network']
}

export const freshworksTicketIdProperty = {
  type: 'integer'
}

export const articleDescriptionProperty = {
  type: 'string'
}

export const articleStatusProperty = {
  type: 'integer',
  enum: [1, 2]
}

export const articleTitleProperty = {
  type: 'string'
}

export const articleTagsProperty = {
  type: 'array',
  items: {type: 'string'}
}

export const hierarchyProperty = {
  type: 'array',
  items: {type: 'object'}
}

export const articleProperty = {
  description: articleDescriptionProperty,
  title: articleTitleProperty,
  status: articleStatusProperty,
  tags: articleTagsProperty
}

export const EmailArrayProperty = {
  type: 'array',
  items: {
    type: 'string',
  }
}

export const watcherArrayProperty = {
  type: 'array',
  items: {
    type: 'object',
    additionalProperties: false,
    properties: {
      email: {type: 'string', format: 'email'},
      name: {type: 'string'},
    },
  },
}

export const AttachmentArrayProperty = {
  type: 'array',
  items: {
    type: 'string',
  }
}

export const booleanProperty = {
  type: 'boolean'
}

export const idProperty = {
  type: 'number'
}

export const readProperty = {
  type: 'boolean'
}

export const committedReleaseProperty = {
  type: 'string'
}

export const emailProperty = {
  type: 'string',
  description: 'Email',
  maxLength: 256,
  format: 'email'
}

export const forwardProperty = {
  to_emails: EmailArrayProperty,
  body: bodyProperty,
  body_text: bodyProperty,
  id: idProperty,
  private: booleanProperty,
  userId: idProperty,
  support_email: emailProperty,
  source: sourceProperty,
  category: categoryProperty,
  ticket_id: ticketIdProperty,
  from_email: emailProperty,
  cc_emails: EmailArrayProperty,
  bcc_emails: EmailArrayProperty,
  created_at: createdAtProperty,
  updated_at: updatedAtProperty,
  attachments: AttachmentArrayProperty,
  deleted: booleanProperty,
  has_quoted_text: booleanProperty
}

export const replyCreateProperty = {
  body: bodyProperty,
  attachments: attachmentsProperty,
  identityId: {type: 'string'}
}

export const replyProperty = {
  body: bodyProperty,
  attachments: AttachmentArrayProperty,
  body_text: bodyProperty,
  id: idProperty,
  user_id: idProperty,
  from_email: emailProperty,
  cc_emails: EmailArrayProperty,
  bcc_emails: EmailArrayProperty,
  ticket_id: ticketIdProperty,
  replied_to: EmailArrayProperty,
  created_at: createdAtProperty,
  updated_at: updatedAtProperty
}

export const solutionProperty = {
  id: idProperty,
  type: idProperty,
  category_id: idProperty,
  folder_id: idProperty,
  hierarchy: hierarchyProperty,
  thumbs_up: idProperty,
  thumbs_down: idProperty,
  hits: idProperty,
  tags: tagsProperty,
  agent_id: idProperty,
  title: articleTitleProperty,
  description: articleDescriptionProperty,
  description_text: articleDescriptionProperty,
  status: statusProperty,
  created_at: createdAtProperty,
  updated_at: updatedAtProperty
}

export const nameProperty = {
  type: 'string'
}

export const errorProperty = {
  title: 'reportError',
  type: 'object',
  additionalProperties: true
}

export const categoriesProperty = {
  id: idProperty,
  name: nameProperty,
  description: descriptionProperty,
  created_at: createdAtProperty,
  updated_at: updatedAtProperty
}

export const companyIdsProperty = {
  type: 'array',
  items: {type: 'number'}
}

export const foldersProperty = {
  id: idProperty,
  name: nameProperty,
  description: descriptionProperty,
  parent_folder_id: idProperty,
  hierarchy: hierarchyProperty,
  articles_count: idProperty,
  sub_folders_count: idProperty,
  visibility: idProperty,
  created_at: createdAtProperty,
  updated_at: updatedAtProperty,
  company_ids: companyIdsProperty
}

export const ticketProperty = {
  ticketId: ticketIdProperty,
  freshworksTicketId: freshworksTicketIdProperty,
  subject: subjectProperty,
  requesterEmail: emailProperty,
  requesterName: nameProperty,
  description: descriptionProperty,
  status: statusProperty,
  priority: priorityProperty,
  severity: severityProperty,
  type: typeProperty,
  createdAt: createdAtProperty,
  updatedAt: updatedAtProperty,
  resolutionDate: resolutionDateProperty,
  tags: tagsProperty,
  attachments: attachmentsProperty,
  identityId: identityIdProperty,
  orgId: orgIdProperty,
  source: sourceProperty,
  orgName: orgNameProperty,
  deviceId: deviceIdProperty,
  venueId: venueIdProperty,
  infraId: infraIdProperty,
  networkId: networkIdProperty,
  venueName: venueNameProperty,
  networkName: networkNameProperty,
  deviceName: deviceNameProperty,
  infraName: infraNameProperty,
  category: categoryProperty,
  subCategory: subCategoryProperty,
  ticketReference: ticketReferenceProperty,
  macAddress: macAddressProperty,
  reportError: errorProperty,
  committedRelease: committedReleaseProperty,
  ccEmails: EmailArrayProperty
}
export const ticketIdPathProperty: any = {
  name: 'id',
  in: 'path',
  description: 'ticketId',
  schema: {type: 'integer', minimum: 1}
}

export const ticketStatusPathProperty: any = {
  name: 'status',
  in: 'path',
  description: 'status',
  schema: {type: 'string'}
}

// export const ticketPriorityPathProperty: any = {
//   name: 'priority',
//   in: 'path',
//   description:'priority',
//   schema:{type:'string'}
// }

export const orgIdPathProperty: any = {
  name: 'orgid',
  in: 'path',
  description: 'orgId',
  schema: {type: 'integer', minimum: 1}
}

@model({
  settings: {
    strict: true, postgresql: {schema: 'public', table: 'Ticket'},
    foreignKeys: {
      fkUserTypeId: {
        name: 'fk_identity_id',
        entity: 'Identity',
        entityKey: 'identity_id',
        foreignKey: 'identity_id',
        onDelete: 'CASCADE',
        onUpdate: 'SET NULL'
      },
      fkOrgId: {
        name: 'fk_org_id',
        entity: 'Organization',
        entityKey: 'org_id',
        foreignKey: 'org_id',
        onDelete: 'CASCADE',
        onUpdate: 'SET NULL'
      },
    },
  }
})
export class Ticket extends Entity {
  @property({
    type: 'number',
    id: true,
    generated: true,
    postgresql: {
      columnName: 'ticket_id',
    }
  })
  ticketId?: number;

  @property({
    type: 'boolean',
    default: true,
    postgresql: {
      columnName: 'is_active',
      nullable: 'YES',
      default: true,
    }
  })
  isActive?: boolean;

  @property({
    type: 'number',
    postgresql: {
      columnName: 'freshworks_ticket_id',
    }
  })
  freshworksTicketId: number;

  @property({
    type: 'string',
    required: true,
    postgresql: {
      columnName: 'subject',
    }
  })
  subject: string;


  @property({
    type: 'string',
    required: true,
    postgresql: {
      columnName: 'description',
    }
  })
  description: string;

  @property({
    type: 'number',
    required: true,
    postgresql: {
      columnName: 'status',
    }
  })
  status: number;

  // @property({
  //   type: 'number',
  //   required: true,
  //   postgresql: {
  //     columnName: 'priority',
  //   }
  // })
  // priority: number;

  @property({
    type: 'number',
    required: true,
    postgresql: {
      columnName: 'severity',
    }
  })
  severity: number;

  @property({
    type: 'string',
    //required: true,
    postgresql: {
      columnName: 'type',
    }
  })
  type: string;

  @property({
    type: 'date',
    postgresql: {
      columnName: 'created_at',
    }
  })
  createdAt: string;

  @property({
    type: 'date',
    postgresql: {
      columnName: 'updated_at',
    }
  })
  updatedAt?: string;

  @property({
    type: 'number',
    required: true,
    postgresql: {
      columnName: 'source',
    }
  })
  source: number;

  @property({
    type: 'date',
    nullable: true,
    postgresql: {
      columnName: 'resolution_date',
      nullable: 'YES'
    }
  })
  resolutionDate: string;

  @property({
    type: 'array',
    itemType: 'string',
    postgresql: {
      columnName: 'tags',
      dataType: 'varchar[]',
    }
  })
  tags?: string[];

  @property({
    type: 'array',
    itemType: 'object',
    postgresql: {
      columnName: 'attachments',
    }
  })
  attachments?: object[];

  @property({
    type: 'string',
    required: true,
    postgresql: {
      columnName: 'requester_email'
    }
  })
  requesterEmail: string;

  @property({
    type: 'string',
    postgresql: {
      columnName: 'requester_name',
    }
  })
  requesterName: string;

  @property({
    type: 'string',
    postgresql: {
      columnName: 'org_name',
    }
  })
  orgName: string;

  @property({
    type: 'string',
    postgresql: {
      columnName: 'category',
    }
  })
  category: string;

  @property({
    type: 'number',
    postgresql: {
      columnName: 'venue_id',
    }
  })
  venueId: number;

  @property({
    type: 'string',
    postgresql: {
      columnName: 'venue_name',
    }
  })
  venueName: string;

  @property({
    type: 'number',
    postgresql: {
      columnName: 'device_id',
    }
  })
  deviceId: number;

  @property({
    type: 'string',
    postgresql: {
      columnName: 'device_name',
    }
  })
  deviceName: string;

  @property({
    type: 'number',
    postgresql: {
      columnName: 'network_id',
    }
  })
  networkId: number;

  @property({
    type: 'string',
    postgresql: {
      columnName: 'network_name',
    }
  })
  networkName: string;

  @property({
    type: 'number',
    postgresql: {
      columnName: 'infra_id',
    }
  })
  infraId: number;

  @property({
    type: 'string',
    postgresql: {
      columnName: 'infra_name',
    }
  })
  infraName: string;

  @property({
    type: 'boolean',
    default: true,
    postgresql: {
      columnName: 'read',
      default: true
    }
  })
  read: boolean;

  @property({
    type: 'string',
    postgresql: {
      columnName: 'sub_category',
    }
  })
  subCategory: string;

  @property({
    type: 'string',
    postgresql: {
      columnName: 'ticket_reference',
    }
  })
  ticketReference: string;

  @property({
    type: 'number',
    default: 0,
    postgresql: {
      columnName: 'comment_count',
      default: 0
    }
  })
  commentCount: number;

  @property({
    type: 'string',
    postgresql: {
      columnName: 'committed_release'
    },
  })
  committedRelease?: string;

  @property({
    type: 'array',
    itemType: 'string',
    postgresql: {
      columnName: 'cc_emails',
      dataType: 'varchar[]',
      nullable: 'YES'
    }
  })
  ccEmails?: string[];

  @belongsTo(() => Identity, {name: 'belongsToIdentity'}, {name: 'identity_id'})
  identityId: string;

  @belongsTo(() => Organization, {name: 'tktHasOneOrg'}, {name: 'org_id'})
  orgId: number;
  // Define well-known properties here

  // Indexer property to allow additional data
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  [prop: string]: any;

  constructor(data?: Partial<Ticket>) {
    super(data);
  }
}

export interface TicketRelations {
  // describe navigational properties here
  belongsToIdentity: Identity,
  tktHasOneOrg: Organization,
}

export type TicketWithRelations = Ticket & TicketRelations;
