import { Entity, model, property } from '@loopback/repository';
import { AddressSchemaRequest,  radiusLocationProperty, venueNameProperty } from '.';
import { SchemaObject } from '@loopback/rest';

/***
 * 
 * Model class for Job
 * @file job.model.ts
 * @description Define Job's parameters.
 * @author Abhishek Verma 
 * @since 28 Oct 2025
 */

export const jobIdPathProperty: any ={
  name: 'jobId',
  in: 'path',
  description:'jobId',
  schema:{type:'string', format:'uuid'},
}

export const jobIdProperty = {
    type: 'string',
    format: 'uuid',
    description: 'Unique job identifier',
};
  
export const jobStatusProperty = {
    type: 'string',
    enum: ['in_progress', 'completed', 'failed', 'aborted'],
    description: 'Current status of the job',
};
  
export const jobMessageProperty = {
    type: 'string',
    description: 'Descriptive message about the job progress or result',
}

export const duplicationOptionsProperty = {
    type: 'object',
    properties: {
      profiles: {
        type: 'string',
        enum: ['default','duplicate', 'inherit'],
      },
      networks: {
        type: 'string',
        enum: ['inherit','duplicate', 'none'],
      },
      infrastructureShells: {
        type: 'string',
        enum: ['duplicate', 'none'],
      },
      firmwareRelease: {
        type: 'string',
        enum: ['venue_release', 'msp_default'],
      },
    },
    required: ['profiles', 'networks', 'infrastructureShells', 'firmwareRelease'],
  };

export const jobProperty = {
    venueName:venueNameProperty,
    state: {
      type: "number",
      enum: [1,2,3,4],
    },
    reason: radiusLocationProperty,
    duplicateOptions: duplicationOptionsProperty,
    
}
export const jobResponseProperty = {
    jobId: jobIdProperty,
    status: jobStatusProperty,
    message: jobMessageProperty,
  }

export const jobRequestProperty = {
    ...jobProperty,
    venueAddress:AddressSchemaRequest as SchemaObject,
  }

@model({ settings: { strict: true, postgresql: { schema: 'public', table: 'job' } } })
export class job extends Entity {
    @property({
        type: 'string',
        id: true,
        postgresql: {columnName: 'job_id', dataType: 'UUID'},
        defaultFn: 'uuid_v4',
      })
    jobId?: string;
    @property({
        type: 'string',
        required: true,
        postgresql: {
            columnName: 'action',
        }
    })
    action: string;
    @property({
        type: 'string',
        jsonSchema: {
            enum: ['in_progress', 'success', 'failed', 'aborted'],
        },
        postgresql: {
            columnName: 'status',
        }
    })
    status: string
    @property({
        type: 'object',
        postgresql: {
            columnName: 'initiated_by',
            dataType: 'JSONB'
        }
    })
    initiatedBy: object;
    @property({
        type: 'object',
        postgresql: {
          columnName: 'payload',
          dataType: 'JSONB'
        }
      })
    payload?: object;
    @property({
        type: 'object',
        postgresql: {
          columnName: 'metadata',
          dataType: 'JSONB'
        }
      })
    metadata?: object;
    @property({
        type: 'object',
        postgresql: {
          columnName: 'result',
          dataType: 'JSONB'
        }
      })
    result?: object;
    @property({
        type: 'object',
        postgresql: {
          columnName: 'counter',
          dataType: 'JSONB'
        }
      })
    counter?: object;  
    @property({
        type: 'date',
        default: () => new Date(),
        postgresql: {
          columnName: 'initiated_at',
        }
      })
    initiatedAt?: Date
      @property({
        type: 'date',
        default: () => new Date(),
        postgresql: {
          columnName: 'updated_at',
        }
      })
    updatedAt?: Date
      @property({
        type: 'date',
        default: () => new Date(),
        postgresql: {
          columnName: 'completed_at',
        }
      })
    completedAt?: Date
    @property({
      type: 'string',
      postgresql: {
          columnName: 'error_message',
      }
     })
    errorMessage: string; 

    constructor(data?: Partial<job>) {
        super(data);
    }
}

export interface jobRelations {
    // describe navigational properties here
}

export type jobWithRelations = job & jobRelations;
