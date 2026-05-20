/* eslint-disable */
import {BindingScope, inject, injectable} from '@loopback/core';
import {repository} from '@loopback/repository';
import {Request, RestBindings} from '@loopback/rest';
import {PromisePool} from '@supercharge/promise-pool/dist/promise-pool';
import axios from 'axios';
import {AbortController} from "node-abort-controller";
import {BaseLogger} from '../logging';
import {IdentityRepository} from '../repositories';
import {SERVICE_TIMEOUT} from '../utils/error';
import {AWSBindings, S3ClientHandler} from '../components/aws';
import {KafkaBindings, KafkaProducerHandler} from '../components';
import {CacheBindings, InfraTypeCache} from '../components/cache';
import {searchBySeverity} from '../constants';
const {exec} = require('child_process');
const path = require('path')

var FormData = require('form-data');
var fs = require('fs');

@injectable({scope: BindingScope.TRANSIENT})
export class TicketApiService extends BaseLogger {
  constructor(
    @repository(IdentityRepository)
    public identityRepository: IdentityRepository,
    @inject(AWSBindings.S3_HANDLER)
    protected s3Client: S3ClientHandler,
    @inject(RestBindings.Http.REQUEST, {optional: true})
    protected req: Request,
    @inject(KafkaBindings.PRODUCER_HANDLER)
    private producer: KafkaProducerHandler,
    @inject(CacheBindings.INFRA_TYPE_CACHE)
    private infraTypeCache: InfraTypeCache,) {
    super({method: req?.method || 'ticketapiservice', identifier: 'TicketAPIService', url: req?.url || 'URL//', os: Util.currentOS(req?.headers), browser: Util.currentBrowser(req?.headers)})

  }

  async callFreshDeskAPI(method: string, url: string, data: (object | null)) {

    var timeout;

    try {

      const controller = new AbortController();
      const {signal} = controller;
      const request = {
        method: method,
        url: url,
        headers: {
          'Content-Type': 'application/json',
          'Authorization': `Basic ${process.env.FRESHDESK_API_KEY_TOKEN}`,
        },
        data: data,
        signal: signal

      };

      timeout = setTimeout(() => {
        controller.abort();
      }, SERVICE_TIMEOUT);
      const res = await axios(request);
      if (timeout) {
        clearTimeout(timeout);
      }
      const ret: MAPI = {
        data: res.data,
        error: null
      };
      return ret;
    } catch (e) {
      if (timeout) {
        clearTimeout(timeout);
      }
      const ret: MAPI = {
        data: null,
        error: e
      };
      return ret;
    }

  }

  async createTicket(data: object) {
    try {
      this.info(`createTicket: ${JSON.stringify(data)}`);
      const urlstring = CONSTANT.TICKET_ROUTE.TICKET;
      const res = await this.callFreshDeskAPI('POST', urlstring, data);

      return res;

    } catch (e) {
      const ret: MAPI = {
        data: null,
        error: e
      };
      return ret;
    }
  }

  async getAllTickets(query: any) {
    try {
      var urlstring = CONSTANT.TICKET_ROUTE.TICKET;
      if (query != null) {
        urlstring = urlstring + '?' + query;
      }
      const res = await this.callFreshDeskAPI('GET', urlstring, null);

      return res;

    } catch (e) {
      const ret: MAPI = {
        data: null,
        error: e
      };
      return ret;
    }
  }

  async getTicketById(ticketId: any, query: any) {
    try {

      this.info(`getTicketById: ${ticketId}`);
      // const query = '/conversations';
      var urlstring = '';
      if (query == null) {
        urlstring = CONSTANT.TICKET_ROUTE.TICKET + '/' + ticketId;
      } else {
        urlstring = CONSTANT.TICKET_ROUTE.TICKET + '/' + ticketId + query;
      }
      const res = await this.callFreshDeskAPI('GET', urlstring, null);

      return res;

    } catch (e) {
      const ret: MAPI = {
        data: null,
        error: e
      };
      return ret;
    }
  }

  async deleteTicket(ticketId: any) {
    try {
      this.info(`deleteTicket: ${ticketId}`);
      const urlstring = CONSTANT.TICKET_ROUTE.TICKET + '/' + ticketId;
      const res = await this.callFreshDeskAPI('DELETE', urlstring, null);

      return res;

    } catch (e) {
      const ret: MAPI = {
        data: null,
        error: e
      };
      return ret;
    }
  }

  async deleteMultipleTickets(ticketArr: any) {
    try {
      this.info(`deleteMultipleTickets: ${ticketArr}`);
      const urlstring = CONSTANT.TICKET_ROUTE.TICKET + '/bulk_delete';
      var data = {"bulk_action": {"ids": ticketArr}}
      const res = await this.callFreshDeskAPI('POST', urlstring, data);

      return res;

    } catch (e) {
      const ret: MAPI = {
        data: null,
        error: e
      };
      return ret;
    }
  }

  async updateTicket(data: object, ticketId: any) {
    try {
      this.info(`updateTicket:[${ticketId}]: ${JSON.stringify(data)}`);
      const urlstring = CONSTANT.TICKET_ROUTE.TICKET + '/' + ticketId;
      const res = await this.callFreshDeskAPI('PUT', urlstring, data);

      return res;

    } catch (e) {
      const ret: MAPI = {
        data: null,
        error: e
      };
      return ret;
    }
  }

  async attachmentForm(data: any) {
    var formdata = new FormData();
    if (data.status) {formdata.append('status', data.status);}
    if (data.email) {formdata.append('email', data.email);}
    if (data.name) {formdata.append('name', data.name);}
    if (data.subject) {formdata.append('subject', data.subject);}
    if (data.type) {formdata.append('type', data.type);}
    if (data.source) {formdata.append('source', data.source);}
    if (data.tags) {formdata.append('tags', data.tags);}
    if (data.description) {formdata.append('description', data.description);}
    if (data.priority) {formdata.append('priority', data.priority);}
    if (data.body) {formdata.append('body', data.body);}
    if (data.user_id) {formdata.append('user_id', data.user_id);}
    if (data.incoming) {formdata.append('incoming', data.incoming);}
    if (data.private) {formdata.append('private', data.private);}
    if (data.subject) {formdata.append('tags[]', `${process.env.NODE_ENV}`);}
    if (data.ccEmails?.length) {
      for (const email of data.ccEmails) {
        formdata.append('cc_emails[]', email);
      }
    }
    if (data.requester_id) {formdata.append('requester_id', data.requester_id);}
    const excludedFields = ["email",
      "name",
      "subject",
      "description",
      "status",
      "priority",
      "type",
      "source",
      "tags",
      "attachments",
      "body",
      "incoming",
      "private",
      "user_id",
      "identityId",
      "ccEmails",
      "requester_id"];
    var customFields = Util._objectWithoutProperties(data, excludedFields);
    for (const key in customFields) {
      var key1 = key;
      const i = "cf_" + key1.toLowerCase();
      formdata.append(`custom_fields[${i}]`, customFields[key]);
    }
    for (let i = 0; i < data?.attachments?.length; i++) {
      var newFilename = decodeURIComponent(data?.attachments[i]?.filename);
      this.info(`attachmentForm: Uploading file: ${data?.attachments[i]?.filename}`);
      var params = {
        Bucket: `${process.env.BUCKET}`,
        Key: `${process.env.TICKET_FOLDER}/${newFilename}`
      };

      try {
        await this.s3Client.headObject(params);
      } catch (error) {
        if (error.name === 'NotFound') {
          this.info(`attachmentForm: File not found in s3 bucket`);
          continue;
        } else {
          this.info(`attachmentForm: S3 error`);
          continue;
        }
      }

      const s3Obj: any = await this.s3Client.getObject(params);
      if (s3Obj?.Body) {
        const readStream = s3Obj.Body as NodeJS.ReadableStream;
        const writeStream = fs.createWriteStream(`${data.attachments[i].filename}`);
        var stream = readStream.pipe(writeStream);

        var end = new Promise(function (resolve, reject) {
          stream.on('finish', () => resolve(1));
          stream.on('error', () => {console.log('ERROR IN STREAM'); reject;});
        });

        var end1 = new Promise(async function (resolve) {
          const x = await end;
          console.log('STREAM END');
          resolve(1);
        });

        await end1;
        formdata.append('attachments[]', fs.createReadStream(`${data.attachments[i].filename}`));
        this.s3Client.deleteObject(params);
      } else {
        this.error(`Error: Unable to get ${params.Key}: `, JSON.stringify(s3Obj));
      }
    }
    return formdata;
  }

  async deleteFiles(attachments: any) {
    try {
      for (let i = 0; i < attachments.length; i++) {
        await fs.unlink(`${attachments[i].filename}`, function (err: any) {
          if (err && err.code == 'ENOENT') {
            console.info("File doesn't exist, won't remove it.");
          } else if (err) {
            console.error("Error occurred while trying to remove file");
          } else {
            console.log('successfully deleted file ', `${attachments[i].filename}`);
          }
        });
      }
    } catch (error) {
      console.error('there was an error:', error.message);
    }
  }

  async forwardTicket(data: object, ticketId: any) {
    try {
      this.info(`forwardTicket:[${ticketId}]: ${JSON.stringify(data)}`);
      const urlstring = CONSTANT.TICKET_ROUTE.TICKET + '/' + ticketId + '/' + 'forward';
      const res = await this.callFreshDeskAPI('POST', urlstring, data);

      return res;

    } catch (e) {
      const ret: MAPI = {
        data: null,
        error: e
      };
      return ret;
    }
  }

  async createReply(data: any, ticketId: any) {
    try {
      this.info(`createReply:[${ticketId}]: ${JSON.stringify(data)}`);
      const urlstring = CONSTANT.TICKET_ROUTE.TICKET + '/' + ticketId + '/' + 'reply';
      const res = await this.callFreshDeskAPI('POST', urlstring, data);

      return res;

    } catch (e) {
      const ret: MAPI = {
        data: null,
        error: e
      };
      return ret;
    }
  }

  async createNote(data: any, ticketId: any) {
    try {
      this.info(`createNote:[${ticketId}]: ${JSON.stringify(data)}`);
      const urlstring = CONSTANT.TICKET_ROUTE.TICKET + '/' + ticketId + '/' + 'notes';
      const res = await this.callFreshDeskAPI('POST', urlstring, data);

      return res;

    } catch (e) {
      const ret: MAPI = {
        data: null,
        error: e
      };
      return ret;
    }
  }

  async createTicketWithAttachment(data: object) {
    try {
      this.info(`createTicketWithAttachment: ${JSON.stringify(data)}`);
      const url = CONSTANT.TICKET_ROUTE.TICKET;
      const request = {
        method: 'POST',
        url: url,
        headers: {
          'Content-Type': 'multipart/form-data',
          'Authorization': `Basic ${process.env.FRESHDESK_API_KEY_TOKEN}`,
          'Access-Control-Allow-Origin': `https://s3.ap-south-1.amazonaws.com/.`
        },
        maxBodyLength: Infinity,
        maxContentLength: Infinity,
        data: data
      };
      const res = await axios(request);
      const ret: MAPI = {
        data: res.data,
        error: null
      };
      return ret;
    } catch (e) {
      const ret: MAPI = {
        data: null,
        error: e
      };
      return ret;
    }
  }

  async createNoteWithAttachment(data: object, ticketId: number | undefined) {
    try {
      this.info(`createNoteWithAttachment: ${JSON.stringify(data)}`);
      const url = CONSTANT.TICKET_ROUTE.TICKET + '/' + ticketId + '/notes';
      const request = {
        method: 'POST',
        url: url,
        headers: {
          'Content-Type': 'multipart/form-data',
          'Authorization': `Basic ${process.env.FRESHDESK_API_KEY_TOKEN}`,
        },
        maxBodyLength: Infinity,
        maxContentLength: Infinity,
        data: data
      };
      const res = await axios(request);
      const ret: MAPI = {
        data: res.data,
        error: null
      };
      return ret;
    } catch (e) {
      const ret: MAPI = {
        data: null,
        error: e
      };
      return ret;
    }
  }

  async updateTicketWithAttachment(data: any, ticketId: any) {
    try {
      this.info(`updateTicketWithAttachment:[${ticketId}]: ${JSON.stringify(data)}`);
      const url = CONSTANT.TICKET_ROUTE.TICKET + '/' + ticketId;
      const request = {
        method: 'PUT',
        url: url,
        headers: {
          'Content-Type': 'multipart/form-data',
          'Authorization': `Basic ${process.env.FRESHDESK_API_KEY_TOKEN}`,
        },
        maxBodyLength: Infinity,
        maxContentLength: Infinity,
        data: data
      };
      const res = await axios(request);
      const ret: MAPI = {
        data: res.data,
        error: null
      };
      return ret;
    } catch (e) {
      const ret: MAPI = {
        data: null,
        error: e
      };
      return ret;
    }
  }

  async deleteAttachment(attachmentId: string) {
    try {
      const urlstring = CONSTANT.TICKET_ROUTE.ATTACHMENT + '/' + attachmentId;
      const res = await this.callFreshDeskAPI('DELETE', urlstring, null);

      return res;

    } catch (e) {
      const ret: MAPI = {
        data: null,
        error: e
      };
      return ret;
    }
  }

  async searchTicket(query: string) {
    try {
      const urlstring = CONSTANT.TICKET_ROUTE.SEARCH_TICKET + '?query=' + query;
      const res = await this.callFreshDeskAPI('GET', urlstring, null);

      return res;

    } catch (e) {
      const ret: MAPI = {
        data: null,
        error: e
      };
      return ret;
    }
  }

  async getContacts(query: string) {
    try {
      const urlstring = CONSTANT.TICKET_ROUTE.CONTACT + '?' + query;
      const res = await this.callFreshDeskAPI('GET', urlstring, null);

      return res;

    } catch (e) {
      const ret: MAPI = {
        data: null,
        error: e
      };
      return ret;
    }
  }

  async createContact(data: object) {
    try {
      this.info(`createContact: ${JSON.stringify(data)}`);
      const urlstring = CONSTANT.TICKET_ROUTE.CONTACT;
      const res = await this.callFreshDeskAPI('POST', urlstring, data);

      return res;

    } catch (e) {
      const ret: MAPI = {
        data: null,
        error: e
      };
      return ret;
    }
  }

  async updateContact(data: object, contactId: number) {
    try {
      this.info(`updateContact:[${contactId}]: ${JSON.stringify(data)}`);
      const urlstring = CONSTANT.TICKET_ROUTE.CONTACT + '/' + contactId;
      const res = await this.callFreshDeskAPI('PUT', urlstring, data);

      return res;

    } catch (e) {
      const ret: MAPI = {
        data: null,
        error: e
      };
      return ret;
    }
  }

  async deleteContact(contactId: number) {
    try {
      this.info(`deleteContact: ${contactId}`);
      const urlstring = CONSTANT.TICKET_ROUTE.CONTACT + '/' + contactId + '/hard_delete?force=true';
      //const urlstring = CONSTANT.TICKET_ROUTE.CONTACT + '/' + contactId;
      const res = await this.callFreshDeskAPI('DELETE', urlstring, null);

      return res;

    } catch (e) {
      const ret: MAPI = {
        data: null,
        error: e
      };
      return ret;
    }
  }

  async listContacts() {
    try {
      this.info(`listContacts`);
      const urlstring = CONSTANT.TICKET_ROUTE.CONTACT;
      // const urlstring = CONSTANT.TICKET_ROUTE.Contact + '?state=deleted';
      const res = await this.callFreshDeskAPI('GET', urlstring, null);

      return res;

    } catch (e) {
      const ret: MAPI = {
        data: null,
        error: e
      };
      return ret;
    }
  }

  async getContact(contactId: number) {
    try {
      this.info(`getContact: ${contactId}`);
      const urlstring = CONSTANT.TICKET_ROUTE.CONTACT + '/' + contactId;
      const res = await this.callFreshDeskAPI('GET', urlstring, null);

      return res;

    } catch (e) {
      const ret: MAPI = {
        data: null,
        error: e
      };
      return ret;
    }
  }

  async listContactsByEmail(query: any) {
    try {
      this.info(`listContacts`);
      const urlstring = CONSTANT.TICKET_ROUTE.CONTACT + query;
      // const urlstring = CONSTANT.TICKET_ROUTE.Contact + '?state=deleted';
      const res = await this.callFreshDeskAPI('GET', urlstring, null);

      return res;

    } catch (e) {
      const ret: MAPI = {
        data: null,
        error: e
      };
      return ret;
    }
  }

  async createCompany(data: object) {
    try {
      this.info(`createCompany: ${JSON.stringify(data)}`);
      const urlstring = CONSTANT.TICKET_ROUTE.COMPANY;
      const res = await this.callFreshDeskAPI('POST', urlstring, data);

      return res;

    } catch (e) {
      const ret: MAPI = {
        data: null,
        error: e
      };
      return ret;
    }
  }

  async updateCompany(data: object, companyId: number) {
    try {
      this.info(`updateCompany:[${companyId}]: ${JSON.stringify(data)}`);
      const urlstring = CONSTANT.TICKET_ROUTE.COMPANY + '/' + companyId;
      const res = await this.callFreshDeskAPI('PUT', urlstring, data);

      return res;

    } catch (e) {
      const ret: MAPI = {
        data: null,
        error: e
      };
      return ret;
    }
  }

  async deleteCompany(companyId: any) {
    try {
      this.info(`deleteCompany: ${companyId}`);
      const urlstring = CONSTANT.TICKET_ROUTE.COMPANY + '/' + companyId;
      const res = await this.callFreshDeskAPI('DELETE', urlstring, null);

      return res;

    } catch (e) {
      const ret: MAPI = {
        data: null,
        error: e
      };
      return ret;
    }
  }

  async createAgent(data: object) {
    try {
      this.info(`createAgent: ${JSON.stringify(data)}`);
      const urlstring = CONSTANT.TICKET_ROUTE.AGENT;;
      const res = await this.callFreshDeskAPI('POST', urlstring, data);

      return res;

    } catch (e) {
      const ret: MAPI = {
        data: null,
        error: e
      };
      return ret;
    }
  }

  async updateAgent(data: object, agentId: number) {
    try {
      this.info(`updateAgent:[${agentId}]: ${JSON.stringify(data)}`);
      const urlstring = CONSTANT.TICKET_ROUTE.AGENT + '/' + agentId;
      const res = await this.callFreshDeskAPI('PUT', urlstring, data);

      return res;

    } catch (e) {
      const ret: MAPI = {
        data: null,
        error: e
      };
      return ret;
    }
  }

  async deleteAgent(agentId: number) {
    try {
      this.info(`deleteAgent: ${agentId}`);
      const urlstring = CONSTANT.TICKET_ROUTE.AGENT + '/' + agentId;
      const res = await this.callFreshDeskAPI('DELETE', urlstring, null);

      return res;

    } catch (e) {
      const ret: MAPI = {
        data: null,
        error: e
      };
      return ret;
    }
  }

  async getAgent(agentId: number) {
    try {
      this.info(`getAgent: ${agentId}`);
      const urlstring = CONSTANT.TICKET_ROUTE.AGENT + '/' + agentId;
      const res = await this.callFreshDeskAPI('GET', urlstring, null);

      return res;

    } catch (e) {
      const ret: MAPI = {
        data: null,
        error: e
      };
      return ret;
    }
  }
  async getLatestConversations(ticketId: any) {
    try {
      this.info(`getTicketById: ${ticketId}`);
      //const query = `?page=${page}`;
      const urlstring = CONSTANT.TICKET_ROUTE.TICKET + '/' + ticketId + '/conversations';
      const res = await this.callFreshDeskAPI('GET', urlstring, null);

      return res;

    } catch (e) {
      const ret: MAPI = {
        data: null,
        error: e
      };
      return ret;
    }
  }
  async getConversationsWithPagination(ticketId: any, page: number = 1) {
    try {
      this.info(`getTicketById: ${ticketId}, page: ${page}`);
      const query = `?page=${page}`;
      const urlstring = CONSTANT.TICKET_ROUTE.TICKET + '/' + ticketId + '/conversations' + query;
      const res = await this.callFreshDeskAPI('GET', urlstring, null);

      return res;

    } catch (e) {
      const ret: MAPI = {
        data: null,
        error: e
      };
      return ret;
    }
  }

  async fetchConversationsBasedOnCount(ticketId: number, commentCount: number) {
    const pageSize = 30;
    let allConversations: any[] = [];

    try {
      this.info(`fetchConversationsBasedOnCount: Start fetching conversations for ticketId: ${ticketId}, commentCount: ${commentCount}`);

      // Always fetch page 1
      this.info(`fetchConversationsBasedOnCount: Fetching page 1 for ticketId: ${ticketId}`);
      const query1 = `/conversations?page=1`;
      const conversationsRes1 = await this.getTicketById(ticketId, query1);

      if (conversationsRes1?.error) {
        this.error(`fetchConversationsBasedOnCount: Error fetching page 1 for ticketId: ${ticketId}: ${JSON.stringify(conversationsRes1.error)}`);
        const ret: MAPI = {
          data: [],
          error: conversationsRes1.error,
        };
        return ret;
      }

      const page1Conversations = Array.isArray(conversationsRes1?.data) ? conversationsRes1.data : [];
      this.info(`fetchConversationsBasedOnCount: Retrieved ${page1Conversations.length} conversations from page 1`);
      allConversations = allConversations.concat(page1Conversations);

      // Only fetch additional pages if commentCount > 30
      if (commentCount > 30) {
        const totalPages = Math.ceil(commentCount / pageSize);
        this.info(`fetchConversationsBasedOnCount: commentCount (${commentCount}) > 30, fetching ${totalPages - 1} additional pages`);

        // Fetch remaining pages starting from page 2
        for (let page = 2; page <= totalPages; page++) {
          this.info(`fetchConversationsBasedOnCount: Fetching page ${page} for ticketId: ${ticketId}`);
          const query = `/conversations?page=${page}`;
          const conversationsRes = await this.getTicketById(ticketId, query);

          if (conversationsRes?.error) {
            this.error(`fetchConversationsBasedOnCount: Error fetching page ${page} for ticketId: ${ticketId}: ${JSON.stringify(conversationsRes.error)}`);
            // Continue with what we have so far
            break;
          }

          const conversations = Array.isArray(conversationsRes?.data) ? conversationsRes.data : [];
          this.info(`fetchConversationsBasedOnCount: Retrieved ${conversations.length} conversations from page ${page}`);
          allConversations = allConversations.concat(conversations);

          // Stop if we got fewer conversations than page size (last page)
          if (conversations.length < pageSize) {
            break;
          }
        }
      } else {
        this.info(`fetchConversationsBasedOnCount: commentCount (${commentCount}) <= 30, skipping additional pages`);
      }

      this.info(`fetchConversationsBasedOnCount: Completed fetching conversations for ticketId: ${ticketId}. Total: ${allConversations.length}`);
      const ret: MAPI = {
        data: allConversations,
        error: null,
      };
      return ret;

    } catch (e) {
      this.error(`fetchConversationsBasedOnCount: Error for ticketId: ${ticketId}: ${(e as any)?.message}`);
      const ret: MAPI = {
        data: null,
        error: e,
      };
      return ret;
    }
  }

  async fetchAllConversations(ticketId: number) {
    const pageSize = 30;
    let page = 1;
    let allConversations: any[] = [];
    let hasMore = true;

    try {
      this.info(`fetchAllConversations: Start fetching conversations for ticketId: ${ticketId}`);
      while (hasMore) {
        this.info(`fetchAllConversations: Fetching page ${page} for ticketId: ${ticketId}`);
        const query = `/conversations?page=${page}`;
        const conversationsRes = await this.getTicketById(ticketId, query);

        if (conversationsRes?.error) {
          this.error(`fetchAllConversations: Error fetching page ${page} for ticketId: ${ticketId}: ${JSON.stringify(conversationsRes.error)}`);
          const ret: MAPI = {
            data: allConversations,
            error: conversationsRes.error,
          };
          return ret;
        }

        const conversations = Array.isArray(conversationsRes?.data) ? conversationsRes.data : [];
        this.info(`fetchAllConversations: Retrieved ${conversations.length} conversations from page ${page} for ticketId: ${ticketId}`);
        allConversations = allConversations.concat(conversations);

        if (conversations.length < pageSize) {
          hasMore = false;
        } else {
          page++;
        }
      }

      this.info(`fetchAllConversations: Completed fetching all conversations for ticketId: ${ticketId}. Total: ${allConversations.length}`);
      const ret: MAPI = {
        data: allConversations,
        error: null,
      };
      return ret;

    } catch (e) {
      this.error(`fetchAllConversations: Error for ticketId: ${ticketId}: ${(e as any)?.message}`);
      const ret: MAPI = {
        data: null,
        error: e,
      };
      return ret;
    }
  }

  async getConversations(data: any, ticketUserId: any) {
    if (!data?.length) {
      return [];
    }

    try {
      // Step 1: Collect all unique user IDs
      const uniqueUserIds = [...new Set(data.map((conv: any) => conv.user_id).filter((id: any) => id))];
      this.info(`getConversations: Processing ${data.length} conversations with ${uniqueUserIds.length} unique users`);

      // Step 2: Batch fetch all identities in a single query (only needed fields)
      const identities = await this.identityRepository.find({
        where: {
          freshworksUserId: {inq: uniqueUserIds},
          isActive: true
        },
        fields: ['freshworksUserId', 'name', 'identityId']
      });

      // Step 3: Create a map for O(1) lookups
      const identityMap = new Map();
      identities.forEach((identity: any) => {
        identityMap.set(identity.freshworksUserId, {
          name: identity.name,
          identityId: identity.identityId
        });
      });

      // Step 4: Find user IDs not in our database (need to fetch from Freshdesk)
      const missingUserIds = uniqueUserIds.filter((userId: any) => !identityMap.has(userId));

      // Step 5: Batch fetch missing user data from Freshdesk (with concurrency limit)
      if (missingUserIds.length > 0) {
        this.info(`getConversations: Fetching ${missingUserIds.length} users from Freshdesk`);
        const {results} = await PromisePool.withConcurrency(5)
          .for(missingUserIds)
          .process(async (userId: any) => {
            try {
              const contactRes = await this.getContact(userId);
              if (!contactRes.error && contactRes.data?.name) {
                identityMap.set(userId, {
                  name: contactRes.data.name,
                  identityId: null
                });
              } else {
                // Fallback to agent lookup
                const agentRes = await this.getAgent(userId);
                if (!agentRes.error && agentRes.data?.contact?.name) {
                  identityMap.set(userId, {
                    name: agentRes.data.contact.name,
                    identityId: null
                  });
                }
              }
            } catch (err) {
              this.error(`getConversations: Error fetching user ${userId}: ${err}`);
            }
          });
      }

      // Step 6: Map conversations with cached user data (no more queries!)
      const dataArr = data.map((conv: any) => {
        const userInfo = identityMap.get(conv.user_id) || {name: 'Unknown User', identityId: null};
        const newRes = Util._objectWithProperties(
          {...conv, name: userInfo.name, identity_id: userInfo.identityId},
          ['body', 'body_text', 'id', 'user_id', 'created_at', 'attachments', 'ticket_id', 'name', 'identity_id']
        );
        return newRes;
      });

      this.info(`getConversations: Successfully processed ${dataArr.length} conversations`);
      return dataArr;
    } catch (e) {
      this.error(`getConversations: Error processing conversations: ${e}`);
      return [];
    }
  }

  async searchSolutions(term: string) {
    try {
      this.info(`searchSolutions: ${term}`);
      const urlstring = CONSTANT.TICKET_ROUTE.SEARCH_SOLUTION + '?term=' + term;
      const res = await this.callFreshDeskAPI('GET', urlstring, null);

      return res;

    } catch (e) {
      const ret: MAPI = {
        data: null,
        error: e
      };
      return ret;
    }
  }

  async listCategories() {
    try {
      this.info('listCategories');
      const urlstring = CONSTANT.TICKET_ROUTE.SOLUTION + '/' + 'categories';
      const res = await this.callFreshDeskAPI('GET', urlstring, null);

      return res;

    } catch (e) {
      const ret: MAPI = {
        data: null,
        error: e
      };
      return ret;
    }
  }

  async listFolders(categoryId: number) {
    try {
      this.info(`listFolders: ${categoryId}`);
      const urlstring = CONSTANT.TICKET_ROUTE.SOLUTION + '/' + 'categories/' + categoryId + '/folders';
      const res = await this.callFreshDeskAPI('GET', urlstring, null);

      return res;

    } catch (e) {
      const ret: MAPI = {
        data: null,
        error: e
      };
      return ret;
    }
  }

  async listArticles(folderId: number) {
    try {
      this.info(`listArticles: ${folderId}`);
      const urlstring = CONSTANT.TICKET_ROUTE.SOLUTION + '/' + 'folders/' + folderId + '/articles';
      const res = await this.callFreshDeskAPI('GET', urlstring, null);

      return res;

    } catch (e) {
      const ret: MAPI = {
        data: null,
        error: e
      };
      return ret;
    }
  }

  async createArticle(folderId: number, data: object) {
    try {
      this.info(`createArticle: ${folderId}`);
      const urlstring = CONSTANT.TICKET_ROUTE.SOLUTION + '/' + 'folders/' + folderId + '/articles';
      const res = await this.callFreshDeskAPI('POST', urlstring, data);

      return res;

    } catch (e) {
      const ret: MAPI = {
        data: null,
        error: e
      };
      return ret;
    }
  }

  async updateArticle(articleId: number, data: object) {
    try {
      this.info(`updateArticle: ${articleId}`);
      const urlstring = CONSTANT.TICKET_ROUTE.SOLUTION + '/articles/' + articleId;
      const res = await this.callFreshDeskAPI('PUT', urlstring, data);

      return res;

    } catch (e) {
      const ret: MAPI = {
        data: null,
        error: e
      };
      return ret;
    }
  }

  async getArticle(articleId: number) {
    try {
      this.info(`getArticle: ${articleId}`);
      const urlstring = CONSTANT.TICKET_ROUTE.SOLUTION + '/articles/' + articleId;
      const res = await this.callFreshDeskAPI('GET', urlstring, null);

      return res;

    } catch (e) {
      const ret: MAPI = {
        data: null,
        error: e
      };
      return ret;
    }
  }

  async deleteArticle(articleId: number) {
    try {
      this.info(`deleteArticle: ${articleId}`);
      const urlstring = CONSTANT.TICKET_ROUTE.SOLUTION + '/articles/' + articleId;
      const res = await this.callFreshDeskAPI('DELETE', urlstring, null);

      return res;

    } catch (e) {
      const ret: MAPI = {
        data: null,
        error: e
      };
      return ret;
    }
  }

  toArray(data: string, isNumber: boolean) {
    if (!data || typeof data != 'string') {return []};
    const format = /[!@#$ %^&*()_+\-=\[\]{};':"\\/.<>\/?]/;
    if (isNumber && format.test(data)) {return []};
    var data_ticket: any = data.split(',');
    if (!data_ticket || !Array.isArray(data_ticket) || (Array.isArray(data_ticket) && !data_ticket.length)) {return [];}
    else {
      if (isNumber) {data_ticket = data_ticket.filter((item: any) => Util.isNumeric(item)).map((item: any) => Number(item))}
      else {
        var data_new = [] as any;
        data_ticket = data_ticket.map((item: any) => item.trim()).filter((item: any) => {
          item = `'` + `${item}` + `'`;
          data_new.push(item);
        })
        return Array.from(new Set(data_new));
      }
      return Array.from(new Set(data_ticket))
    }
  }
  timeout(ms: any) {
    return new Promise((resolve) => setTimeout(resolve, ms));
  }
  async onWaiting(url: any, token: any, serialNumber: any, ticketId: number) {
    this.info(`onWaiting: [macAddress:${serialNumber}]: called, it will wait till 60 second`)
    await this.timeout(60000)
    const location = path.join(__dirname, `${serialNumber}.tar`);

    const downloadResult: any = await this.downloadASBLogs(
      url,
      token,
      location
    )
    if (downloadResult.error || !downloadResult.data.isExist) {
      this.error(`onWaiting: No file download`)
      return;
    }

    // await this.uploadASBLogs(
    //   location,
    //   'https://model-scans.s3.ap-south-1.amazonaws.com/ticket/903cb36c40bd2.tar?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=AKIAYR7FP46XMRYL32X5%2F20230331%2Fap-south-1%2Fs3%2Faws4_request&X-Amz-Date=20230331T063705Z&X-Amz-Expires=900&X-Amz-Signature=d13a97de12d41b68d23868ee4e03b86c03597df3335da02545b935e18718e184&X-Amz-SignedHeaders=host'
    // );

    //upload on freshdesk
    if (!fs.existsSync(location)) {
      this.error(`onWaiting: file not found ${location}`);
      return;
    }
    const res: any = await this.addNoteWithASB(ticketId, location, 'ASB Logs');
    if (res.error) {
      this.error(`onWaiting: upload file failed`)
    }

    fs.unlink(location, () => { });
    this.error(`onWaiting: removed file: ${location}`)

  }

  async uploadASBLogs(fileName: any, location: any) {
    return new Promise((resolve, reject) => {
      const command = `curl -v --upload-file "${fileName}" "${location}"`;
      exec(command, (error: any, stdout: any, stderr: any) => {
        if (error) {
          console.error(`uploadASBLogs:exec error: ${error}`);
          resolve({error: error, data: null})
          return;
        }
        console.error(`uploadASBLogs:stderr: ${stderr}`);
        resolve({error: null, data: {stdout: stdout, stderr: stderr}})
      });
    })

  }

  async downloadASBLogs(url: any, token: any, location: any) {

    return new Promise((resolve, reject) => {
      const command = `curl -k -X 'GET' '${url}' -H 'accept: */*' -H 'Authorization: Bearer ${token}' --output ${location}`;
      this.info(`downloadASBLogs: ${command}`);

      exec(command, (error: any, stderr: any, stdout: any) => {
        if (error) {
          this.error(`downloadASBLogs: exec error: ${error}`);
          resolve({error: error, data: null})
          return;
        }
        this.info(`downloadASBLogs: stdout: ${stdout}`);
        this.error(`downloadASBLogs: stderr: ${stderr}`);
        resolve({error: null, data: {stdout: stdout, stderr: stderr, isExist: fs.existsSync(location)}})
      });
    })

  }

  async uploadImage(imageURI: any) {
    const type = imageURI.split(';')[0].split('/')[1];
    var buf = Buffer.from(imageURI.replace(/^data:image\/\w+;base64,/, ""), 'base64')
    var timestamp = new Date().getTime();
    const fileName = 'image-' + timestamp + '.png'
    const uploadedImage: any = await this.s3Client.uploadFile({
      Bucket: `${process.env.PUBLIC_BUCKET}`,
      Key: `${process.env.PUBLIC_FOLDER}/${fileName}`,
      Body: buf,
      ContentEncoding: 'base64',
      ContentType: `image/${type}`
    })

    const url = uploadedImage?.Location;
    return url;
  }

  getLogURL(env: any, urlType: string, yesterday: any, now: any, value: any) {
    const fromMs = new Date(yesterday).getTime();
    const toMs = new Date(now).getTime();

    const envMap: Record<string, {duplo: string}> = {
      cgw: {duplo: 'dev02'},
      dogfood: {duplo: 'nonprod'},
      qa: {duplo: 'test'},
      qa01: {duplo: 'qa01'},
      dog01: {duplo: 'dog01'},
      staging: {duplo: 'stage'},
      prod: {duplo: 'prod'},
      dev: {duplo: 'dev'}
    };
    const {duplo} = envMap[env] || {duplo: 'dev'};

    const baseHost = (env === 'staging' || env === 'prod')
      ? 'https://grafana-proxy-otel-main.prod.apps.shastacloud.com'
      : 'https://grafana-proxy-otel-main.apps.shastacloud.com';

    const fieldMap: Record<string, string> = {
      infra: 'infraItemId',
      venue: 'venueId',
      org: 'orgId',
      syslogs: 'macAddress',
    };

    if (!fieldMap[urlType]) return '';

    const isSyslogs = urlType === 'syslogs';

    const lineFilterValue = isSyslogs
      ? `${value}`
      : `${fieldMap[urlType]}":${value}`;

    const params = new URLSearchParams({
      'var-ds': 'duplo-logging',
      from: String(fromMs),
      to: String(toMs),
      'var-filters': `cluster|=|__CVΩ__duploinfra-${duplo},duploinfra-${duplo}`,
      'var-lineFilters': `caseInsensitive,1|__gfp__=|${lineFilterValue}`,
      'uel_pid': 'grafana-lokiexplore-app',
      'uel_epid': 'grafana/explore/toolbar/action',
      patterns: '[]',
      timezone: 'utc',
      visualizationType: '"logs"',
      displayedFields: '[]',
      sortOrder: '"Descending"',
      wrapLogMessage: 'false'
    });

    return `${baseHost}/a/grafana-lokiexplore-app/explore/cluster/duploinfra-${duplo}/logs?${params.toString()}`;
  }

  extractSrcAttribute(html: string) {
    const imgTagStartIndex = html.indexOf('<img');
    if (imgTagStartIndex === -1) {
      return null;
    }

    const imgTagEndIndex = html.indexOf('>', imgTagStartIndex) + 1;
    if (imgTagEndIndex === 0) {
      return null;
    }

    const imgTag = html.substring(imgTagStartIndex, imgTagEndIndex);

    var srcStartIndex = imgTag.indexOf('src="');
    if (srcStartIndex === -1) {
      return null;
    }
    srcStartIndex = srcStartIndex + 'src="'.length;

    const srcEndIndex = imgTag.indexOf('"', srcStartIndex);
    if (srcEndIndex === -1) {
      return null;
    }

    const srcAttributeValue = imgTag.substring(srcStartIndex, srcEndIndex);
    return srcAttributeValue;
  }

  async replaceURL(search: string, description: string, attachments: any) {

    var replacementURL: any;
    for (let i = 0; i < attachments?.length; i++) {
      if (attachments[i]?.name == search) {
        replacementURL = attachments[i]?.attachment_url;
      }
    }

    if (replacementURL != null || replacementURL != undefined || replacementURL != '') {
      description = description.replace(/href="([^"]*)"/g, (match, url) => {
        if (url.includes(search)) {
          return `href="${replacementURL}"`;
        }
        return match;
      });
    }

    return description;

  }

  async listTicketFields(data: any) {
    try {
      this.info(`listTicketFields`);
      const urlstring = 'https://shastacloud.freshdesk.com/api/v2/tickets/2082/reply'
      // const urlstring = CONSTANT.TICKET_ROUTE.Contact + '?state=deleted';
      const res = await this.callFreshDeskAPI('POST', urlstring, data);

      return res;

    } catch (e) {
      const ret: MAPI = {
        data: null,
        error: e
      };
      return ret;
    }
  }

  async addNoteWithASB(ticketId: number, filePath: string, body: string = 'ASB Logs') {
    try {
      const formdata = new FormData();
      formdata.append('attachments[]', fs.createReadStream(filePath));
      formdata.append('body', body);
      const res: any = await this.createNoteWithAttachment(formdata, ticketId);
      if (res.error) {
        this.error(`addNoteWithASB: upload file: ${Util.getFreshdeskError(res.error)}`);
      } else {
        this.info(`addNoteWithASB: uploaded attachment for ticket ${ticketId}`);
      }
      return res;
    } catch (e) {
      this.error(`addNoteWithASB: exception ${(e as any)?.message}`);
      return {data: null, error: e};
    }
  }

  async addNoteFromS3ByLocal(ticketId: number, bucket: string, key: string, body: string = 'ASB Logs', fileName?: string) {
    let localPath: string | undefined;
    try {
      const dst = path.join(__dirname, `${fileName}.tar`);

      const s3Obj: any = await this.s3Client.getObject({Bucket: bucket, Key: key});
      if (!s3Obj?.Body) {
        throw new Error(`EMPTY_S3_BODY for s3://${bucket}/${key}`);
      }

      await new Promise<void>((resolve, reject) => {
        const out = fs.createWriteStream(dst);
        if (Buffer.isBuffer(s3Obj.Body)) {
          out.on('error', reject);
          out.on('finish', resolve);
          out.end(s3Obj.Body);
        } else {
          const read = s3Obj.Body as NodeJS.ReadableStream;
          read.on('error', reject);
          out.on('error', reject);
          out.on('finish', resolve);
          read.pipe(out);
        }
      });

      localPath = dst;
      if (!fs.existsSync(dst)) {
        return {data: null, error: new Error('FILE_NOT_FOUND')};
      }
      const res = await this.addNoteWithASB(ticketId, dst, body);
      return res;
    } catch (e) {
      this.error(`addNoteFromS3ByLocal: ${(e as any)?.message}`);
      return {data: null, error: e};
    } finally {
      if (localPath && fs.existsSync(localPath)) {
        fs.unlink(localPath, () => { });
      }
    }
  }

  async checkCgwResponse(res: any, params: any) {
    try {
      this.info(`checkCgwResponse: response: ${JSON.stringify(res)} params: ${JSON.stringify(params)}`);
      if (res.success) {
        if (res.payload) {
          let payload = typeof res.payload === 'string' ? JSON.parse(res.payload) : res.payload;
          const result = payload.result;
          const status = result.status;
          if (status.error) {
            this.debug(`checkCgwResponse: Script Failed Error: ${JSON.stringify(status)}`);
            await this.updateCmdHistory({macAddress: params.macAddress, identId: params.identId, result: res, infraItemId: params.infraItemId, status: "FAILED", uuid: res.uuid});
            return;
          } else if (status.result == 'done') {
            this.debug(`checkCgwResponse: Script command successfully executed`);
            if (params.attachToTicket != undefined) {
              let resultBody = this.createResultBody(result, params.key);

              if (params.attachToTicket == false) {
                await this.updateCmdHistory({macAddress: params.macAddress, identId: params.identId, result: resultBody, infraItemId: params.infraItemId, status: "COMPLETED", uuid: res.uuid});
              } else {
                const noteRes: any = await this.addNoteFromS3ByLocal(params.ticketId, params.bucket, params.key, 'ASB Logs', params.macAddress);
                if (noteRes.error) {
                  this.error(`checkCgwResponse: ticketId ${params.ticketId}: Adding ASB note failed`);
                }
                await this.updateCmdHistory({macAddress: params.macAddress, identId: params.identId, result: resultBody, infraItemId: params.infraItemId, status: "COMPLETED", uuid: res.uuid});
              }
            }
          }
        }
      } else if (res.error || res.error_message) {
        this.debug(`checkCgwResponse: Error: ${JSON.stringify(res)}`);
        if (res.code != 3204) {
          await this.updateCmdHistory({macAddress: params.macAddress, identId: params.identId, result: res, infraItemId: params.infraItemId, status: "FAILED", uuid: res.uuid});
        }
      }

    } catch (err) {
      this.error(`checkCgwResponse: ticketId: ${params?.ticketId} Error in cgw callback function : `, err);
    }
  }

  async sendToCmdHistory(payload: {command: string, macAddress: string, identId: string, request: any, infraItemId: number, venueId: number, orgId: number, uuid: any}) {
    var cmdData: any = {
      "macAddress": payload.macAddress,
      "status": "INITIATED",
      "payload": payload.request,
      "result": {},
      "email": "",
      "userName": "",
      "identityId": payload.identId,
      "commandName": payload.command,
      "createdAt": new Date(),
      "uuid": payload.uuid,
      "completedAt": null,
      "executedAt": new Date(),
      "infraItemId": payload.infraItemId,
      "orgId": payload.orgId,
      "venueId": payload.venueId,
    }
    this.producer.send(
      KAFKA.TOPIC.CLOUD_COMMAND_HISTORY,
      payload.identId,
      [{
        value: JSON.stringify({
          id: payload.identId,
          message: {
            category: KAFKA.CATEGORY.COMMAND_HISTORY,
            data: cmdData
          }
        })
      }]
    );
  }

  async updateCmdHistory(payload: {macAddress: string, identId: string, result: any, infraItemId: number, status: string, uuid: any}) {
    var cmdData: any = {
      "macAddress": payload.macAddress,
      "status": payload.status,
      "result": payload.result,
      "uuid": payload.uuid,
      "completedAt": new Date(),
      "infraItemId": payload.infraItemId
    }
    this.producer.send(
      KAFKA.TOPIC.CLOUD_COMMAND_HISTORY,
      payload.identId,
      [{
        value: JSON.stringify({
          id: payload.identId,
          message: {
            category: KAFKA.CATEGORY.UPDATE_COMMAND_HISTORY,
            data: cmdData
          }
        })
      }]
    );
  }

  buildSearchQuery(search: string, columns: string): string {
    let columnsArr: string[] = [];
    if (columns) {
      columnsArr = columns.split(',').map(col => col.trim());
    }

    if (!search?.trim()) return '';

    // Escape single quotes to neutralize quote-breakout when the value is
    // interpolated into a `'...'` literal. Postgres with standard_conforming_strings=on
    // (default since 9.1) treats `''` as the only escape for `'` inside string literals,
    // so backslashes need no special handling.
    search = search.trim().toLowerCase().replace(/'/g, "''");
    const searchFilterArr: string[] = [];

    const columnMappings: Record<string, string> = {
      'Title': `ticket.subject ilike '%${search}%'`,
      'Reportedby': `ticket.requester_name ilike '%${search}%'`,
      'Category': `category ilike '%${search}%'`,
      'Updated': `to_char(updated_at, 'dd month yyyy') ilike '%${search}%'`,
      'Sub-Category': `ticket.sub_category ilike '%${search}%'`,
      'Ticket reference': `ticket.ticket_reference ilike '%${search}%'`,
      'Organization': `ticket.org_name ilike '%${search}%'`,
      'Venue': `ticket.venue_name ilike '%${search}%'`,
      'Committed Release': `ticket.committed_release ilike '%${search}%'`,
      'Status': `status.name ilike '%${search}%'`
    };

    if (columnsArr.includes('Severity')) {
      const searchSeverity = searchBySeverity(search);
      if (searchSeverity.length > 0) {
        searchFilterArr.push(`severity in(${searchSeverity.join()})`);
      }
    }

    if (Util.isNumeric(search)) {
      searchFilterArr.push(`(ticket.freshworks_ticket_id)::text ilike '%${search}%'`);
    }

    Object.entries(columnMappings).forEach(([columnName, sqlExpression]) => {
      if (columnsArr.includes(columnName)) {
        searchFilterArr.push(sqlExpression);
      }
    });

    return searchFilterArr.length > 0
      ? ` and (${searchFilterArr.join(' or ')})`
      : '';
  }

  replaceWithFastly(uri: string) {
    const newBase = process.env.FASTLY_URL || '';

    return uri.replace(/^https?:\/\/[^/]+(?=\/upload)/, newBase);
  }

  // Celestica switches are identified by a tipDeviceType containing 'cls_es' on the
  // infra-service infraTypeList entry; their ASB upload always uses the S3 PUT URL.
  async isCelesticaSwitch(infraTypeId: number | undefined): Promise<boolean> {
    if (!infraTypeId) return false;
    return this.infraTypeCache.isCelestica(infraTypeId);
  }

  createResultBody(result: any, key: string) {
    let resultBody = {} as any;
    let resPayload = {} as any;

    // Remove leading 'upload/' from key if present
    const sanitizedKey = typeof key === 'string' ? key.replace(/^upload\//, '') : key;

    resPayload.result = result as any;
    resPayload.result.fileName = sanitizedKey;
    resultBody.payload = JSON.stringify(resPayload);
    return resultBody
  }

}
