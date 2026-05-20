import {authenticate, AuthenticationBindings} from '@loopback/authentication';
import {inject} from '@loopback/core';
import {get, param, Request, response, RestBindings, SchemaObject, tags} from '@loopback/rest';
import {BaseLogger} from '../logging';
import {categoriesProperty, foldersProperty, solutionProperty} from '../models';
import {OrgUtility, TicketApiService} from '../services';

export class SolutionController extends BaseLogger {
  constructor(
    @inject(RestBindings.Http.REQUEST)
    protected req: Request,
    @inject('services.ticketapi')
    private ticketapi: TicketApiService,
    @inject('services.org-service')
    private orgutil: OrgUtility,
    @inject(AuthenticationBindings.CURRENT_USER, {optional: true}) private currentUser: IdentityContext,
  ) {
    currentUser = currentUser || {}
    super({method: currentUser.method, identifier: `${currentUser.tokenType} user:${currentUser?.identityId || 'unknown'}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser})
  }

  @get('/solutions/search/{term}', {
    responses: {
      '204': {
        description: 'Search solutions response',
        content: {
          'application/json': {
            schema: {
              title: 'SearchArticlesResponse',
              type: 'array',
              items: {
                type: 'object',
                properties: Util._objectWithProperties(solutionProperty, [
                  'id',
                  'type',
                  'category_id',
                  'folder_id',
                  ' hierarchy',
                  'thumbs_up',
                  'thumbs_down',
                  'hits',
                  'tags',
                  'agent_id',
                  'title',
                  'description',
                  'description_text',
                  'status',
                  'created_at',
                  'updated_at',
                ]) as SchemaObject,
              },
            },
          },
        },
      },
      '400': {
        description: 'Bad Request - Invalid search term',
      },
      '500': {
        description: 'Internal Server Error - Freshdesk API failure',
      },
    },
    summary: "Search knowledge base articles by keyword",
    description: `Searches Freshdesk solution articles using a search term and returns matching articles.

**Purpose:**
- Search Freshdesk knowledge base articles by keyword or phrase
- Retrieve relevant solution articles for user queries
- Support knowledge base discovery and self-service

**Key Validations:**
- \`term\` path parameter must be a valid string

**Required Fields:**
- Path parameter \`term\`: Search keyword or phrase

**Path Parameters:**
- \`term\` (path, required): Search term to query articles (e.g., "network", "subscription")

**Response:**
- Returns array of article objects matching the search term
- Each article contains: \`id\`, \`type\`, \`category_id\`, \`folder_id\`, \`hierarchy\`, \`thumbs_up\`, \`thumbs_down\`, \`hits\`, \`tags\`, \`agent_id\`, \`title\`, \`description\`, \`description_text\`, \`status\`, \`created_at\`, \`updated_at\`
- Returns empty array if no matches found

**Behavior:**
- Calls \`ticketapi.searchSolutions(term)\` to query Freshdesk API
- Returns raw Freshdesk search results without filtering
- No pagination applied to results

**Error Responses:**
- \`400\`: Invalid or missing search term
- \`500\`: Freshdesk API error or internal processing failure`,
  })
  @authenticate({strategy: 'auth0-jwt', options: {scopes: [PERMISSION.TICKET.VIEW]}})
  @tags("APIs")
  async searchSolutions(@param.path.string('term') term: string): Promise<any> {
    try {
      const res = await this.ticketapi.searchSolutions(term);
      if (res.error) {
        this.error(`searchArticles: Error in search articles: ${Util.stringifyError(res.error)}`);
        Util.throwFreshdeskError(res);
      } else {
        this.info(`searchArticles: Article list: ${JSON.stringify(res.data)}`);
      }
      return res.data;
    } catch (e) {
      this.error(`searchArticles: Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }


  @get('/solutions/categories/{categoryId}/folders', {
    responses: {
      '204': {
        description: 'Solution folder list',
        content: {
          'application/json': {
            schema: {
              title: 'ListFoldersResponse',
              type: 'array',
              items: {
                type: 'object',
                properties: Util._objectWithProperties(foldersProperty, [
                  'id',
                  'name',
                  'description',
                  'parent_folder_id',
                  'hierarchy',
                  'articles_count',
                  'sub_folders_count',
                  'visibility',
                  'created_at',
                  'updated_at',
                ]) as SchemaObject,
              },
            },
          },
        },
      },
      '400': {
        description: 'Bad Request - Invalid category ID',
      },
      '500': {
        description: 'Internal Server Error - Freshdesk API failure',
      },
    },
    summary: "List solution folders within a category",
    description: `Retrieves all solution folders belonging to a specific Freshdesk knowledge base category.

**Purpose:**
- List all folders within a knowledge base category
- Display category structure and organization
- Support navigation through knowledge base hierarchy

**Key Validations:**
- \`categoryId\` must be a valid numeric identifier

**Required Fields:**
- Path parameter \`categoryId\`: Category identifier

**Path Parameters:**
- \`categoryId\` (path, required): Numeric category ID to retrieve folders for

**Response:**
- Returns array of folder objects within the specified category
- Each folder contains: \`id\`, \`name\`, \`description\`, \`parent_folder_id\`, \`hierarchy\`, \`articles_count\`, \`sub_folders_count\`, \`visibility\`, \`created_at\`, \`updated_at\`
- Returns empty array if category has no folders

**Behavior:**
- Calls \`ticketapi.listFolders(categoryId)\` to query Freshdesk API
- Returns all folders for the category without filtering
- Includes folder metadata such as article counts and visibility settings

**Error Responses:**
- \`400\`: Invalid or missing category ID
- \`500\`: Freshdesk API error, category not found, or internal processing failure`,
  })
  @authenticate({strategy: 'auth0-jwt', options: {scopes: [PERMISSION.TICKET.VIEW]}})
  @tags("APIs")
  async listFolders(
    @param.path.number('categoryId') categoryId: number,
  ): Promise<any> {
    try {
      const res = await this.ticketapi.listFolders(categoryId);
      if (res.error) {
        this.error(`getFolders: Error in list folders: ${Util.stringifyError(res.error)}`);
        Util.throwFreshdeskError(res);
      } else {
        this.info(`getFolders: Folder list: ${JSON.stringify(res.data)}`);
      }
      return res.data;
    } catch (e) {
      this.error(`getFolders: Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @get('/solutions/folders/{folderId}/articles', {
    responses: {
      '204': {
        description: 'Solution article list',
        content: {
          'application/json': {
            schema: {
              title: 'ListArticlesResponse',
              type: 'array',
              items: {
                type: 'object',
                properties: Util._objectWithProperties(solutionProperty, [
                  'id',
                  'type',
                  'category_id',
                  'folder_id',
                  ' hierarchy',
                  'thumbs_up',
                  'thumbs_down',
                  'hits',
                  'tags',
                  'agent_id',
                  'title',
                  'description',
                  'description_text',
                  'status',
                  'created_at',
                  'updated_at',
                ]) as SchemaObject,
              },
            },
          },
        },
      },
      '400': {
        description: 'Bad Request - Invalid folder ID',
      },
      '500': {
        description: 'Internal Server Error - Freshdesk API failure',
      },
    },
    summary: "List solution articles within a folder",
    description: `Retrieves all solution articles belonging to a specific Freshdesk knowledge base folder.

**Purpose:**
- List all articles within a knowledge base folder
- Display folder contents for knowledge base navigation
- Support article discovery and access

**Key Validations:**
- \`folderId\` must be a valid numeric identifier

**Required Fields:**
- Path parameter \`folderId\`: Folder identifier

**Path Parameters:**
- \`folderId\` (path, required): Numeric folder ID to retrieve articles for

**Response:**
- Returns array of article objects within the specified folder
- Each article contains: \`id\`, \`type\`, \`category_id\`, \`folder_id\`, \`hierarchy\`, \`thumbs_up\`, \`thumbs_down\`, \`hits\`, \`tags\`, \`agent_id\`, \`title\`, \`description\`, \`description_text\`, \`status\`, \`created_at\`, \`updated_at\`
- \`seo_data\` field is filtered out from response
- Returns empty array if folder has no articles

**Behavior:**
- Calls \`ticketapi.listArticles(folderId)\` to query Freshdesk API
- Removes \`seo_data\` property using \`Util._objectWithoutProperties()\`
- Returns all articles without pagination

**Error Responses:**
- \`400\`: Invalid or missing folder ID
- \`500\`: Freshdesk API error, folder not found, or internal processing failure`,
  })
  @authenticate({strategy: 'auth0-jwt', options: {scopes: [PERMISSION.TICKET.VIEW]}})
  @tags("APIs")
  async listArticles(
    @param.path.number('folderId') folderId: number,
  ): Promise<any> {
    try {
      const res = await this.ticketapi.listArticles(folderId);
      if (res.error) {
        this.error(`getArticles: Error in list articles: ${Util.stringifyError(res.error)}`);
        Util.throwFreshdeskError(res);
      } else {
        this.info(`getArticles: Article list: ${JSON.stringify(res.data)}`);
      }
      return Util._objectWithoutProperties(res.data, ['seo_data']);
    } catch (e) {
      this.error(`getArticles: Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  // @post('/solutions/folders/{folderId}/articles')
  // @authenticate({ strategy: 'auth0-jwt', options: { scopes: [] } })
  // @response(204, {
  //   description: 'Create article response',
  //   content: {
  //     'application/json': {
  //       schema: {
  //         title: "CreateArticleResponse",
  //         type: "object",
  //         properties: Util._objectWithProperties(solutionProperty, [
  //           "id",
  //           "type",
  //           "category_id",
  //           "folder_id",
  //          " hierarchy",
  //           "thumbs_up",
  //           "thumbs_down",
  //           "hits",
  //           "tags",
  //           "agent_id",
  //           "title",
  //           "description",
  //           "description_text",
  //           "status",
  //           "created_at",
  //           "updated_at"
  //         ]) as SchemaObject,
  //       },
  //     },
  //   }
  // })
  // async createArticle(
  //   @param.path.number('folderId') folderId: number,
  //   @requestBody({
  //     description: "Create article request body",
  //     content: {
  //       "application/json": {
  //         schema: {
  //           title: "CreateArticleRequest",
  //           type: "object",
  //           required:["title","description","status"],
  //           properties: Util._objectWithProperties(articleProperty, [
  //             "title",
  //             "status",
  //             "description",
  //             "tags"
  //           ]) as SchemaObject,
  //         },

  //       },
  //     },
  //   })
  //   article: any,
  //   ): Promise<any> {
  //   try{
  //     const res = await this.ticketapi.createArticle(folderId, article);
  //     if (res.error) {
  //       this.error(`createArticle: Error in create article: ${Util.stringifyError(res.error)}`);
  //       Util.throwFreshdeskError(res);
  //     } else {
  //       this.info(`createArticle: Create article response: ${JSON.stringify(res.data)}`);
  //     }
  //     return Util._objectWithoutProperties(res.data, ["seo_data"]);
  //  } catch(e) {
  //     this.error(`createArticle: Error: ${Util.stringifyError(e)}`);
  //     Util.throwInternalError(e);
  //  }
  // }

  // @put('/solutions/articles/{articleId}')
  // @authenticate({ strategy: 'auth0-jwt', options: { scopes: [] } })
  // @response(204, {
  //   description: 'Update article response',
  //   content: {
  //     'application/json': {
  //       schema: {
  //         title: "UpdateArticleResponse",
  //         type: "object",
  //         properties: Util._objectWithProperties(solutionProperty, [
  //           "id",
  //           "type",
  //           "category_id",
  //           "folder_id",
  //          " hierarchy",
  //           "thumbs_up",
  //           "thumbs_down",
  //           "hits",
  //           "tags",
  //           "agent_id",
  //           "title",
  //           "description",
  //           "description_text",
  //           "status",
  //           "created_at",
  //           "updated_at"
  //         ]) as SchemaObject,
  //       },
  //     },
  //   }
  // })
  // async updateArticle(
  //   @param.path.number('articleId') articleId: number,
  //   @requestBody({
  //     description: "Update article request body",
  //     content: {
  //       "application/json": {
  //         schema: {
  //           title: "UpdateArticleRequest",
  //           type: "object",
  //           properties: Util._objectWithProperties(articleProperty, [
  //             "title",
  //             "status",
  //             "description",
  //             "tags"
  //           ]) as SchemaObject,
  //         },

  //       },
  //     },
  //   })
  //   article: any,
  //   ): Promise<any> {
  //   try{
  //     const res = await this.ticketapi.updateArticle(articleId, article);
  //     if (res.error) {
  //       this.error(`updateArticle: Error in update article: ${Util.stringifyError(res.error)}`);
  //       Util.throwFreshdeskError(res);
  //     } else {
  //       this.info(`updateArticle: Update article response: ${JSON.stringify(res.data)}`);
  //     }
  //     return Util._objectWithoutProperties(res.data, ["seo_data"]);
  //   } catch (e) {
  //     this.error(`updateArticle: Error: ${Util.stringifyError(e)}`);
  //     Util.throwInternalError(e);
  //   }
  // }

  @get('/solutions/articles/{articleId}', {
    responses: {
      '204': {
        description: 'Get article response',
        content: {
          'application/json': {
            schema: {
              title: 'GetArticleResponse',
              type: 'object',
              properties: Util._objectWithProperties(solutionProperty, [
                'id',
                'type',
                'category_id',
                'folder_id',
                'hierarchy',
                'thumbs_up',
                'thumbs_down',
                'hits',
                'tags',
                'agent_id',
                'title',
                'description',
                'description_text',
                'status',
                'created_at',
                'updated_at',
              ]) as SchemaObject,
            },
          },
        },
      },
      '400': {
        description: 'Bad Request - Invalid article ID',
      },
      '404': {
        description: 'Article not found',
      },
      '500': {
        description: 'Internal Server Error - Freshdesk API failure',
      },
    },
    summary: "Get a specific solution article by ID",
    description: `Retrieves full details of a specific knowledge base article from Freshdesk.

**Purpose:**
- Fetch complete article content and metadata
- Display article details to users
- Support knowledge base article viewing

**Key Validations:**
- \`articleId\` must be a valid numeric identifier

**Required Fields:**
- Path parameter \`articleId\`: Article identifier

**Path Parameters:**
- \`articleId\` (path, required): Numeric article ID to retrieve

**Response:**
- Returns single article object with full details
- Contains: \`id\`, \`type\`, \`category_id\`, \`folder_id\`, \`hierarchy\`, \`thumbs_up\`, \`thumbs_down\`, \`hits\`, \`tags\`, \`agent_id\`, \`title\`, \`description\`, \`description_text\`, \`status\`, \`created_at\`, \`updated_at\`
- \`seo_data\` field is filtered out from response

**Behavior:**
- Calls \`ticketapi.getArticle(articleId)\` to query Freshdesk API
- Removes \`seo_data\` property using \`Util._objectWithoutProperties()\`
- Returns complete article content including HTML description

**Error Responses:**
- \`400\`: Invalid or missing article ID
- \`404\`: Article not found in Freshdesk
- \`500\`: Freshdesk API error or internal processing failure`,
  })
  @authenticate({strategy: 'auth0-jwt', options: {scopes: [PERMISSION.TICKET.VIEW]}})
  @tags("APIs")
  async getArticle(
    @param.path.number('articleId') articleId: number,
  ): Promise<any> {
    try {
      const res = await this.ticketapi.getArticle(articleId);
      if (res.error) {
        this.error(`getArticle: Error in get article: ${Util.stringifyError(res.error)}`);
        Util.throwFreshdeskError(res);
      } else {
        this.info(`getArticle: Get article response: ${JSON.stringify(res.data)}`);
      }
      return Util._objectWithoutProperties(res.data, ['seo_data']);
    } catch (e) {
      this.error(`getArticle: Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  // @del('/solutions/articles/{articleId}')
  // @authenticate({ strategy: 'auth0-jwt', options: { scopes: [] } })
  // @response(204, {
  //   description: 'Delete article success'
  // })
  // async deleteArticle(@param.path.number('articleId') articleId: number): Promise<any> {
  //   try {
  //     const res = await this.ticketapi.deleteArticle(articleId);
  //     if (res.error) {
  //       this.error(`deleteArticle: Error in delete article: ${Util.stringifyError(res.error)}`);
  //       Util.throwFreshdeskError(res);
  //     } else {
  //       this.info(`deleteArticle: Delete article success`);
  //     }
  //     return res.data;
  //   } catch (e) {
  //     this.error(`deleteArticle: Error: ${Util.stringifyError(e)}`);
  //     Util.throwInternalError(e);
  //   }
  // }

  @get('/solutions/articles/mqtt', {
    responses: {
      '204': {
        description: 'Get mqtt article response',
        content: {
          'application/json': {
            schema: {
              title: 'GetMQTTArticleResponse',
              type: 'object',
              properties: Util._objectWithProperties(solutionProperty, [
                'id',
                'type',
                'category_id',
                'folder_id',
                'title',
                'description',
                'description_text',
                'status',
                'created_at',
                'updated_at',
              ]) as SchemaObject,
            },
          },
        },
      },
      '404': {
        description: 'MQTT article not found',
      },
      '500': {
        description: 'Internal Server Error - Freshdesk API failure',
      },
    },
    summary: "Get MQTT integration article with proto file URLs",
    description: `Retrieves the MQTT integration article with embedded protobuf file download URLs.

**Purpose:**
- Provide MQTT integration documentation to integration clients
- Deliver protobuf schema files (\`clientStats.proto\`, \`infraStats.proto\`) via embedded URLs
- Support MQTT integration setup and development

**Key Validations:**
- MQTT article ID must be configured in \`CONSTANT.MQTT_ARTICLE_ID\`

**Auto-populated Fields:**
- \`description\`: HTML content with protobuf file URLs replaced with actual attachment download links

**Response:**
- Returns MQTT article object with filtered fields
- Contains: \`id\`, \`type\`, \`category_id\`, \`folder_id\`, \`title\`, \`description\`, \`description_text\`, \`status\`, \`created_at\`, \`updated_at\`
- Excludes: \`seo_data\`, \`hierarchy\`, \`thumbs_up\`, \`thumbs_down\`, \`hits\`, \`tags\`, \`agent_id\`, \`cloud_files\`, \`suggested\`, \`feedback_count\`, \`collaboration\`, \`attachments\`
- \`description\` field has download URLs for \`clientStats.proto\` and \`infraStats.proto\` embedded

**Behavior:**
- Fetches article by \`CONSTANT.MQTT_ARTICLE_ID\` from Freshdesk
- Replaces placeholder text 'clientStats.proto' with actual attachment download URL via \`ticketapi.replaceURL()\`
- Replaces placeholder text 'infraStats.proto' with actual attachment download URL via \`ticketapi.replaceURL()\`
- Removes sensitive and unnecessary fields from response
- Deletes \`attachments\` array after URL replacement

**Error Responses:**
- \`404\`: MQTT article not found or \`CONSTANT.MQTT_ARTICLE_ID\` not configured
- \`500\`: Freshdesk API error, URL replacement failure, or internal processing error`,
  })
  @authenticate({strategy: 'auth0-jwt', options: {scopes: [PERMISSION.INTEGRATION.VIEW]}})
  @tags("APIs")
  async getMQTTArticle(): Promise<any> {
    try {
      const res = await this.ticketapi.getArticle(CONSTANT.MQTT_ARTICLE_ID);
      if (res.error) {
        this.error(`getMQTTArticle: Error in get mqtt article: ${Util.stringifyError(res.error)}`);
        Util.throwFreshdeskError(res);
      } else {
        this.info(`getMQTTArticle: Get mqtt article response: ${JSON.stringify(res.data)}`);
      }

      var response = Util._objectWithoutProperties(res.data, ['seo_data', 'hierarchy', 'thumbs_up', 'thumbs_down', 'hits', 'tags', 'agent_id',
        "cloud_files", "suggested", "feedback_count", "collaboration"]);

      response.description = await this.ticketapi.replaceURL('clientStats.proto', response?.description, response?.attachments);
      response.description = await this.ticketapi.replaceURL('infraStats.proto', response?.description, response?.attachments);

      delete response?.attachments;

      return response;
    } catch (e) {
      this.error(`getMQTTArticle: Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }


  @get('/solutions/categories', {
    responses: {
      '204': {
        description: 'Solution category list',
        content: {
          'application/json': {
            schema: {
              title: 'ListCategoriesResponse',
              type: 'array',
              items: {
                type: 'object',
                properties: Util._objectWithProperties(categoriesProperty, [
                  'id',
                  'name',
                  'description',
                  'created_at',
                  'updated_at',
                ]) as SchemaObject,
              },
            },
          },
        },
      },
      '500': {
        description: 'Internal Server Error - Freshdesk API failure',
      },
    },
    summary: "List categorized knowledge base categories",
    description: `Retrieves knowledge base categories organized by main category groups with custom filtering and renaming.

**Purpose:**
- Provide structured knowledge base category hierarchy
- Organize categories into Network, Business, and Deployment groups
- Support categorized knowledge base navigation

**Key Validations:**
- Categories are filtered by predefined mapping
- Only whitelisted subcategories are returned

**Auto-populated Fields:**
- Category structure organized into main categories: \`Network\`, \`Business\`, \`Deployment\`
- 'Devices' category renamed to 'Clients' in response

**Response:**
- Returns array of main category objects, each containing:
  - \`name\`: Main category name (Network, Business, or Deployment)
  - \`subCategories\`: Array of subcategory objects with \`id\`, \`name\`, \`description\`, \`created_at\`, \`updated_at\`, \`icon\`
- Network subcategories: Web UI, Organization, Venue, Network, Clients (renamed from Devices), Infrastructure
- Business subcategories: Subscription, Invoice
- Deployment subcategories: Hardware Delivery

**Behavior:**
- Calls \`ticketapi.listCategories()\` to fetch all Freshdesk categories
- Filters categories by predefined \`subCategoryMap\` (Network, Business, Deployment)
- Renames 'Devices' category to 'Clients' for display
- Groups subcategories under main category names
- Returns only categories matching the whitelist filter

**Error Responses:**
- \`500\`: Freshdesk API error or internal processing failure`,
  })
  @authenticate({strategy: 'auth0-jwt', options: {scopes: [PERMISSION.TICKET.VIEW]}})
  @tags("APIs")
  async listCategories(): Promise<any> {
    try {
      const mainCategories: any = ['Network', 'Business', 'Deployment']; // Main categories
      const subCategoryMap: any = {
        Network: ['Web UI', 'Organization', 'Venue', 'Network', 'Devices', 'Infrastructure'],
        Business: ['Subscription', 'Invoice'],
        Deployment: ['Hardware Delivery'],
      };

      const res = await this.ticketapi.listCategories();
      if (res.error) {
        this.error(`getCategories: Error in list categories: ${Util.stringifyError(res.error)}`);
        Util.throwFreshdeskError(res);
      }

      const allCategories = res.data || [];
      const response: any[] = [];

      for (const mainCategory of mainCategories) {
        // Filter the categories based on the mapping
        const subCategories = allCategories
          .filter((category: any) => subCategoryMap[mainCategory].includes(category.name)) // Filter by subcategory map
          .map((category: any) => {
            // Rename 'Devices' to 'Clients'
            if (category.name === 'Devices') {
              category.name = 'Clients';
            }

            return {
              id: category.id,
              name: category.name, // Updated name if 'Devices'
              description: category.description || null,
              created_at: category.created_at,
              updated_at: category.updated_at,
              icon: category.icon || {},
            };
          });

        // Push the main category with its subcategories into the response
        response.push({
          name: mainCategory,
          subCategories: subCategories,
        });
      }

      return response;
    } catch (e) {
      this.error(`getCategories: Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }


}
