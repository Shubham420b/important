import {authenticate, AuthenticationBindings} from "@loopback/authentication";
import {param, post, tags} from '@loopback/rest';
import {inject} from '@loopback/core';
import {PdfReportService} from '../../services/pdf-report.service';
import {buildClientChartBase64} from '../../utils/client-chart-helper';
import {buildTrafficChartBase64} from '../../utils/traffic-chart-helper';
import fetch from 'node-fetch';
import { APIClient, APIClientBindings, APIHeaders, AWSBindings, CacheBindings, InfraInventoryCache, KafkaBindings, KafkaProducerHandler, S3ClientHandler } from '../../components';
import { DbDataSource } from '../../datasources';
import { OrganizationRepository } from '../../repositories';
import { repository } from '@loopback/repository';
import { BaseLogger } from '../../logging';

export class ReportController extends BaseLogger {
  constructor(
    @repository(OrganizationRepository) public organizationRepository: OrganizationRepository,
    @inject('services.PdfReportService') private pdfService: PdfReportService,
    @inject(APIClientBindings.HEADERS, { optional: true }) public headers: APIHeaders,
    @inject('datasources.db') private dataSource: DbDataSource,
    @inject(AWSBindings.S3_HANDLER) protected s3ClientHandler: S3ClientHandler,
    @inject(APIClientBindings.CLIENT) private apiClient: APIClient,
    @inject(KafkaBindings.PRODUCER_HANDLER) private producer: KafkaProducerHandler,
    @inject(CacheBindings.INFRA_INVENTORY_CACHE) private infraInventoryCache: InfraInventoryCache,  
    @inject(AuthenticationBindings.CURRENT_USER, {optional: true})
    private currentUser: IdentityContext = {} as IdentityContext
  ) {
    currentUser = currentUser || {}
    super({ method: currentUser.method, identifier: `${currentUser.tokenType} user:${currentUser?.identityId || 'unknown'}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser })
  }

  async getInfraBreakDown(orgRes: any, mspId: number, timezoneOffset: string): Promise<any> {
    
    let typeStats = {} as any;
    let modelStats = {} as any;
    let vwTypeStats = {} as any;
    let vwModelStats = {} as any;
    if(orgRes && orgRes?.orgTypeId != 4){
     typeStats = await this.infraInventoryCache.get(mspId, 'Type');
     modelStats = await this.infraInventoryCache.get(mspId, 'Model');
    }

    if(mspId === orgRes?.mspId)
    console.log('typeStats', typeStats);
    console.log('modelStats', modelStats);
    const result = await this.organizationRepository.execute(`
    SELECT org_id, org_type_id, msp_id 
    FROM "Organization"
    WHERE msp_id = ${mspId} and org_type_id = 4 and is_active = true
  `);
  if (result.length) {
    const org_type_id = result[0].org_type_id;
    const vwOrg_id = result[0].org_id;
    vwTypeStats = await this.infraInventoryCache.get(vwOrg_id, 'Type');
    vwModelStats = await this.infraInventoryCache.get(vwOrg_id, 'Model');
    
  }
  let infraBreakDown:any = {
    deployedTypes: typeStats,
    deployedModels: modelStats,
    vwDeployedTypes: vwTypeStats,
    vwDeployedModels: vwModelStats
  }
  return infraBreakDown;
  }

  async getSummaryData(orgRes: any, mspId: number, timezoneOffset: string): Promise<any> {
    
    let orgSummaryQuery = `
      with org_list as (
        select children as org_id from "Organization" where org_id = $1 and is_active = true
      )

      select 
      count(org_id) filter (where is_active = true)::double precision as "All",
      count(org_id) filter (where state = 1 and is_active = true)::double precision as "Disabled",
      count(org_id) filter (where state = 2 and is_active = true)::double precision as "Live",
      count(org_id) filter (where state = 3 and is_active = true)::double precision as "Onboarding",
      count(org_id) filter (where state = 4 and is_active = true)::double precision as "Opportunity"
      from "Organization" o where org_id in (select unnest(org_id) from org_list);
    `;

    let venueSummaryQuery = `
      with org_list as (
        select children as org_id from "Organization" where org_id = $1 and is_active = true
      )
      select 
      count(org_id) filter (where is_active = true)::double precision as "All",
      count(org_id) filter (where state = 1 and is_active = true)::double precision as "Deployment",
      count(org_id) filter (where state = 2 and is_active = true)::double precision as "Design",
      count(org_id) filter (where state = 3 and is_active = true)::double precision as "Disabled",
      count(org_id) filter (where state = 4 and is_active = true)::double precision as "Live"
      from "Venue" v where org_id in (select unnest(org_id) from org_list);
      `;

    let infrastructureSummaryQuery = `
      with org_list as (
        select children as org_id from "Organization" where org_id = $1 and is_active = true
      )
      select 
      count(org_id) filter (where is_active = true)::double precision as "All",
      count(org_id) filter (where status = 'connected' and is_active = true and enabled = true)::double precision as "Online",
      count(org_id) filter (where status = 'disconnected' and is_active = true and enabled = true)::double precision as "Offline",
      count(org_id) filter (where status in ('pending', 'shell', 'demo') and is_active = true and enabled = true)::double precision as "Pending",
      count(org_id) filter (where enabled = false and is_active = true)::double precision as "Disabled"
      from "Infrastructure" i where org_id in (select unnest(org_id) from org_list);
      `;
      
    let [orgSummaryQueryResult, venueSummaryQueryResult, infrastructureSummaryQueryResult] = await Promise.all([
      this.dataSource.execute(orgSummaryQuery, [mspId]),
      this.dataSource.execute(venueSummaryQuery, [mspId]),
      this.dataSource.execute(infrastructureSummaryQuery, [mspId])
    ]);

    orgSummaryQueryResult = orgSummaryQueryResult[0];
    venueSummaryQueryResult = venueSummaryQueryResult[0];
    infrastructureSummaryQueryResult = infrastructureSummaryQueryResult[0];

    // Call the orglist API to get organization details
    const orgListUrl = `http://localhost:${process.env.PORT}/api/v1/organization/${mspId}/orglist?response=Tree&columns=Infrastructure,Venues,Traffic,Clients,UpTimes&timezoneOffset=${timezoneOffset}&limit=10&offset=0&order=DESC&orderBy=Infrastructure`;

    let orgListData: Array<{
      Name: string;
      Infrastructure: string;
      InfrastructureOnline: number;
      InfrastructureTotal: number;
      Venues: string;
      VenuesOnline: number;
      VenuesTotal: number;
      TrafficChart?: string;
      ClientsChart?: string;
      'Avg Uptime': string;
    }> = [];
    
    try {
      const orgListResponse = await fetch(orgListUrl, {
        headers: {
          'Authorization': `Bearer ${this.headers.token}`,
          'Accept': 'application/json',
        },
      });
      
      const orgListResult = await orgListResponse.json();
      
      // Map the API response to the required format and generate charts
      orgListData = await Promise.all(
        Array.isArray(orgListResult) ? orgListResult.map(async (org: any) => {
          let clientsChart = '';
          let trafficChart = '';
          
          // Generate client chart for clients data
          if (org.clients && Array.isArray(org.clients)) {
            try {
              clientsChart = await buildClientChartBase64(org.clients);
            } catch (error) {
              console.error(`Error generating clients chart for ${org.orgName}:`, error);
            }
          }
          
          // Generate traffic chart for uplink/downlink data
          if (org.uplink && org.downlink && Array.isArray(org.uplink) && Array.isArray(org.downlink)) {
            try {
              trafficChart = await buildTrafficChartBase64({
                uplink: org.uplink,
                downlink: org.downlink
              });
            } catch (error) {
              console.error(`Error generating traffic chart for ${org.orgName}:`, error);
            }
          }
          
          return {
            Name: org.orgName || 'N/A',
            Infrastructure: `${org.onlineInfras || 0} / ${org.totalInfras || 0}`,
            InfrastructureOnline: org.onlineInfras || 0,
            InfrastructureTotal: org.totalInfras || 0,
            Venues: `${org.onlineVenue || 0} / ${org.totalVenue || 0}`,
            VenuesOnline: org.onlineVenue || 0,
            VenuesTotal: org.totalVenue || 0,
            TrafficChart: trafficChart,
            ClientsChart: clientsChart,
            'Avg Uptime': org.uptimeReported ? `${org.uptimeReported} Days` : '0 Days'
          };
        }) : []
      );
      
    } catch (error) {
      console.error("Error fetching org list data:", error);
      orgListData = [];
    }

    const summaryData = {
      mspName: orgRes?.orgDisplayName,
      orgSummary: orgSummaryQueryResult,
      venueSummary: venueSummaryQueryResult,
      infrastructureSummary: infrastructureSummaryQueryResult,
      orgListData: orgListData
    };

    return summaryData;
  }

  @authenticate({ strategy: "auth0-jwt", options: { scopes: [PERMISSION.ORG.VIEW] } })
  @tags("APIs")
  @post('/organization/{id}/report', {
    responses: {
      '200': {
        description: 'Report generation initiated successfully',
        content: {
          'application/json': {
            schema: {
              type: 'object',
              properties: {
                message: {
                  type: 'string',
                  example: 'In Progress',
                  description: 'Status message indicating report generation has started'
                }
              }
            }
          }
        }
      }
    },
    summary: "Generate comprehensive PDF report for MSP organization",
    description: `Initiates asynchronous generation of a comprehensive PDF report for the specified MSP organization. The report includes detailed summaries of child organizations, venues, infrastructure inventory, client statistics, traffic charts, and uptime metrics. Upon completion, the report is uploaded to S3 and users receive notifications via WebSocket and email with a secure download link.

**Purpose:**
Provides MSP administrators with a consolidated, downloadable PDF report containing key performance indicators, infrastructure deployment statistics, and visual analytics across all managed organizations and venues.

**Key Validations:**
- Current user must have JWT token type (service-to-service tokens not supported)
- Organization with specified \`id\` must exist and be active (\`isActive = true\`)
- Organization must be of type MSP (\`orgTypeId = 2\`)
- User must have \`PERMISSION.ORG.VIEW\` scope

**Path Parameters:**
- \`id\` (number, required): MSP organization ID to generate the report for

**Query Parameters:**
- \`timezoneOffset\` (string, required): Timezone offset in minutes for accurate timestamp rendering in the report (e.g., \`-300\` for EST, \`330\` for IST)

**Response:**
Returns an immediate acknowledgment that report generation has been initiated:
\`\`\`json
{
  "message": "In Progress"
}
\`\`\`

The actual report is delivered asynchronously via:
- **WebSocket notification**: Category \`MSP_REPORT_EXPORT_READY\` with \`downloadUrl\` and \`fileName\`
- **Email**: Sent to \`currentUser.email\` with download link

**Behavior:**
- **Asynchronous Processing**: Report generation runs in background; API returns immediately
- **Data Collection**: Aggregates organization summaries, venue statistics, infrastructure inventory by type/model, top 10 organizations with charts
- **Chart Generation**: Creates base64-encoded client trend charts and traffic (uplink/downlink) charts for each organization
- **Tenant Branding**: Fetches organization logo from tenant configuration for report header
- **S3 Upload**: Stores generated PDF in S3 bucket at \`{PDF_FOLDER}/msp-report-{mspId}.pdf\`
- **Presigned URL**: Generates time-limited presigned URL for secure download (default expiry as per S3 configuration)
- **Dual Notification**: Sends Kafka messages to both \`SEND_EVENT\` topic (WebSocket) and \`EMAIL_TOPIC\` (email service)
- **Error Handling**: On S3 upload failure, sends error notification via WebSocket (\`MSP_REPORT_EXPORT_ERROR\`)

**Report Contents:**
- MSP name and logo
- Organization summary (All, Disabled, Live, Onboarding, Opportunity states)
- Venue summary (All, Deployment, Design, Disabled, Live states)
- Infrastructure summary (All, Online, Offline, Pending, Disabled statuses)
- Infrastructure breakdown by type and model (including Virtual Warehouse separation)
- Top 10 child organizations with:
  - Infrastructure counts (online/total)
  - Venue counts (online/total)
  - Traffic charts (uplink/downlink visualization)
  - Client trend charts
  - Average uptime in days

**Auto-populated Fields:**
- \`identityId\`: Extracted from \`currentUser.identityId\` for notification routing
- \`fileName\`: Auto-generated as \`msp-report-{mspId}.pdf\`
- \`downloadUrl\`: S3 presigned URL generated after successful upload
- \`userName\`: Extracted from \`currentUser.name\` for email personalization
- \`email\`: Extracted from \`currentUser.email\` for delivery

**Error Responses:**
- **400**: Invalid MSP access (organization is not of type MSP with \`orgTypeId = 2\`)
- **403**: Invalid token type (non-JWT token used, e.g., API key)
- **404**: Organization not found or inactive
- **500**: Internal errors during data fetching, chart generation, PDF creation, or S3 upload (logged but not returned to client due to asynchronous processing)`,
  })
  async getReport(
    @param.path.number('id') mspId: number,
    @param({name: 'timezoneOffset', in: 'query', description: 'Timezone offset of user', schema: { type: 'string' }}) timezoneOffset: string,
  ): Promise<{message: string}> {

    const identityId = this.currentUser?.identityId || 'unknown';

    if (this.currentUser?.tokenType !== "JWT") {
      this.error(`getReport: mspId: ${mspId} Error: ${ErrorMessage.INVALID_TOKEN_TYPE}`)
      Util.throwCustomError(
          403,
          ErrorMessage.INVALID_TOKEN_TYPE,
          ErrorCode.INVALID_TOKEN_TYPE,
      )
    }

    const orgFields = ['orgDisplayName', 'orgTypeId'];

    const orgRes = await this.organizationRepository.findOne({where: { orgId: mspId, isActive: true }, fields: orgFields});
    if (!orgRes) {
        this.error(`getReport: mspId: ${mspId} Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`)
        Util.throwCustomError(
            404,
            ErrorMessage.ORGANIZATION_NOT_FOUND,
            ErrorCode.ORGANIZATION_NOT_FOUND,
        )
    }
    if (orgRes?.orgTypeId !== 2) {
        this.error(`getReport: mspId: ${mspId} Error: ${ErrorMessage.INVALID_MSP_ACCESS}`)
        Util.throwCustomError(
            400,
            ErrorMessage.INVALID_MSP_ACCESS,
            ErrorCode.INVALID_MSP_ACCESS,
        )
    }
    
    const backprocess = async () => {
        const _process = async () => {
            try {
                const start = Date.now();
                let summaryData = await this.getSummaryData(orgRes, mspId, timezoneOffset);
                let infraBreakDown = await this.getInfraBreakDown(orgRes, mspId, timezoneOffset);
                const endDataFetch = Date.now();

                this.debug(`Data fetched in ${endDataFetch - start} ms for MSP ID: ${mspId}`);

                const url = `${process.env.ORG_URL}/organization/${mspId}/tenant`;
                const response = await this.apiClient.interMicroServiceCall({
                        method: 'GET',
                        url,
                    })
        
                if (response?.error || !response?.data || response?.data.length == 0) {
                    this.error(`Internal API failed: ${url}`, response?.error ?? response);
                }
        
                const getLogoUrl = response?.data?.logo || '';
                
                const pdf = await this.pdfService.buildReport(mspId, summaryData, infraBreakDown, timezoneOffset, getLogoUrl);
                const end = Date.now();
                this.debug(`Report generated in ${end - endDataFetch} ms for MSP ID: ${mspId}`);

                // Upload the pdf to S3
                try {
                    const fileName = `msp-report-${mspId}.pdf`;
                    const bucket = process.env.BUCKET || '';
                    
                    this.info(`Uploading PDF to S3: ${fileName}`);
                    const uploadResult: any = await this.s3ClientHandler.uploadFile({
                        Bucket: bucket,
                        Key: `${process.env.PDF_FOLDER}/${fileName}`,
                        Body: pdf,
                        ContentEncoding: 'base64',
                        ContentType: `application/pdf`
                    }
                    );
                    
                    this.info(`PDF uploaded successfully to S3: ${uploadResult.Location}`);
                    
                    const presignedUrl = await this.s3ClientHandler.getPresignedUrl(bucket, `${process.env.PDF_FOLDER}/${fileName}`, 'getObject');
                    // send kafka message for the websocket notification
                    let body: any = {
                        id: identityId,
                        message: {
                            category: "MSP_REPORT_EXPORT_READY",
                            data: {
                                status: "ready",
                                downloadUrl: presignedUrl,
                                fileName: fileName
                            }
                        }
                    }
                    this.producer.send(
                        KAFKA.TOPIC.SEND_EVENT,
                        identityId,
                        [{value: JSON.stringify({
                            id: identityId,
                            message: {
                                category: KAFKA.CATEGORY.PDF_REPORT,
                                data: body
                            }
                        })}]
                    );

                    // send kafka message for emailing the report
                    this.producer.send(
                        KAFKA.TOPIC.EMAIL_TOPIC,
                        identityId,
                        [{value: JSON.stringify({
                            id: identityId,
                            message: {
                                category: KAFKA.CATEGORY.PDF_REPORT,
                                data: {
                                    identityId: identityId,
                                    orgId: mspId,
                                    email: this.currentUser?.email,
                                    downloadUrl: presignedUrl,
                                    fileName: fileName,
                                    userName: this.currentUser?.name
                                },
                            },
                        })}]
                    );
                    
                } catch (uploadError) {
                    this.error(`Failed to upload PDF to S3 for MSP ID: ${mspId}`, uploadError);
                    // send kafka message for the websocket notification error
                    let body: any = {
                        id: identityId,
                        message: {
                            category: "MSP_REPORT_EXPORT_ERROR",
                            data: {
                                status: "error",
                            }
                        }
                    }
                    this.producer.send(
                        KAFKA.TOPIC.SEND_EVENT,
                        identityId,
                        [{value: JSON.stringify({
                            id: identityId,
                            message: {
                                category: KAFKA.CATEGORY.PDF_REPORT,
                                data: body
                            }
                        })}]
                    );
                }
                
            } catch (e) {
                this.error(`Error generating report for MSP ID: ${mspId}`, e);
            }
        }
        await _process();
    }
    backprocess()
    return { "message": "In Progress" };
  }
}
