import {BaseLogger} from '../logging';
import {authenticate, AuthenticationBindings} from '@loopback/authentication';
import {inject} from '@loopback/core';
import {get, param, RestBindings, Response, oas, tags} from '@loopback/rest';
import {
  limitProperty,
  offsetProperty,
  orderkeyProperty,
  orderProperty,
  searchProperty,
  ticketColumnProperty,
} from '../models';
import {severityMapping1} from '../constants';
import {Util} from '../global/util';
import {APIClientBindings} from '../components/api-client/keys';
import {APIClientReq} from '../components/api-client/services/api-client-req.service';
import {ErrorMessage} from '../global/errormessage';
import {ErrorCode} from '../global/errorcode';
import {PERMISSION} from '../global/permission';
import {CacheBindings} from '../components/cache/keys';
import {StatusCache} from '../components/cache/services/status-cache.service';

// Simple CSV escape helper
function csvEscape(val: any): string {
  if (val === null || val === undefined) return '';
  let str = String(val);
  if (str.includes('"')) str = str.replace(/"/g, '""');
  if (/[",\n\r]/.test(str)) str = `"${str}"`;
  return str;
}


export class TicketExportController extends BaseLogger {
  constructor(
    @inject(AuthenticationBindings.CURRENT_USER, {optional: true})
    private currentUser: IdentityContext,
    @inject(APIClientBindings.CLIENT_REQ) private apiClient: APIClientReq,
    @inject(CacheBindings.STATUS_CACHE) private statusCache: StatusCache,
  ) {
    currentUser = currentUser || {};
    super(
      {
        method: currentUser.method,
        identifier: `${currentUser.tokenType} user:${currentUser?.identityId || 'unknown'}`,
        url: currentUser.url,
        os: currentUser.os,
        browser: currentUser.browser,
      });
  }

  formatProvisionedDate(dateInput: any) {
    const date = new Date(dateInput);

    const day = date.getDate(); // 1-31
    const monthShort = date.toLocaleString('en-US', {month: 'short'}); // Jan, Feb, etc.
    const yearShort = String(date.getFullYear()).slice(-2); // Get last 2 digits of year

    return `${day} ${monthShort} '${yearShort}`;
  }

  @authenticate({
    strategy: 'auth0-jwt',
    options: {scopes: [PERMISSION.ORG.VIEW]},
  })
  @tags("APIs")
  @oas.response.file()
  @get('/ticket/organization/{orgid}/export', {
    responses: {
      '200': {
        description: 'CSV file',
        content: {
          'text/csv': {
            schema: {
              type: 'string',
              format: 'binary'
            }
          }
        }
      },
      '400': {
        description: 'Bad Request - Invalid parameters',
      },
      '500': {
        description: 'Internal Server Error - Downstream API failure',
      },
    },
    summary: 'Export organization tickets to CSV file',
    description: `Exports tickets for a specific organization as a downloadable CSV file with customizable columns and filters.

**Purpose:**
- Export ticket data for an organization in CSV format
- Support bulk ticket reporting and analysis
- Provide downloadable ticket data with flexible filtering and column selection

**Key Validations:**
- \`orgid\` must be a valid numeric organization identifier
- \`offset\` is reset to 0 for exports (pagination not supported)
- Column names are validated against available ticket properties

**Auto-populated Fields:**
- \`offset\`: Always set to 0 for export operations
- \`limit\`: Defaults to 5000 if not specified (no maximum enforced if value is provided)
- \`columns\`: Defaults to standard set if not provided: Ticket, Status, Severity, Title, Organization, Venue, Updated, Reportedby, Category, Sub-Category, Ticket reference
- \`RequesterEmail\`: Automatically included as a header column (inserted after \`Reportedby\`) when \`Reportedby\` is requested, unless already explicitly present
- \`Ticket\` column: Always included as first column regardless of column selection
- File name: Auto-generated as \`tickets-org-{orgId}-{timestamp}.csv\`
- \`Updated\` date: Formatted as "D MMM 'YY" (e.g., "5 Apr '26")
- \`Status\`: Mapped from status ID to status name via \`StatusCache\`
- \`Severity\`: Mapped using \`severityMapping1\` (e.g., 1 → 'Low', 2 → 'Medium', 3 → 'High', 4 → 'Critical')

**Required Fields:**
- Path parameter \`orgid\`: Organization ID

**Query/Path Parameters:**
- \`orgid\` (path, required): Numeric organization ID to export tickets for
- \`status\` (query): Filter by ticket status (comma-separated status names or IDs)
- \`open\` (query, boolean, default: true): Include open and resolved tickets
- \`severity\` (query): Filter by severity level
- \`requesterName\` (query): Filter by ticket requester name
- \`offset\` (query): Ignored for exports, always reset to 0
- \`limit\` (query, default: 5000): Maximum number of tickets to export (defaults to 5000 if not provided, no upper limit enforced)
- \`columns\` (query): Comma-separated list of column names to include (e.g., "Ticket,Status,Severity,Title")
- \`search\` (query): Search term to filter tickets
- \`order\` (query): Sort order (asc/desc)
- \`orderkey\` (query): Field to sort by
- \`filter\` (query, enum: Active/Awaiting customer/Critical/All, default: All): Predefined filter type
- \`ticketid\` (query): Filter by specific ticket ID
- \`infraId\` (query): Filter by infrastructure ID
- \`networkId\` (query): Filter by network ID
- \`venueId\` (query): Filter by venue ID (minimum 1)
- \`category\` (query): Filter by ticket category
- \`subCategory\` (query): Filter by ticket sub-category
- \`view\` (query, enum: Network/Business/Deployment): Filter by view type
- \`type\` (query, enum: Bug/New Feature): Filter by ticket type

**Response:**
- Returns CSV file with \`Content-Type: text/csv\`
- \`Content-Disposition\` header set to \`attachment; filename="tickets-org-{orgId}-{timestamp}.csv"\`
- CSV format: Header row followed by data rows
- CSV values are properly escaped (quotes doubled, fields wrapped in quotes if containing commas/newlines)
- Available columns: Ticket, Status, Severity, Title, Organization, Venue, Updated, Total Comments (renamed from Comment), Reportedby, RequesterEmail, Category, Sub-Category, Ticket reference, Committed Release

**Behavior:**
- Makes internal localhost API call to \`GET /api/v1/ticket/organization/{orgid}\` with \`exportData=true\` flag
- Forwards all query parameters to internal API for filtering
- Retrieves status ID-to-name mapping from \`StatusCache\`
- Maps severity values using \`severityMapping1\` constant
- Formats \`Updated\` dates as "D MMM 'YY" format using \`formatProvisionedDate()\`
- Ensures 'Ticket' column is always first in output
- Renames 'Comment' column to 'Total Comments' in header
- Auto-includes 'RequesterEmail' header column when 'Reportedby' is requested (inserted immediately after 'Reportedby' column, unless 'RequesterEmail' is already explicitly present in the column list)
- CSV escaping: Doubles internal quotes, wraps fields containing quotes/commas/newlines in quotes
- Sets \`Access-Control-Expose-Headers: Content-Disposition\` for frontend filename access
- Returns Response object directly with CSV content

**Error Responses:**
- \`400\`: Invalid organization ID or malformed query parameters
- \`500\`: Internal API call failure, unexpected payload format, status cache error, or CSV generation failure`,
  })
  async exportTicketsByOrganizationId(
    @param({
      name: 'status',
      in: 'query',
      description: 'status of tickets',
      schema: {type: 'string'},
    })
    status: string,
    @param({
      name: 'open',
      in: 'query',
      description: 'Open and Resolved tickets',
      schema: {type: 'boolean', default: true},
    })
    open: boolean,
    @param({
      name: 'severity',
      in: 'query',
      description: 'severity',
      schema: {type: 'string'},
    })
    severity: string,
    @param({
      name: 'requesterName',
      in: 'query',
      description: 'requesterName',
      schema: {type: 'string'},
    })
    requesterName: string,
    @param(offsetProperty) offset: number,
    @param(limitProperty) limit: number,
    @param(ticketColumnProperty) columns: string,
    @param(searchProperty) search: string,
    @param.path.number('orgid') orgId: number,
    @param(orderProperty) order: string,
    @param(orderkeyProperty) orderkey: string,
    @param({
      name: 'filter',
      in: 'query',
      description: 'Filter type',
      schema: {
        type: 'string',
        enum: ['Active', 'Awaiting customer', 'Critical', 'All'],
        default: 'All',
      },
    })
    filter: string,
    @param({
      name: 'ticketid',
      in: 'query',
      description: 'ticketid',
      required: false,
      schema: {type: 'integer'},
    })
    ticketid: number,
    @param({
      name: 'infraId',
      in: 'query',
      description: 'infraId',
      required: false,
      schema: {type: 'integer'},
    })
    infraId: number,
    @param({
      name: 'networkId',
      in: 'query',
      description: 'networkId',
      required: false,
      schema: {type: 'integer'},
    })
    networkId: number,
    @param({
      name: 'venueId',
      in: 'query',
      description: 'venueId',
      schema: {type: 'number', minimum: 1},
    })
    venueId: number,
    @param({
      name: 'category',
      in: 'query',
      description: 'category',
      schema: {type: 'string'},
    })
    category: string,
    @param({
      name: 'subCategory',
      in: 'query',
      description: 'sub category',
      schema: {type: 'string'},
    })
    subCategory: string,
    @param({
      name: 'view',
      in: 'query',
      description: 'view type',
      schema: {type: 'string', enum: ['Network', 'Business', 'Deployment']},
    })
    view: string,
    @param({
      name: 'type',
      in: 'query',
      description: 'Type of tickets to filter',
      schema: {type: 'string', enum: ['Bug', 'New Feature']},
    })
    type: string,
    @inject(RestBindings.Http.RESPONSE) res: Response,
  ): Promise<any | null> {
    try {
      // Sanitize & defaults
      const exportOffset = 0;
      const exportLimit = limit || 5000; // cap
      const colsParam = columns?.trim();

      // Use caller's columns or default list
      const columnsForAPI = colsParam || 'Ticket,Status,Severity,Title,Description,Organization,Venue,Updated,Reportedby,Category,Sub-Category,Ticket reference,Committed Release';

      const queryParams = `?offset=${exportOffset}&limit=${exportLimit}` +
        `${search ? `&search=${encodeURIComponent(search)}` : ''}` +
        `&columns=${encodeURIComponent(columnsForAPI)}` +
        `${filter ? `&filter=${encodeURIComponent(filter)}` : ''}` +
        `${order ? `&order=${encodeURIComponent(order)}` : ''}` +
        `${orderkey ? `&orderkey=${encodeURIComponent(orderkey)}` : ''}` +
        `${status ? `&status=${encodeURIComponent(status)}` : ''}` +
        `${severity ? `&severity=${encodeURIComponent(severity)}` : ''}` +
        `${requesterName ? `&requesterName=${encodeURIComponent(requesterName)}` : ''}` +
        `${ticketid ? `&ticketid=${ticketid}` : ''}` +
        `${infraId ? `&infraId=${infraId}` : ''}` +
        `${networkId ? `&networkId=${networkId}` : ''}` +
        `${venueId ? `&venueId=${venueId}` : ''}` +
        `${category ? `&category=${encodeURIComponent(category)}` : ''}` +
        `${subCategory ? `&subCategory=${encodeURIComponent(subCategory)}` : ''}` +
        `${view ? `&view=${encodeURIComponent(view)}` : ''}` +
        `${type ? `&type=${encodeURIComponent(type)}` : ''}` +
        `${open !== undefined ? `&open=${open}` : ''}` +
        `&exportData=true`;

      const ticketURL = `http://localhost:${process.env.PORT}/api/v1/ticket/organization/${orgId}` + queryParams;
      this.info(`exportTicketsByOrganizationId: Fetching data from ${ticketURL}`);

      const apiRes: any = await this.apiClient.interMicroServiceCallUsingReq({method: 'GET', url: ticketURL});

      if (apiRes?.error) {
        this.error('exportTicketsByOrganizationId: downstream error', apiRes.error);
        const {status, message, code} = apiRes.error;
        Util.throwCustomError(
          status || 500,
          message || ErrorMessage.SOMETHING_WENT_WRONG,
          code || ErrorCode.SOMETHING_WENT_WRONG
        );
      }
      const payload = apiRes?.data ?? apiRes;
      const tickets = payload?.tickets ?? payload ?? [];
      this.info(` ticket count from internal API call - ${tickets.length}\n`);

      if (!Array.isArray(tickets)) {
        this.error(`exportTicketsByOrganizationId: Unexpected tickets payload`);
        Util.throwCustomError(500, ErrorMessage.SOMETHING_WENT_WRONG, ErrorCode.SOMETHING_WENT_WRONG);
      }

      // Determine columns
      const defaultColumns = [
        'Ticket', 'Status', 'Severity', 'Title', 'Description', 'Organization', 'Venue', 'Updated', 'Reportedby', 'Category', 'Sub-Category', 'Ticket reference'
      ];
      let columnList = colsParam ? colsParam.split(',').map(c => c.trim()).filter(Boolean) : defaultColumns;
      // Ensure required base if empty
      if (!columnList.length) columnList = defaultColumns;

      // Always ensure 'Ticket' is first
      if (!columnList.includes('Ticket')) {
        columnList.unshift('Ticket');
      } else {
        // Move 'Ticket' to first position if present elsewhere
        columnList = ['Ticket', ...columnList.filter(c => c !== 'Ticket')];
      }

      // If Reportedby requested, also include email silently for mapping but not duplicate header unless user specified
      const includeEmail = columnList.includes('Reportedby');
      // Prepare CSV header
      const headers = [...columnList];
      if (includeEmail && !headers.includes('RequesterEmail')) {
        headers.splice(headers.indexOf('Reportedby') + 1, 0, 'RequesterEmail');
      }
      // Rename Comment -> Total Comments
      if (headers.includes('Comment')) {
        headers[headers.indexOf('Comment')] = 'Total Comments';
      }

      // Build rows
      const rows: string[] = [];
      rows.push(headers.map(csvEscape).join(','));

      // Get status mapping from cache
      const statusIdToNameMap = await this.statusCache.getIdToNameMapping();

      tickets.forEach((t: any) => {
        const mapped: Record<string, any> = {
          'Ticket': t.freshworksTicketId,
          'Status': statusIdToNameMap[t.status] || t.status,
          'Severity': severityMapping1[t.severity] || t.severity,
          'Title': t.subject,
          'Description': t.description || '',
          'Organization': t.orgName || '',
          'Venue': t.venueName || '',
          'Updated': t.updatedAt ? this.formatProvisionedDate(t.updatedAt) : '',
          'Total Comments': t.commentCount ?? '',
          'Reportedby': t.requesterName || '',
          'RequesterEmail': t.requesterEmail || '',
          'Category': t.category || '',
          'Sub-Category': t.subCategory || '',
          'Ticket reference': t.ticketReference || '',
          'Committed Release': t.committedRelease || ''
        };
        const row = headers.map(h => csvEscape(mapped[h] ?? ''));
        rows.push(row.join(','));
      });

      const csv = rows.join('\n');
      const timestamp = new Date().toISOString().replace(/[:.-]/g, '-');
      const fileName = `tickets-org-${orgId}-${timestamp}.csv`;
      res.contentType('text/csv');
      res.setHeader('Content-Disposition', `attachment; filename="${fileName}"`);
      res.setHeader('Access-Control-Expose-Headers', 'Content-Disposition');
      res.send(csv);
      return res;

    } catch (e) {
      this.error(`get error for exportTicketsByOrganizationId: Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }


}
