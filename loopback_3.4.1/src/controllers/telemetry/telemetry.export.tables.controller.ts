import { AuthenticationBindings, authenticate } from "@loopback/authentication";
import { inject } from "@loopback/context";
import { repository } from "@loopback/repository";
import {
  get,
  HttpErrors,
  oas,
  param,
  Request,
  response,
  Response,
  RestBindings,
  tags,
} from "@loopback/rest";
import { PromisePool } from "@supercharge/promise-pool/dist/promise-pool";
import { DbDataSource } from "../../datasources";
import { BaseLogger } from "../../logging";
import {
  infraCategoryPathProperty,
  infraTypeQueryProperty,
  venueIdsQueryProperty,
  orgIdsQueryProperty,
  infraStatusQueryProperty,
  //serialNumberQueryProperty,
  operationsQueryProperty,
  firmwareVersionQueryProperty,
  tasksQueryProperty,
  venuestateQueryProperty,
  locationQueryProperty,
  macAddressQueryProperty,
  orderInfrasProperty,
  searchInfraProperty,
  orderByInfraProperty,
  orderProperty,
  infraQuickFilterProperty,
  infraColumnProperty,
  timezoneOffsetProperty,
  viewTypeProperty,
  listResponseProperty,
  orgColumnProperty,
  orgFilterProperty,
  orderByOrgProperty,
  searchOrgProperty,
  getAlarmsQueryProperty,
  orgOrderProperty,
  forAssociationQueryProperty,
  infraIdsQueryProperty,
  venueColumnProerty,
  venueFilterProperty,
  venueOrderProperty,
  venueOrderByProperty,
  venueSearchProperty,
  orderVenuesProperty,
  rollupInfrasProperty,
  stateSortingProperty,
  exportQueryProperty,
  venueIdPathProperty,
  getCurrentOrgProperty,
  vwColumnProperty,
  firmwareVersionTypeProperty,
  firmwareStatusQueryProperty,
} from "../../models";
import { InfraTypeRepository, OrganizationRepository } from "../../repositories";
import { OrgUtility } from "../../services";
import { promisify } from "util";
import { alertsColumnProperty, alertTypeFilterNotificationProperty, impactFilterNotificationProperty, infraIdAlertQueryProperty, notificationOrderByProperty, orgIdAlertQueryProperty, orgIdPathProperty, statusNotificationProperty, venueIdAlertQueryProperty } from "../properties";
import { months } from "moment";
import { CONSTANT } from "../../global";
import { APIClient, APIClientBindings, APIClientReq } from "../../components";
import { searchWithVWHInfraProperty } from "./telemetry.infra-org.controller";
var excel = require("excel4node");
var path = require("path");
const fs = require("fs");
const textHeaders = ["VLAN", "Band", "Channel", "Connected", "RSSI"];
const venueStateDefinitions: any = {
  [CONSTANT.STATE.VENUE.DEPLOYMENT]: "Deployment",
  [CONSTANT.STATE.VENUE.DESIGN]: "Design",
  [CONSTANT.STATE.VENUE.DISABLED]: "Disabled",
  [CONSTANT.STATE.VENUE.LIVE]: "Live",
};
const orgStateDefinitions: any = {
  MSP: {
    [CONSTANT.STATE.MSP.DISABLED]: "Disabled",
    [CONSTANT.STATE.MSP.LIVE]: "Live",
    [CONSTANT.STATE.MSP.ONBOARDING]: "Onboarding",
    [CONSTANT.STATE.MSP.OPPORTUNITY]: "Opportunity",
  },
  Business: {
    [CONSTANT.STATE.BUSINESS.DISABLED]: "Disabled",
    [CONSTANT.STATE.BUSINESS.LIVE]: "Live",
    [CONSTANT.STATE.BUSINESS.OPPORTUNITY]: "Opportunity",
    [CONSTANT.STATE.BUSINESS.ONBOARDING]: "Onboarding",
  },
};
const venueTypeDefinition:any = {
  1: "Site Venue",
  2: "Sub Venue"
}
const infraCategoryDefinition:any = {
  1: "Access Point",
  2: "Switch"
}
const orgTypeDefinition:any = {
1: "Shasta",
2: "MSP",
3: "Business",
4: "Virtual Warehouse"
}

export class TelemetyExportTablesController extends BaseLogger {
  constructor(
    @repository(OrganizationRepository)
    public organizationRepository: OrganizationRepository,
    @repository(InfraTypeRepository) public infraTypeRepository: InfraTypeRepository,
    @inject(RestBindings.Http.REQUEST) protected req: Request,
    @inject("datasources.db") private DataSource: DbDataSource,
    @inject("services.org-service") private orgUtil: OrgUtility,
    @inject(APIClientBindings.CLIENT_REQ) private apiClient: APIClientReq,
    @inject(AuthenticationBindings.CURRENT_USER, { optional: true })
    private currentUser: IdentityContext
  ) {
    currentUser = currentUser || {};
    super({method: currentUser.method, identifier:`${currentUser.tokenType} user:${currentUser?.identityId || 'unknown'}`, url: currentUser.url, os: currentUser.os, browser: currentUser.browser})
  }

  private validateFileName(fileName: string) {
    if (fileName.includes('..') || path.isAbsolute(fileName)) {
            throw new HttpErrors.BadRequest(`Invalid file name : ${fileName}`);
    }
    const resolved = path.resolve(process.cwd(), fileName);
    if (resolved.startsWith(process.cwd())) return resolved;
    throw new HttpErrors.BadRequest(`Invalid file name: ${fileName}`);
  }
  formatSpeed(rawSpeed: number | null | undefined): string {
    if (!rawSpeed || typeof rawSpeed !== "number") return "";
    if (rawSpeed >= 1000) {
        return `${(rawSpeed / 1000).toFixed(1).replace(/\.0$/, "")} Gbps`;
    } else {
        return `${rawSpeed} Mbps`;
    }
}

  formatProvisionedDate(dateInput: any) {
    const date = new Date(dateInput);
  
    const day = date.getDate(); // 1-31
    const monthShort = date.toLocaleString('en-US', { month: 'short' }); // Jan, Feb, etc.
    const yearShort = String(date.getFullYear()).slice(-2); // Get last 2 digits of year
  
    return `${day} ${monthShort} '${yearShort}`;
  }

  getDifferenceFromTimestamp(timestamp: any) {
    const dateFromTimestamp: any = new Date(timestamp);
    const currentDate: any = new Date();

    let diff = currentDate - dateFromTimestamp;

    let diffSeconds = Math.floor(diff / 1000);
    let diffMinutes = Math.floor(diffSeconds / 60);
    diffSeconds = diffSeconds % 60;
    let diffHours = Math.floor(diffMinutes / 60);
    diffMinutes = diffMinutes % 60;
    let diffDays = Math.floor(diffHours / 24);
    diffHours = diffHours % 24;

    let diffMonths = 0;
    let diffYears = 0;

    const monthDays = [31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
    while (diffDays >= 365) {
      let year = dateFromTimestamp.getFullYear() + diffYears;
      let isLeap = (year % 4 === 0 && year % 100 !== 0) || year % 400 === 0;
      if (isLeap && diffDays >= 366) {
        diffDays -= 366;
      } else if (!isLeap && diffDays >= 365) {
        diffDays -= 365;
      } else {
        break;
      }
      diffYears++;
    }

    while (diffDays >= monthDays[currentDate.getMonth()]) {
      diffDays -= monthDays[currentDate.getMonth()];
      diffMonths++;
      if (diffMonths >= 12) {
        diffMonths -= 12;
        diffYears++;
      }
    }

    var timeValue = "";
    if (diffYears > 0) {
      timeValue = `${diffYears} Year(s)`;
    } else if (diffMonths > 0) {
      timeValue = `${diffMonths} Months(s)`;
    } else if (diffDays > 0) {
      timeValue = `${diffDays} Day(s)`;
    } else if (diffHours > 0) {
      timeValue = `${diffHours} Hr(s)`;
    } else if (diffMinutes > 0) {
      timeValue = `${diffMinutes} Min(s)`;
    } else {
      timeValue = `${diffSeconds} Sec(s)`;
    }

    return timeValue;
  }
  formatUptime(seconds: number) {
    let days = Math.floor(seconds / (24 * 3600));
    seconds %= 24 * 3600;

    let hours = Math.floor(seconds / 3600);
    seconds %= 3600;

    let minutes = Math.floor(seconds / 60);
    seconds %= 60;

    let parts = [];
    if (days > 0) parts.push(`${days} ${days === 1 ? "Day" : "Days"}`);
    if (hours > 0) parts.push(`${hours} ${hours === 1 ? "Hour" : "Hours"}`);
    if (minutes > 0) parts.push(`${minutes} ${minutes === 1 ? "Minute" : "Minutes"}`);
    if (seconds > 0 || parts.length === 0) parts.push(`${seconds} ${seconds === 1 ? "Second" : "Seconds"}`);

    return parts.join(" ");
  }
  async createWorkSheetData(
    file: any,
    sheetName: string,
    headers: string[],
    data: any,
    style: any
  ) {
    var sheet = file.addWorksheet(sheetName);

    const wrapStyle = file.createStyle({
      alignment: {
        wrapText: true,
      },
    });

    const boldStyle = file.createStyle({
      font: {
        bold: true,
      },
    });

    headers.forEach((header: any, index: number) => {
      sheet
        .cell(1, index + 1)
        .string(header)
        .style(style)
        .style(boldStyle);
      if (textHeaders?.includes(header)) {
        sheet.column(index + 1).setWidth(10);
      } else if (header == "Description") {
        sheet.column(index + 1).setWidth(130);
      } else if (header == "Tasks" || header == "Pending Task") {
        sheet.column(index + 1).setWidth(60);
      } else if (header == "Operations") {
        sheet.column(index + 1).setWidth(40);
      } else if (header == "Infrastructure") {
        sheet.column(index + 1).setWidth(50);
      } else if (header == "Alarms") {
        sheet.column(index + 1).setWidth(60);
      } else if (header == "VenueAddress") {
        sheet.column(index + 1).setWidth(150);
      } else if (header == "Hierarchical" || header == "Speedtest") {
        sheet.column(index + 1).setWidth(80);
      } else if (header == "Venue" || header == "Venues") {
        sheet.column(index + 1).setWidth(60);
      } else if (header == "Radio 2G") {
        sheet.column(index + 1).setWidth(40);
      } else if (header == "Radio 5G") {
        sheet.column(index + 1).setWidth(40);
      } else if (header == "Radio 6G") {
        sheet.column(index + 1).setWidth(40);
      } else if (header == "Actual Timestamp"){
        sheet.column(index + 1).setWidth(35);
      } else if (header == "Connected To"){
        sheet.column(index + 1).setWidth(40);
      } else {
        sheet.column(index + 1).setWidth(20);
      }
    });

    const getColumnIndex = (header: string) => {
      return headers.indexOf(header) + 1;
    };

    var rowIndex = 2;
    for (let i = 0; i < data?.length; i++) {
      for (let j = 0; j < headers?.length; j++) {
        const columnIndex = getColumnIndex(headers[j]);
        const value = data[i][headers[j]];
        if (typeof value === "string") {
          sheet.cell(rowIndex, columnIndex).string(value).style(style);
          if (data[i]["Column Name"] == "InfraType") {
            sheet.cell(rowIndex, columnIndex).string(value).style(wrapStyle);
          }
        } else if (typeof value === "number") {
          sheet.cell(rowIndex, columnIndex).number(value).style(style);
        }
      }
      rowIndex = rowIndex + 1;
    }
  }

  async createLegendSheetForOrgList(
    file: any,
    columnArray: string[],
    style: any,
    orgId: Number
  ) {
    var columnInfoArr = ["Column Name", "Description"];
    var columnData = [] as any;

    for (let i = 0; i < columnArray?.length; i++) {
      var obj = {} as any; 
      if (columnArray[i] == "OrgType") {
        obj["Column Name"] = "OrgType";
        obj["Description"] =
          "The type identifier for the organization (1: Shasta, 2: MSP, 3: Business).";
      }
      if (columnArray[i] == "VenueType") {
        obj["Column Name"] = "VenueType";
        obj["Description"] =
          "The type identifier for the venue (1: Site, 2: Sub Venue).";
      }
      if (columnArray[i] == "VenueId") {
        obj["Column Name"] = "VenueId";
        obj["Description"] = "The unique identifier for the venue.";
      }
      if (columnArray[i] == "OrgId") {
        obj["Column Name"] = "OrgId";
        obj["Description"] = "The unique identifier for the organization.";
      }
      if (columnArray[i] == "Name") {
        obj["Column Name"] = "Name";
        obj["Description"] = "The name of the organization.";
      }
      if (columnArray[i] == "Entity") {
        obj["Column Name"] = "Entity";
        obj["Description"] =
          "It is an entity identifier in the system (Organization, Venue).";
      }
      if (columnArray[i] == "Operations_Ticket") {
        obj["Column Name"] = "Operations_Ticket";
        obj["Description"] =
          "The operations of the organization which includes Ticket notifications.";
      }
      if (columnArray[i] == "Operations_Alarm") {
        obj["Column Name"] = "Operations_Alarm";
        obj["Description"] =
          "The operations of the organization which includes Alarm notifications.";
      }
      if (columnArray[i] == "Operations_Firmware") {
        obj["Column Name"] = "Operations_Firmware";
        obj["Description"] =
          "The operations of the organization which includes Firmware Schedule update notifications.";
      }
      if (columnArray[i] == "Pending_Tasks") {
        obj["Column Name"] = "Pending_Tasks";
        obj["Description"] =
          "It includes count of pending tasks for the organization.";
      }
      if (columnArray[i] == "Total_Tasks") {
        obj["Column Name"] = "Total_Tasks";
        obj["Description"] = "It includes count of total tasks for the organization.";
      }
      
      if (columnArray[i] == "Avg Uptime") {
        obj["Column Name"] = "Avg Uptime";
        obj["Description"] =
          "It refers to the time that a system, service, or infrastructure is operational and available over a given period";
      }
      if (columnArray[i] == "Country") {
        obj["Column Name"] = "Country";
        obj["Description"] =
          "The country where the organization is situated";
      }
      if (columnArray[i] == "Infrastructure_Online") {
        obj["Column Name"] = "Infrastructure_Online";
        obj["Description"] =
          "The infrastructure of the venues which includes online infrastructure.";
      }
      if (columnArray[i] == "Infrastructure_Total") {
        obj["Column Name"] = "Infrastructure_Total";
        obj["Description"] =
          "The infrastructure of the venues which includes total infrastructure.";
      }
      if (columnArray[i] == "Venues_Online") {
        obj["Column Name"] = "Venues_Online";
        obj["Description"] =
          "The venues of the organization which includes online venues.";
      }
      if (columnArray[i] == "Venues_Total") {
        obj["Column Name"] = "Venues_Total";
        obj["Description"] =
          "The venues of the organization which includes total venues.";
      }
      if (columnArray[i] == "Alarms_Critical") {
        obj["Column Name"] = "Alarms_Critical";
        obj["Description"] =
          "The critical alarms associated with the organization.";
      }
      if (columnArray[i] == "Alarms_Major") {
        obj["Column Name"] = "Alarms_Major";
        obj["Description"] =
          "The major alarms associated with the organization.";
      }
      if (columnArray[i] == "State") {
        obj["Column Name"] = "State";
        obj["Description"] =
          "The state of the organization (1: Disabled, 2: Live, 3: Onboarding, 4: Opportunity).";
      }
      if (columnArray[i] == "Created") {
        obj["Column Name"] = "Created";
        obj["Description"] =
          "The total duration that the venue has been operational or providing service, typically measured in months or years";
      }
      if (columnArray[i] == "Live") {
        obj["Column Name"] = "Live";
        obj["Description"] = "The live sites of the organization.";
      }
      if (columnArray[i] == "Proposals") {
        obj["Column Name"] = "Proposals";
        obj["Description"] =
          "The total proposed amount for services or infrastructure at the organization.";
      }
      if (columnArray[i] == "Proposed Subs") {
        obj["Column Name"] = "Proposed Subs";
        obj["Description"] =
          "The total number of proposals associated with the organization including inProgess, Accepted, Ordered.";
      }
      if (columnArray[i] == "Parent") {
        obj["Column Name"] = "Parent";
        obj["Description"] =
          "The name of the parent organization to which current organization or venue belongs";
      }
      if (columnArray[i] == "Hierarchical") {
        obj["Column Name"] = "Hierarchical";
        obj["Description"] =
          "A representation of the organization hierarchy, showing the relationship between the parent and child organizations.";
      }
      if (columnArray[i] == "Design") {
        obj["Column Name"] = "Design";
        obj["Description"] =
          "Number of venues currently in the design state";
      }
      if (columnArray[i] == "Deployment") {
        obj["Column Name"] = "Deployment";
        obj["Description"] =
        "Number of venues being deployed"
      }
      columnData.push(obj);
    }

    await this.createWorkSheetData(
      file,
      `Column Info`,
      columnInfoArr,
      columnData,
      style
    );
  }

  async createLegendSheetForVenueList(
    file: any,
    columnArray: string[],
    style: any,
    orgId: Number
  ) {
    var columnInfoArr = ["Column Name", "Description"];
    var columnData = [] as any;

    for (let i = 0; i < columnArray?.length; i++) {
      var obj = {} as any;
      // if (columnArray[i] == "Status") {
      //   obj["Column Name"] = "Status";
      //   obj["Description"] =
      //     "The current status of the infrastructure (Online, Offline, Pending, 3rd Party).";
      // }
      if (columnArray[i] == "Entity") {
        obj["Column Name"] = "Entity";
        obj["Description"] =
          "It is an entity identifier in the system (Organization, Venue, Infrastructure).";
      }
      if (columnArray[i] == "Hierarchical") {
        obj["Column Name"] = "Hierarchical";
        obj["Description"] =
          "A representation of the venue's hierarchy, showing the relationship between the parent and child venues.";
      }
      if (columnArray[i] == "Parent") {
        obj["Column Name"] = "Parent";
        obj["Description"] =
          "The name of the parent venue or organization to which the current venue belongs";
      }
      if (columnArray[i] == "VenueType") {
        obj["Column Name"] = "VenueType";
        obj["Description"] =
          "The type identifier for the venue (1: Site, 2: Sub Venue).";
      }
      if (columnArray[i] == "OrgType") {
        obj["Column Name"] = "OrgType";
        obj["Description"] =
          "The type identifier for the organization (1: Shasta, 2: MSP, 3: Business).";
      }
      if (columnArray[i] == "VenueId") {
        obj["Column Name"] = "VenueId";
        obj["Description"] = "The unique identifier for the venue.";
      }
      if (columnArray[i] == "OrgId") {
        obj["Column Name"] = "OrgId";
        obj["Description"] = "The unique identifier for the organization.";
      }
      if (columnArray[i] == "Name") {
        obj["Column Name"] = "Name";
        obj["Description"] = "The name of the venue or organization.";
      }
      if (columnArray[i] == "Operations_Ticket") {
        obj["Column Name"] = "Operations_Ticket";
        obj["Description"] =
          "The operations of the venue which includes Ticket notifications.";
      }
      if (columnArray[i] == "Operations_Alarm") {
        obj["Column Name"] = "Operations_Alarm";
        obj["Description"] =
          "The operations of the venue which includes Alarm notifications.";
      }
      if (columnArray[i] == "Operations_Firmware") {
        obj["Column Name"] = "Operations_Firmware";
        obj["Description"] =
          "The operations of the venue which includes Firmware Schedule update notifications.";
      }
      if (columnArray[i] == "Country") {
        obj["Column Name"] = "Country";
        obj["Description"] =
          "The country where the venue is situated";
      }
      if (columnArray[i] == "Infrastructure_Online") {
        obj["Column Name"] = "Infrastructure_Online";
        obj["Description"] =
          "The infrastructure of the venues which includes online infrastructure.";
      }
      if (columnArray[i] == "Infrastructure_Total") {
        obj["Column Name"] = "Infrastructure_Total";
        obj["Description"] =
          "The infrastructure of the venues which includes total infrastructure.";
      }
      if (columnArray[i] == "Pending_Tasks") {
        obj["Column Name"] = "Pending_Tasks";
        obj["Description"] =
          "It includes count of pending tasks for the venue.";
      }
      if (columnArray[i] == "Pending_Total") {
        obj["Column Name"] = "Pending_Total";
        obj["Description"] = "It includes count of total tasks for the venue.";
      }
      if (columnArray[i] == "In-Service") {
        obj["Column Name"] = "In-Service";
        obj["Description"] =
          "The total duration that the venue has been operational or providing service, typically measured in months or years";
      }
      if (columnArray[i] == "Cost") {
        obj["Column Name"] = "Cost";
        obj["Description"] =
          "The actual total amount for services or infrastructure at the venue.";
      }
      if (columnArray[i] == "Release") {
        obj["Column Name"] = "Release";
        obj["Description"] =
          "The current firmware version of the infrastructure belongs to venue.";
      }

      if (columnArray[i] == "Organization") {
        obj["Column Name"] = "Organization";
        obj["Description"] =
          "The name of the organization to which the venue belongs.";
      }
      // if (columnArray[i] == "Venue") {
      //   obj["Column Name"] = "Venue";
      //   obj["Description"] =
      //     "The name of the venue to which the infrastructure belongs.";
      // }

      if (columnArray[i] == "State") {
        obj["Column Name"] = "State";
        obj["Description"] =
          "The state of the venue (1: Deployment, 2: Design, 3: Disabled, 4: Live).";
      }
      if (columnArray[i] == "Created") {
        obj["Column Name"] = "Created";
        obj["Description"] =
          "The total duration that the venue has been operational or providing service, typically measured in months or years";
      }
      if (columnArray[i] == "Proposed") {
        obj["Column Name"] = "Proposed";
        obj["Description"] =
          "The total proposed amount for services or infrastructure at the venue.";
      }
      if (columnArray[i] == "VenueAddress") {
        obj["Column Name"] = "VenueAddress";
        obj["Description"] =
          "The complete address of the venue, including address Line, latitude and longitude.";
      }
      if (columnArray[i] == "Proposal Count") {
        obj["Column Name"] = "Proposal Count";
        obj["Description"] =
          "The total number of proposals associated with the venue.";
      }

      if (columnArray[i] == "Alarms_Critical") {
        obj["Column Name"] = "Alarms_Critical";
        obj["Description"] = "The critical alarms associated with the venue.";
      }
      if (columnArray[i] == "Alarms_Major") {
        obj["Column Name"] = "Alarms_Major";
        obj["Description"] = "The major alarms associated with the venue.";
      }
      if (columnArray[i] == "Alarms_Minor") {
        obj["Column Name"] = "Alarms_Minor";
        obj["Description"] = "The minor alarms associated with the venue.";
      }
      
      if (columnArray[i] == "Avg Uptime") {
        obj["Column Name"] = "Avg Uptime";
        obj["Description"] =
          "The uptime of venue in seconds.";
      }
      if (columnArray[i] == "MaxUptime") {
        obj["Column Name"] = "MaxUptime";
        obj["Description"] =
          "Maximum continuous uptime reported by infrastructure devices";
      }
      if (columnArray[i] == "Peak Temp") {
        obj["Column Name"] = "Peak Temp";
        obj["Description"] =
          "Highest device temperature recorded during the reporting period.";
      }
      if (columnArray[i] == "Avg Temp") {
        obj["Column Name"] = "Avg Temp";
        obj["Description"] =
          "Average device operating temperature.";
      }
      if (columnArray[i] == "Min Temp") {
        obj["Column Name"] = "Min Temp";
        obj["Description"] =
          "Lowest device temperature recorded during the reporting period.";
      }

      columnData.push(obj);
    }

    await this.createWorkSheetData(
      file,
      `Column Info`,
      columnInfoArr,
      columnData,
      style
    );
  }

  async createLegendSheetForInfraList(
    file: any,
    columnArray: string[],
    style: any,
    orgId: Number
  ) {
    var columnInfoArr = ["Column Name", "Description"];
    var columnData = [] as any;

    for (let i = 0; i < columnArray?.length; i++) {
      var obj = {} as any;
      if (columnArray[i] == "Status") {
        obj["Column Name"] = "Status";
        obj["Description"] =
          "The current status of the infrastructure (Online, Offline, Pending, 3rd Party).";
      }
      if (columnArray[i] == "Created") {
        obj["Column Name"] = "Created";
        obj["Description"] =
          "The total duration that the venue has been operational or providing service";
      }
      if (columnArray[i] == "Name") {
        obj["Column Name"] = "Name";
        obj["Description"] = "The name of the infrastructure.";
      }
      if(columnArray[i] == "Model"){
        obj["Column Name"] = "Model";
        obj["Description"] = "The type of infrastructure."
      }
      if (columnArray[i] == "Entity") {
        obj["Column Name"] = "Entity";
        obj["Description"] =
          "It is an entity identifier in the system (Organization, Venue, Infrastructure).";
      }
      if (columnArray[i] == "Organization") {
        obj["Column Name"] = "Organization";
        obj["Description"] =
          "The name of the organization to which the infrastructure belongs.";
      }
      if (columnArray[i] == "Venue") {
        obj["Column Name"] = "Venue";
        obj["Description"] =
          "The name of the venue to which the infrastructure belongs.";
      }
      if (columnArray[i] == "Release") {
        obj["Column Name"] = "Release";
        obj["Description"] =
          "The current firmware version of the infrastructure.";
      }
      if (columnArray[i] == "Operations_Ticket") {
        obj["Column Name"] = "Operations_Ticket";
        obj["Description"] =
          "The operations of the infrastructure which includes Ticket notifications.";
      }
      if (columnArray[i] == "Operations_Alarm") {
        obj["Column Name"] = "Operations_Alarm";
        obj["Description"] =
          "The operations of the infrastructure which includes Alarm notifications.";
      }
      if (columnArray[i] == "Operations_Firmware") {
        obj["Column Name"] = "Operations_Firmware";
        obj["Description"] =
          "The operations of the infrastructure which includes Firmware Schedule update notifications.";
      }
      if (columnArray[i] == "MAC Address") {
        obj["Column Name"] = "MAC Address";
        obj["Description"] = "The MAC Address of the infrastructure.";
      }
      if (columnArray[i] == "InfraItemId") {
        obj["Column Name"] = "InfraItemId";
        obj["Description"] = "The unique identifier for the infrastructure.";
      }
      if (columnArray[i] == "InfraCategory") {
        obj["Column Name"] = "InfraCategory";
        obj["Description"] =
          "The category of the infrastructure (1: Access Point, 2: Switch).";
      }
      if (columnArray[i] == "Type") {
        obj["Column Name"] = "Type";
        obj["Description"] = "The hardware type of the infrastructure.";
      }
      if (columnArray[i] == "OrgId") {
        obj["Column Name"] = "OrgId";
        obj["Description"] = "The unique identifier for the organization.";
      }
      // if (columnArray[i] == "OrgTypeId") {
      //   obj["Column Name"] = "OrgTypeId";
      //   obj["Description"] =
      //     "The type identifier for the organization (1: Shasta, 2: MSP, 3: Business).";
      // }
      if (columnArray[i] == "VenueId") {
        obj["Column Name"] = "VenueId";
        obj["Description"] = "The unique identifier for the venue.";
      }
      if (columnArray[i] == "InfraType") {
        var types = "";
        var typeArr = [] as any;
        let infraTypes = await this.DataSource.execute(`select * from "InfraType" order by infra_category, infra_type asc;`);
        if (infraTypes?.length) {
          for (let i = 0; i < infraTypes?.length; i++) {
            typeArr.push(
              `${infraTypes[i]?.infra_type_id}: ${infraTypes[i]?.infra_type}`
            );
          }
        }

        if (typeArr?.length > 0) {
          types = `\n${typeArr.join("\n")}`;
        }

        obj["Column Name"] = "InfraType";
        obj[
          "Description"
        ] = `The hardware model type identifier of the infrastructure.${types}`;
      }
      if (columnArray[i] == "OrgType") {
        obj["Column Name"] = "OrgType";
        obj["Description"] =
          "The type identifier for the organization (1: Shasta, 2: MSP, 3: Business).";
      }
      if (columnArray[i] == "VenueType") {
        obj["Column Name"] = "VenueType";
        obj["Description"] =
          "The type identifier for the venue (1: Site, 2: Sub Venue).";
      }
      if (columnArray[i] == "Tasks_Initialized") {
        obj["Column Name"] = "Tasks_Initialized";
        obj["Description"] =
          "It indicates whether the infrastructure setup process has been initialized.";
      }
      if (columnArray[i] == "Tasks_Photos") {
        obj["Column Name"] = "Tasks_Photos";
        obj["Description"] =
          "It indicates whether photos have been taken and attached during the setup process.";
      }
      if (columnArray[i] == "Tasks_Installed") {
        obj["Column Name"] = "Tasks_Installed";
        obj["Description"] =
          "It Shows whether the infrastructure has been successfully installed.";
      }
      if (columnArray[i] == "Tasks_Validated") {
        obj["Column Name"] = "Tasks_Validated";
        obj["Description"] =
          "It Indicates whether the installed infrastructure has been validated.";
      }
      if (columnArray[i] == "Speedtest_Ping") {
        obj["Column Name"] = "Speedtest_Ping";
        obj["Description"] =
          "It Measures the latency or response time of the network connection.";
      }
      if (columnArray[i] == "Speedtest_Uplink") {
        obj["Column Name"] = "Speedtest_Uplink";
        obj["Description"] =
          "It indicates the upload speed of the network connection.";
      }
      if (columnArray[i] == "Speedtest_Downlink") {
        obj["Column Name"] = "Speedtest_Downlink";
        obj["Description"] =
          "It indicates the download speed of the network connection.";
      }
      if (columnArray[i] == "Room") {
        obj["Column Name"] = "Room";
        obj["Description"] = "The room where the infrastructure is placed.";
      }
      if (columnArray[i] == "Location") {
        obj["Column Name"] = "Location";
        obj["Description"] = "The location where the infrastructure is placed.";
      }
      if (columnArray[i] == "Private IP") {
        obj["Column Name"] = "Private IP";
        obj["Description"] = "The Private IP Address of the infrastructure.";
      }
      if (columnArray[i] == "Public IP") {
        obj["Column Name"] = "Public IP";
        obj["Description"] = "The Public IP Address of the infrastructure.";
      }
      if (columnArray[i] == "AP Profile") {
        obj["Column Name"] = "AP Profile";
        obj["Description"] =
          "The name of the AP Profile applied to the infrastructure.";
      }
      if (columnArray[i] == "ApProfileId") {
        obj["Column Name"] = "ApProfileId";
        obj["Description"] =
          "The unique identifier for the AP Profile applied to the infrastructure.";
      }
      if (columnArray[i] == "Switch Profile") {
        obj["Column Name"] = "Switch Profile";
        obj["Description"] =
          "The Switch Profile applied to the infrastructure.";
      }
      if (columnArray[i] == "SwitchProfileId") {
        obj["Column Name"] = "SwitchProfileId";
        obj["Description"] =
          "The unique identifier for the Switch Profile applied to the infrastructure.";
      }
      if (columnArray[i] == "RF Profile") {
        obj["Column Name"] = "RF Profile";
        obj["Description"] = "The RF Profile applied to the infrastructure.";
      }
      if (columnArray[i] == "RfProfileId") {
        obj["Column Name"] = "RfProfileId";
        obj["Description"] =
          "The unique identifier for the RF Profile applied to the infrastructure.";
      }
      if (columnArray[i] == "Radio 2G") {
        obj["Column Name"] = "Radio 2G";
        obj["Description"] = "The 2G radio details for the infrastructure.";
      }
      if (columnArray[i] == "Radio 5G") {
        obj["Column Name"] = "Radio 5G";
        obj["Description"] = "The 5G radio details for the infrastructure.";
      }
      if (columnArray[i] == "Radio 6G") {
        obj["Column Name"] = "Radio 6G";
        obj["Description"] = "The 6G radio details for the infrastructure.";
      }
      if (columnArray[i] == "Serial Number") {
        obj["Column Name"] = "Serial Number";
        obj["Description"] =
          "The unique identifier assigned to each piece of infrastructure (e.g., Access Points, Switches) within the organization for tracking and management purposes.";
      }
      if (columnArray[i] == "Asset Tag") {
        obj["Column Name"] = "Asset Tag";
        obj["Description"] =
          "A unique identifier or code assigned to each piece of infrastructure for inventory and asset management, typically used for tracking and maintenance purposes.";
      }
      if (columnArray[i] == "Provisioned Date") {
        obj["Column Name"] = "Provisioned Date";
        obj["Description"] =
          "The date at which infrastructure is provisioned in day-month-year format.";
      }
      if (columnArray[i] == "Temperature"){
        obj["Column Name"] = "Temperature";
        obj["Description"] =
          "The current operating temperature of the infrastructure device.";
      }
      if (columnArray[i] == "DHCP-VSI") {
        obj["Column Name"] = "DHCP-VSI";
        obj["Description"] =
          "DHCP allows devices to connect to a network and receive all necessary network information.";
      }
      if (columnArray[i] == "Actual Timestamp") {
        obj["Column Name"] = "Actual Timestamp";
        obj["Description"] =
          "The actual timestamp at which infrastructure is provisioned.";
      }
      if (columnArray[i] == "Connected To") {
        obj["Column Name"] = "Connected To";
        obj["Description"] =
          "The infrastructure device this item is linked to, including its name, model, type, status, and category.";
      }
      if (columnArray[i] == "Speed") {
        obj["Column Name"] = "Speed";
        obj["Description"] =
          "The network speed or throughput associated with the infrastructure device.";
      }
      if (columnArray[i] == "UpTime") {
        obj["Column Name"] = "UpTime";
        obj["Description"] =
          "The total duration that a piece of infrastructure has been operational and available without interruption, typically measured in years, months, days or hours.";
      }
      if (columnArray[i] == "Parent") {
        obj["Column Name"] = "Parent";
        obj["Description"] =
          "The name of the parent venue or organization to which the current infrastructure belongs";
      }
      if (columnArray[i] == "Hierarchical") {
        obj["Column Name"] = "Hierarchical";
        obj["Description"] =
          "A representation of the venue-infrastructure hierarchy.";
      }
      columnData.push(obj);
    }

    await this.createWorkSheetData(
      file,
      `Column Info`,
      columnInfoArr,
      columnData,
      style
    );
  }

  async createLegendSheetForNotificationsList(
    file: any,
    columnArray: string[],
    style: any,
    orgId: Number
  ) {
    var columnInfoArr = ["Column Name", "Description"];
    var columnData = [] as any;

    for (let i = 0; i < columnArray?.length; i++) {
      var obj = {} as any;
      
      if (columnArray[i] == "Type") {
        obj["Column Name"] = "Type";
        obj["Description"] = "The type of the notification (Alarm, Notification, Ticket).";
      }
      if (columnArray[i] == "Id") {
        obj["Column Name"] = "Id";
        obj["Description"] = "The Id of the notification.";
      }
      if (columnArray[i] == "Affects") {
        obj["Column Name"] = "Affects";
        obj["Description"] = "It depicts which entity is affected";
      }
      if (columnArray[i] == "Affected Entity") {
        obj["Column Name"] = "Affected Entity";
        obj["Description"] = "The type of entity that is affected";
      }
      if (columnArray[i] == "Summary") {
        obj["Column Name"] = "Summary";
        obj["Description"] = "The summary of the notifications";
      }
      if (columnArray[i] == "Description") {
        obj["Column Name"] = "Description";
        obj["Description"] = "The description of the notifications";
      }
      if (columnArray[i] == "Venue") {
        obj["Column Name"] = "Venue";
        obj["Description"] = "The venue details related to the affected entity.";
      }
      if (columnArray[i] == "Created") {
        obj["Column Name"] = "Created";
        obj["Description"] = "The timestamp at which the notification is created.";
      }
      if (columnArray[i] == "Severity") {
        obj["Column Name"] = "Severity";
        obj["Description"] = "The severity of the notification (Minor, Major, Critical)";
      }
      columnData.push(obj);
    }

    await this.createWorkSheetData(
      file,
      `Column Info`,
      columnInfoArr,
      columnData,
      style
    );
  }

  async getAlertDesc(params: any) {
    let {alertCode, infraCategory, metaData} = params
    let category = metaData?.category

    switch(alertCode) {
      case('alr_1'):
        return `The ${infraCategory ?? ""} has lost connection to the cloud, possibly due to becoming unresponsive or losing its network connection`
      case('alr_2'):
        return `The CPU usage of the ${infraCategory ?? ""} has exceeded 75%. High CPU usage can cause performance degradation and potentially lead to service interruptions`
      case('alr_3'):
        return `The memory usage of the ${infraCategory ?? ""} has exceeded 75%. High memory usage can cause performance degradation and potentially lead to becoming unresponsive`
      case('alr_4'):
        return `The AP uplink port speed is ${metaData?.port_speed ?? ""} Mbps.  This can cause unexpected performance limitations`
      case('alr_5'):
        return `Due to a configuration change, there are more than 8 networks associated to this AP which is above the supported limit. Networks ${metaData?.network_names?.map((ele:any) => `${ele}`).join(',')} were not configured to this AP`
      case('alr_6'):
        return `One or more clients failed to connect within the past minute due to the AAA server ${metaData.aaa_server ?? ""}:${metaData.aaa_port ?? ""} not responding`
      case('alr_7'):
        return `The average response time of the AAA server ${metaData.aaa_server ?? ""}:${metaData.aaa_port ?? ""} is above 250 ms over the past minute`
      case('alr_8'):
        return `The DNS server ${metaData.ip_address ?? ""} is unreachable`
      case('alr_10'):
        return `A firmware update to ${metaData.scheduled_version ?? ""} is scheduled`
      case('alr_11'):
        return `${metaData.description}`
      case('alr_12'):
        return `The temperature of ${infraCategory ?? ""} has exceeded the throttling threshold.`
      case('alr_13'):
        return `The temperature of ${infraCategory ?? ""} has exceeded the danger threshold.` 
      case('alr_14'):
        return `More than 3 reboots reported by infrastructure.`
      case('alr_15'):
        return `Due to a configuration change, multiple networks with IEEE 802.1X authentication enabled are associated to this AP. IEEE 802.1X settings are applied only from the earliest created network ${metaData?.network_names?.map((ele:any) => `${ele}`)?.join(',')} to this AP`     
      case(`venue_alr_1`):
        return `${metaData?.alerts_infra_count ?? ""} out of ${metaData?.total_infra_count ?? ""} infrastructure has lost connection to the cloud, possibly due to becoming unresponsive or losing its network connection`
      case(`venue_alr_6`):
        return `${metaData?.alerts_infra_count ?? ""} out of ${metaData?.total_infra_count ?? ""} infrastructure have AAA server not responding`
      case('venue_alr_7'):
        return `${metaData?.alerts_infra_count ?? ""} out of ${metaData?.total_infra_count ?? ""} infrastructure have AAA server slow response`
      case('venue_alr_8'):
        return `${metaData?.alerts_infra_count ?? ""} out of ${metaData?.total_infra_count ?? ""} infrastructure have DNS server unreachable`
      case('venue_alr_9'):
        let ssid = metaData?.reported_by[0]?.ssid
        let networkId = metaData?.reported_by[0]?.network_id
        if(category == 1) {
          return `Unknown AP broadcasting SSID ${ssid ?? ""} (${networkId ?? ""}) with BSSID ${metaData?.bssid ?? ""} detected by ${metaData?.reported_by?.map((ele:any) => {return `AP ${ele?.infra_name ?? ""} (${ele?.infra_id ?? ""}), on band ${ele?.band ?? ""} with RSSI ${Math.round(ele?.rssi_avg) ?? ""} dBm`}).join('; ')}`
        } else if (category == 2){
          let offlineAPName = metaData?.reported_by[0]?.offline_infra_name
          let offlineAPId = metaData?.reported_by[0]?.offline_infra_id
          return `AP ${offlineAPName ?? ""} (${offlineAPId ?? ""}) is disconnected from Cloud, still broadcasting SSID ${ssid ?? ""} (${networkId ?? ""}). Detected by ${metaData?.reported_by?.map((ele:any) => {return `AP ${ele?.infra_name ?? ""} (${ele?.infra_id ?? ""}), on band ${ele?.band ?? ""} with RSSI ${Math.round(ele?.rssi_avg) ?? ""} dBm`}).join('; ')}`
        }
      case('venue_alr_14'):
        return `More than 10 reboots reported by infrastructure across venues`  
      default: ""
    }
  }

  // Export Venue List API
  @authenticate({
    strategy: "auth0-jwt",
    options: { scopes: [PERMISSION.VENUE.VIEW], checkForVenue: true },
  })
  @get("/organization/{id}/venues/export", {
    summary: 'Export venue table data for organization',
    description: `Generates and downloads an Excel workbook containing comprehensive venue information with operational metrics, infrastructure summaries, task tracking, and hierarchical relationships for the specified organization.

**Purpose:**
Provides detailed venue inventory and operational analytics for organizational oversight, enabling management teams to monitor venue status, track infrastructure deployment, analyze operational metrics, assess alarm conditions, and maintain venue hierarchy documentation across multiple sites.

**Key Validations:**
- Validates that organization access is authorized
- Validates \`columns\` parameter contains valid column names from allowed set
- Validates \`order\` is either 'DESC' or 'ASC'
- Validates \`orderBy\` matches one of the sortable column names
- Validates \`filter\` is a valid venue filter value
- Validates \`viewType\` is a valid view type
- Validates \`response\` is either 'Flat' or 'Tree'
- Validates \`state\`, \`operations\`, \`firmwareVersion\`, \`country\`, \`orgIds\` are properly formatted

**Required Fields:**
- Path parameter \`id\` (orgId): Organization identifier

**Query Parameters:**
- \`viewType\`: View type for data presentation
- \`timezoneOffset\`: User's timezone offset for timestamp conversion
- \`columns\`: Comma-separated column selection (e.g., Operations, Infrastructure, Tasks, Alarms, State, Created, Proposed, VenueAddress, Firmware, UpTime, PeakTemperature)
- \`filter\`: Filter venues by criteria
- \`order\`: Sort order ('DESC'/'ASC')
- \`orderBy\`: Column name to sort by
- \`search\`: Search filter across venue attributes
- \`response\`: Response format ('Flat'/'Tree', default hierarchy navigation)
- \`rollupInfras\`: Boolean flag to rollup infrastructure data
- \`stateSorting\`: Boolean flag to enable state-based sorting
- \`orgIds\`: Comma-separated organization IDs to filter
- \`country\`: Filter by country location
- \`operations\`: Filter by operational status
- \`state\`: Filter by venue state (Deployment, Design, Disabled, Live)
- \`firmwareVersion\`: Filter by firmware version

**Response:**
- Returns Excel file (\`.xlsx\`) with venue data worksheet and legend sheet
- Includes a 'Column Info' legend sheet explaining each column
- File naming format: \`Venue-List-{response}-{filter}-{orgId}.xlsx\`
- Supports both Flat (list) and Tree (hierarchical) views
- Auto-downloads via HTTP response with appropriate headers

**Auto-populated Fields:**
- \`Entity\`, \`Hierarchical\`, \`Parent\` columns automatically prepended for hierarchical navigation
- Additional metadata columns: VenueType, OrgId, VenueId, Name
- Column transformations: 'Firmware' → 'Release', 'Tasks' → 'Pending Tasks', 'UpTime' → 'Avg Uptime', 'CreatedAt' → 'Created'
- Sub-columns inserted for: Operations (Alarm/Ticket/Firmware), Infrastructure (Online/Total), Pending Tasks (Pending/Total), Alarms (Critical/Major/Minor), PeakTemperature (Peak/Avg/Min Temp)

**Behavior:**
- Fetches up to 5000 venues from internal microservice endpoint
- Removes non-exportable columns: Traffic, Clients, Connectivity
- Creates venue lookup map for parent-child relationships
- Flat view: Direct list of all venues with full details
- Tree view: Hierarchical traversal with indented names showing parent-child relationships
- Formats timestamps, uptimes, operational metrics, and temperature data
- Builds hierarchical paths for venue relationships

**Error Responses:**
- \`404\`: Organization not found or inactive
- \`403\`: Insufficient permissions or unauthorized access
- \`400\`: Invalid parameter format (e.g., invalid filter value, malformed comma-separated values, invalid enum values)
- \`500\`: Internal server error during file generation, data retrieval, or internal API call failure`,
    responses: {}
  })
  @tags("APIs")
  @oas.response.file()
  async exportVenueTableCsv(
    @param(orgIdPathProperty) id: number,
    @param(viewTypeProperty) viewType: string,
    @param(timezoneOffsetProperty) timezoneOffset: string,
    @param(venueColumnProerty) columns: string,
    @param(venueFilterProperty) filter: string,
    @param(venueOrderProperty) order: string,
    @param(venueOrderByProperty) orderBy: string,
    @param(venueSearchProperty) search: string,
    @param(listResponseProperty) response: string,
    //@param(orderVenuesProperty) orderVenues: string,
    @param(rollupInfrasProperty) rollupInfras: boolean,
    @param(stateSortingProperty) stateSorting: boolean,
    @param(orgIdsQueryProperty) orgIds: string,
    @param(locationQueryProperty) country: string,
    @param(operationsQueryProperty) operations: string,
    @param(venuestateQueryProperty) state: string,
    @param(firmwareVersionQueryProperty) firmwareVersion: string,
    @inject(RestBindings.Http.RESPONSE) res: Response
  ): Promise<any | null> {
    try {
      var file = new excel.Workbook();
      const style = file.createStyle({
        alignment: {
          vertical: "top",
          horizontal: "left",
        },
      });

      var colArr = Util.toArray(columns, false);
      const columnsToRemove = ["Traffic", "Clients", "Connectivity"];
      colArr = colArr.filter(
        (column: string) => !columnsToRemove.includes(column)
      );
      const processedColumns = colArr
        .map((column: string) => column.trim())
        .join(",");

      const offset = 0;
      const limit = 5000;

      const queryParams = `?offset=${offset}&limit=${limit}${
        search ? `&search=${search}` : ""
      }${order ? `&order=${order}` : ""}${
        orderBy ? `&orderBy=${orderBy}` : ""
      }${timezoneOffset ? `&timezoneOffset=${timezoneOffset}` : ""}${
        processedColumns
          ? `&columns=${encodeURIComponent(processedColumns)}`
          : ""
      }${filter ? `&filter=${filter}` : ""}${
        response ? `&response=${encodeURIComponent(response.trim())}` : ""
      }${viewType ? `&viewType=${viewType}` : ""}${
        orgIds ? `&orgIds=${orgIds}` : ""
      }${rollupInfras ? `&rollupInfras=${rollupInfras}` : ""}${
        stateSorting !== undefined ? `&stateSorting=${stateSorting}` : ""
      }${country ? `&country=${country}` : ""}${
        operations ? `&operations=${operations}` : ""}${
        firmwareVersion ? `&firmwareVersion=${firmwareVersion}` : ""
      }&exportData=true${state ? `&state=${state}` : ""}`;

      const venueURL =
        `http://localhost:${process.env.PORT}/api/v1/organization/${id}/venues` +
        queryParams;

      let venueRes: any = await this.apiClient.interMicroServiceCallUsingReq({method: "GET", url: venueURL});
      if (venueRes?.error) {
        this.error("Error fetching venues data:", venueRes?.error);        
        throw venueRes?.error;
      }

      const venueList: any = venueRes?.data ? venueRes?.data : [];
      const fileName = `Venue-List-${response}-${filter}-${id}.xlsx`;
      const sheetName = `Venue-List-${response}-${filter}-${id}`;
      var data = [] as any;
      var columnArray = Util.toArray(processedColumns, false);
      columnArray.unshift("Entity", "Hierarchical", "Parent", "VenueType","OrgId","VenueId","Name");

      if (columnArray.includes("Firmware")) {
        const index = columnArray.indexOf("Firmware");
        if (index !== -1) {
          columnArray[index] = "Release";
        }
      }

      if (columnArray.includes("Tasks")) {
        const index = columnArray.indexOf("Tasks");
        if (index !== -1) {
          columnArray[index] = "Pending Tasks";
        }
      }
      if (columnArray.includes("UpTime")) {
        const index = columnArray.indexOf("UpTime");
        if (index !== -1) {
          columnArray[index] = "Avg Uptime";
        }
      }
      if (columnArray.includes("CreatedAt")) {
        const index = columnArray.indexOf("CreatedAt");
        if (index !== -1) {
          columnArray[index] = "Created";
        }
      }

      const insertSubColumns = (baseColumn: string, subColumns: string[]) => {
        const index = columnArray.indexOf(baseColumn);
        if (index !== -1) {
          columnArray.splice(index, 1, ...subColumns);
        }
      };

      insertSubColumns("Operations", [
        "Operations_Alarm",
        "Operations_Ticket",
        "Operations_Firmware",
      ]);
      insertSubColumns("Infrastructure", [
        "Infrastructure_Online",
        "Infrastructure_Total",
      ]);
      insertSubColumns("Pending Tasks", ["Pending_Tasks", "Pending_Total"]);
      insertSubColumns("Alarms", [
        "Alarms_Critical",
        "Alarms_Major",
        "Alarms_Minor",
      ]);
      insertSubColumns("PeakTemperature", ["Peak Temp", "Avg Temp", "Min Temp"]);


      const venueLookup = new Map<number, string>();

      // Populate the venue lookup with venueId and venueName
      venueList.forEach((venue: any) => {
        venueLookup.set(venue.venueId, venue.venueName);
      });

      if (response === "Flat") {
        if (venueList?.length > 0) {
          const {} = await PromisePool.withConcurrency(venueList?.length)
            .for(venueList)
            .process(async (venue: any) => {
              var obj = {} as any;
              const parentName = venue.parentVenueId
                ? venueLookup.get(venue.parentVenueId)
                : "";
              obj["VenueId"] = venue.venueId ?? "";
              obj["Parent"] = venue.OrgTypeId ? "" : parentName;
              obj["Hierarchical"] =
                parentName === ""
                  ? venue.venueName
                  : `${parentName} > ${venue.venueName}`;
              obj["OrgId"] = venue.orgId;
              obj["VenueType"] = venueTypeDefinition[venue.venueType] ?? "";
              if (columnArray.includes("Entity"))
                columnArray = columnArray.filter(
                  (name: string) => name !== "Entity"
                );
              if (columnArray?.includes("State")) {
                if (venue.venueType) {
                  obj["State"] = venue.state
                    ? venueStateDefinitions[venue.state]
                    : "";
                }
                if (venue.orgTypeId) {
                  if (venue.orgTypeId === CONSTANT.LEVEL_TYPE.MSP.ID) {
                    obj["State"] = venue.state
                      ? orgStateDefinitions.MSP[venue.state]
                      : "";
                  } else if (venue.orgTypeId === CONSTANT.LEVEL_TYPE.BUSINESS.ID) {
                    obj["State"] = venue.state
                      ? orgStateDefinitions.Business[venue.state]
                      : "";
                  } else {
                    obj["State"] = venue.state
                      ? orgStateDefinitions.MSP[venue.state]
                      : "";
                  }
                }
              }
              if (columnArray?.includes("Name")) {
                obj["Name"] = venue.orgTypeId ? venue.orgName : venue.venueName;
              }

              if (columnArray?.includes("Organization")) {
                obj["Organization"] = venue.orgTypeId
                  ? ""
                  : venue.orgName ?? "";
              }
              if (columnArray?.includes("Release")) {
                obj["Release"] = venue.firmwareVersion ?? "";
              }
              if (columnArray?.includes("Cost")) {
                obj["Cost"] = venue.cost ?? "";
              }
              if (columnArray?.includes("Proposed")) {
                obj["Proposed"] = venue.quoted ?? "";
              }
              if (columnArray?.includes("Country")) {
                obj["Country"] = venue.country ?? "";
              }
              if (columnArray?.includes("Proposal Count")) {
                obj["Proposal Count"] = venue.proposalCount ?? "";
              }
              if (columnArray?.includes("In-Service")) {
                obj["In-Service"] = venue.inService
                  ? this.getDifferenceFromTimestamp(venue.inService)
                  : "";
              }
              if (columnArray?.includes("Created")) {
                obj["Created"] = venue.createdAt
                  ? this.formatProvisionedDate(venue.createdAt)
                  : "";
              }
              if (columnArray.includes("Operations_Ticket")) {
                obj["Operations_Ticket"] =
                  venue.optTicketCount != null ? venue.optTicketCount : "";
              }
              if (columnArray.includes("Operations_Alarm")) {
                obj["Operations_Alarm"] =
                  venue.optAlarmCount != null ? venue.optAlarmCount : "";
              }
              if (columnArray.includes("Operations_Firmware")) {
                obj["Operations_Firmware"] =
                  venue.optScheduleCount != null ? venue.optScheduleCount : "";
              }

              if (columnArray.includes("Alarms_Critical")) {
                obj["Alarms_Critical"] =
                  venue.criticalAlarm != null ? venue.criticalAlarm : "";
              }
              if (columnArray.includes("Alarms_Major")) {
                obj["Alarms_Major"] =
                  venue.majorAlarm != null ? venue.majorAlarm : "";
              }
              if (columnArray.includes("Alarms_Minor")) {
                obj["Alarms_Minor"] =
                  venue.minorAlarm != null ? venue.minorAlarm : "";
              }
              if (columnArray?.includes("VenueAddress")) {
                obj["VenueAddress"] = venue.venueAddress
                  ? JSON.stringify({
                      addressLine: venue.venueAddress.addressLine || "",
                      latitude: venue.venueAddress.latitude || "",
                      longitude: venue.venueAddress.longitude || "",
                    })
                  : "";
              }
             
              if (columnArray.includes("Infrastructure_Online")) {
                obj["Infrastructure_Online"] =
                  venue.onlineInfras != null ? venue.onlineInfras : "";
              }
              if (columnArray.includes("Infrastructure_Total")) {
                obj["Infrastructure_Total"] =
                  venue.totalInfras != null ? venue.totalInfras : "";
              }
             
              if (columnArray.includes("Pending_Tasks")) {
                obj["Pending_Tasks"] =
                  venue.pendingTasks != null ? venue.pendingTasks : "";
              }
              if (columnArray.includes("Pending_Total")) {
                obj["Pending_Total"] =
                  venue.totalTasks != null ? venue.totalTasks : "";
              }
              if (columnArray.includes("Avg Uptime")) {
                obj["Avg Uptime"] = venue.realInfra === true ? this.formatUptime(venue.uptimeReported ?? 0) : "-";
              }
              data.push(obj);
            });
        }
      }
      //else

      const parentOrgLookup = new Map<number, string>();

      // Populate the org lookup with orgId and orgName
      function populateOrgLookup(org: any) {
        parentOrgLookup.set(org.orgId, org.orgName);
        if (org.children && org.children.length > 0) {
          org.children.forEach((childOrg: any) => {
            populateOrgLookup(childOrg);
          });
        }
      }

      if (response === "Tree") {
        if (venueList?.length > 0) {
          const traverseTree = (
            node: any,
            parentName: string = "",
            hierarchyPath: string = ""
          ) => {
            populateOrgLookup(node);
            const parent: any = node.parentOrgId
              ? parentOrgLookup.get(node.parentOrgId)
              : "";
            const currentNodeName = node.orgName || node.venueName;
            const currentHierarchyPath = hierarchyPath
              ? `${hierarchyPath} > ${currentNodeName}`
              : currentNodeName;
            let obj: any = {
              VenueId: node.venueId ?? "",
              Parent: node.orgTypeId ? parent : parentName,
    
              Hierarchical: currentHierarchyPath,
              OrgId: node.orgId ?? "",
              VenueType: venueTypeDefinition[node.venueType] ?? "",
              Name: node.orgTypeId ? node.orgName : node.venueName || "",
            };

            // Add other columns based on columnArray
            if (columnArray?.includes("Entity")) {
              obj["Entity"] = node.orgTypeId ? "Organization" : "Venue";
            }

            if (columnArray?.includes("State")) {
              if (node.venueType) {
                obj["State"] = node.state
                  ? venueStateDefinitions[node.state]
                  : "";
              }
              if (node.orgTypeId) {
                if (node.orgTypeId === CONSTANT.LEVEL_TYPE.MSP.ID) {
                  obj["State"] = node.state
                    ? orgStateDefinitions.MSP[node.state]
                    : "";
                } else if (node.orgTypeId === CONSTANT.LEVEL_TYPE.BUSINESS.ID) {
                  obj["State"] = node.state
                    ? orgStateDefinitions.Business[node.state]
                    : "";
                } else {
                  obj["State"] = node.state
                    ? orgStateDefinitions.MSP[node.state]
                    : "";
                }
              }
            }
            if (columnArray.includes("Organization"))
              columnArray = columnArray.filter(
                (name: string) => name !== "Organization"
              );
            if (columnArray?.includes("Country"))
              obj["Country"] = node.country ?? "";
            if (columnArray.includes("Release")) {
              obj["Release"] = node.firmwareVersion ?? "";
            }
            if (columnArray.includes("Cost")) obj["Cost"] = node.cost ?? "";
            if (columnArray.includes("Proposed"))
              obj["Proposed"] = node.quoted ?? "";
            if (columnArray.includes("Proposal Count"))
              obj["Proposal Count"] = node.proposalCount ?? "";
            if (columnArray.includes("In-Service"))
              obj["In-Service"] = node.inService
                ? this.getDifferenceFromTimestamp(node.inService)
                : "";
            if (columnArray.includes("Created"))
              obj["Created"] = node.createdAt
                ? this.formatProvisionedDate(node.createdAt)
                : "";    
            if (columnArray?.includes("VenueAddress")) {
              obj["VenueAddress"] = node.venueAddress
                ? JSON.stringify({
                    addressLine: node.venueAddress.addressLine || "",
                    latitude: node.venueAddress.latitude || "",
                    longitude: node.venueAddress.longitude || "",
                  })
                : "";
            }   
            if (columnArray.includes("Operations_Ticket")) {
              obj["Operations_Ticket"] =
                node.optTicketCount != null ? node.optTicketCount : "";
            }
            if (columnArray.includes("Operations_Alarm")) {
              obj["Operations_Alarm"] =
                node.optAlarmCount != null ? node.optAlarmCount : "";
            }
            if (columnArray.includes("Operations_Firmware")) {
              obj["Operations_Firmware"] =
                node.optScheduleCount != null ? node.optScheduleCount : "";
            }

            if (columnArray.includes("Alarms_Critical")) {
              obj["Alarms_Critical"] =
                node.criticalAlarm != null ? node.criticalAlarm : "";
            }
            if (columnArray.includes("Alarms_Major")) {
              obj["Alarms_Major"] =
                node.majorAlarm != null ? node.majorAlarm : "";
            }
            if (columnArray.includes("Alarms_Minor")) {
              obj["Alarms_Minor"] =
                node.minorAlarm != null ? node.minorAlarm : "";
            }

            if (columnArray.includes("Infrastructure_Online")) {
              obj["Infrastructure_Online"] =
                node.onlineInfras != null ? node.onlineInfras : "";
            }
            if (columnArray.includes("Infrastructure_Total")) {
              obj["Infrastructure_Total"] =
                node.totalInfras != null ? node.totalInfras : "";
            }
           
            if (columnArray.includes("Pending_Tasks")) {
              obj["Pending_Tasks"] =
                node.pendingTasks != null ? node.pendingTasks : "";
            }
            if (columnArray.includes("Pending_Total")) {
              obj["Pending_Total"] =
                node.totalTasks != null ? node.totalTasks : "";
            }
            if (columnArray.includes("MaxUptime")) {
              obj["MaxUptime"] =
                node.max_uptime != null ? node.max_uptime : "";
            }
            if (columnArray.includes("Peak Temp")) {
              obj["Peak Temp"] =
              node?.peak_temperature?.peak_temperature ?? ""
            }
            if (columnArray.includes("Avg Temp")) {
              obj["Avg Temp"] =
              node?.peak_temperature?.avg_temperature ?? ""
            }
            if (columnArray.includes("Min Temp")) {
              obj["Min Temp"] =
              node?.peak_temperature?.min_temperature ?? ""
            }

            data.push(obj);

            if (node.children && node.children.length > 0) {
              node.children.forEach((child: any) =>
                traverseTree(
                  child,
                  node.venueName || node.orgName,
                  currentHierarchyPath
                )
              );
            }
          };

          venueList.forEach((node: any) => traverseTree(node));
        }
      }

      await this.createWorkSheetData(file, sheetName, columnArray, data, style);
      await this.createLegendSheetForVenueList(file, columnArray, style, id);
      file.write(fileName, (err: any, done: any) => {
        if (err) {
          this.error(
            `exportVenuesCsv: orgID: ${id} ${
              err.statusCode || err.status || 500
            } Error: ${JSON.stringify(err)}`
          );
        } else {
          const file = this.validateFileName(fileName);

          res.contentType(
            "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
          );
          res.setHeader(
            "Content-disposition",
            "attachment;filename=" + fileName
          );
          res.setHeader("Access-Control-Expose-Headers", "Content-Disposition");
          res.download(file, fileName);
          setTimeout(
            () =>
              fs.unlink(file, (err: any) => {
                if (err) {
                  console.log(err);
                } else {
                  console.log("File deleted successfully");
                }
              }),
            30000
          );
        }
      });

      return res;
    } catch (error: any) {
      this.error(`exportVenuesCsv: Error: `,error);
      Util.throwInternalError(error);
    }
  }

  // revamp infra list export
  @authenticate({
    strategy: "auth0-jwt",
    options: { scopes: [PERMISSION.INFRA.VIEW], checkForVenue: true },
  })
  @get("/organization/{id}/infrastructure/export", {
    summary: 'Export infrastructure table data for organization',
    description: `Generates and downloads an Excel workbook containing comprehensive infrastructure device information with status, configuration, network details, radio settings, tasks, speedtest results, and hierarchical relationships for the specified organization.

**Purpose:**
Enables complete infrastructure inventory management and operational tracking across the organization, allowing IT teams to audit device deployments, monitor configuration status, track task completion, analyze network performance, assess radio settings, and maintain hierarchical infrastructure documentation for capacity planning and troubleshooting.

**Key Validations:**
- Validates that organization access is authorized
- Validates \`columns\` parameter contains valid column names from allowed set
- Validates \`order\` is either 'DESC' or 'ASC'
- Validates \`orderBy\` matches one of the sortable column names
- Validates \`filter\` is a valid infrastructure quick filter value
- Validates \`viewType\` is a valid view type
- Validates \`response\` is either 'Flat' or 'Tree'
- Validates \`infraCategory\`, \`infraType\`, \`status\`, \`operations\`, \`tasks\`, \`firmwareVersion\`, \`firmwareVersionType\`, \`firmwareStatus\`, \`orgIds\`, \`venueIds\`, \`infraIds\` are properly formatted

**Required Fields:**
- Path parameter \`orgId\`: Organization identifier

**Query Parameters:**
- \`response\`: Response format ('Flat'/'Tree' for hierarchical view)
- \`viewType\`: View type for data presentation
- \`timezoneOffset\`: User's timezone offset for timestamp conversion
- \`columns\`: Comma-separated column selection (e.g., Status, CreatedAt, Organization-Venue, Tasks, Room, Location, MAC Address, Private IP, Public IP, AP Profile, Switch Profile, RF Profile, Radio 2G/5G/6G, Traffic, Clients, UpTime, Firmware, Operations, Serial Number, Asset Tag, Temperature, Speedtest, Connected To, Speed)
- \`filter\`: Quick filter for infrastructure status
- \`order\`: Sort order ('DESC'/'ASC')
- \`orderBy\`: Column name to sort by
- \`search\`: Search filter across infrastructure attributes
- \`orgIds\`: Comma-separated organization IDs to filter
- \`venueIds\`: Comma-separated venue IDs to filter
- \`infraIds\`: Comma-separated infrastructure IDs to filter
- \`firmwareVersion\`: Filter by firmware version
- \`firmwareVersionType\`: Filter by firmware version type
- \`firmwareStatus\`: Filter by firmware status
- \`infraCategory\`: Filter by infrastructure category (Access Point/Switch)
- \`status\`: Filter by infrastructure status (Online/Offline/Pending/3rd Party)
- \`infraType\`: Filter by infrastructure type
- \`operations\`: Filter by operational status
- \`tasks\`: Filter by task completion status
- \`orderInfras\`: Custom infrastructure ordering
- \`forAssociation\`: Boolean flag for association filtering
- \`searchWithVWHInfra\`: Boolean flag to include virtual warehouse infrastructure

**Response:**
- Returns Excel file (\`.xlsx\`) with infrastructure data worksheet and legend sheet
- Includes a 'Column Info' legend sheet with detailed InfraType mappings
- File naming format: \`Infra-List-{response}-{filter}-{orgId}.xlsx\`
- Supports both Flat (list) and Tree (hierarchical org/venue/infra) views
- Auto-downloads via HTTP response with appropriate headers

**Auto-populated Fields:**
- Flat view: Prepends Status, then Name; adds Type, InfraCategory, InfraType, VenueType, OrgType, OrgId, VenueId, InfraItemId
- Tree view: Prepends Entity, Hierarchical, Parent, Name; adds Type, InfraCategory, InfraType, VenueType, OrgType, OrgId, VenueId, InfraItemId
- Column transformations: 'Firmware' → 'Release', 'CreatedAt' → 'Created'
- Organization-Venue split into separate Organization and Venue columns
- Profile ID columns added: ApProfileId, SwitchProfileId, RfProfileId
- Sub-columns inserted for: Operations (Alarm/Ticket/Firmware), Tasks (Initialized/Photos/Installed/Validated), Speedtest (Ping/Uplink/Downlink)
- Column ordering differs between Flat and Tree views

**Behavior:**
- Fetches up to 5000 infrastructure devices from internal microservice endpoint
- Removes non-exportable columns: Traffic, Clients, Connectivity
- Default column ordering varies by viewType (Flat vs Tree)
- Flat view: Direct list with complete device details including organization-venue context
- Tree view: Hierarchical traversal through organizations → venues → infrastructure with indented names
- Formats timestamps, uptimes, provisioned dates, temperatures, speedtest results, radio details
- Handles connected device relationships (uplink switch connectivity)
- Builds hierarchical paths showing org/venue/infra relationships
- Formats network speed (Mbps/Gbps)

**Error Responses:**
- \`404\`: Organization not found or inactive
- \`403\`: Insufficient permissions or unauthorized access
- \`400\`: Invalid parameter format (e.g., invalid filter value, malformed comma-separated values, invalid enum values)
- \`500\`: Internal server error during file generation, data retrieval, or internal API call failure`,
    responses: {}
  })
  @tags("APIs")
  @oas.response.file()
  async exportInfraTableCsv(
    @param(orgIdPathProperty) orgId: number,
    @param(listResponseProperty) response: string,
    @param(viewTypeProperty) viewType: string,
    @param(timezoneOffsetProperty) timezoneOffset: string,
    @param(infraColumnProperty) columns: string,
    @param(infraQuickFilterProperty) filter: string,
    @param(orderProperty) order: string,
    @param(orderByInfraProperty) orderBy: string,
    @param(searchInfraProperty) search: string,
    @param(orgIdsQueryProperty) orgIds: string,
    @param(venueIdsQueryProperty) venueIds: string,
    @param(infraIdsQueryProperty) infraIds: string,
    @param(firmwareVersionQueryProperty) firmwareVersion: string,
    @param(firmwareVersionTypeProperty) firmwareVersionType: string,
    @param(firmwareStatusQueryProperty) firmwareStatus: string,
    @param(infraCategoryPathProperty) infraCategory: string,
    @param(infraStatusQueryProperty) status: string,
    @param(infraTypeQueryProperty) infraType: string,
    //@param(macAddressQueryProperty) macAddress: string,
    @param(operationsQueryProperty) operations: string,
    @param(tasksQueryProperty) tasks: string,
    @param(orderInfrasProperty) orderInfras: string,
    @param(forAssociationQueryProperty) forAssociation: boolean,
    @inject(RestBindings.Http.RESPONSE) res: Response,
    @param(searchWithVWHInfraProperty) searchWithVWHInfra: boolean
  ): Promise<any | null> {
    try {
      var file = new excel.Workbook();
      const style = file.createStyle({
        alignment: {
          vertical: "top",
          horizontal: "left",
        },
      });

      const defaultTreeViewOrder = [
        "Status",
        "CreatedAt",
        "Tasks",
        "Room",
        "Location",
        "MAC Address",
        "Private IP",
        "Public IP",
        "AP Profile",
        "Switch Profile",
        "RF Profile",
        "Radio 2G",
        "Radio 5G",
        "Radio 6G",
        "Traffic",
        "Clients",
        "UpTime",
        "Firmware",
        "Operations",
        "Serial Number",
        "Asset Tag",
        "Temperature",
        "Speedtest",
        "Connected To",
        "Speed",
        "Organization-Venue"
        
      ];

      const defaultFlatViewOrder = [
        "Status",
        "CreatedAt",
        "Organization-Venue",
        "Tasks",
        "Room",
        "Location",
        "MAC Address",
        "Private IP",
        "Public IP",
        "AP Profile",
        "Switch Profile",
        "RF Profile",
        "Radio 2G",
        "Radio 5G",
        "Radio 6G",
        "Traffic",
        "Clients",
        "UpTime",
        "Firmware",
        "Operations",
        "Serial Number",
        "Asset Tag",
        "Temperature",
        "Speedtest",
        "Connected To",
        "Speed"
      ];
      var colArr = Util.toArray(columns, false);
      const columnsToRemove = ["Traffic", "Clients", "Connectivity"];
      colArr = colArr.filter(
        (column: string) => !columnsToRemove.includes(column)
      );

      let finalColumnOrder: string[] = [];

      if (viewType === "Flat") {
        // For Flat View, we use the defaultFlatViewOrder
        finalColumnOrder = defaultFlatViewOrder.filter((col) =>
          colArr.includes(col)
        );
      } else {
        // For Tree View, we use the defaultTreeViewOrder
        finalColumnOrder = defaultTreeViewOrder.filter((col) =>
          colArr.includes(col)
        );
      }

      const processedColumns = finalColumnOrder.join(", ");


      const offset = 0;
      const limit = 5000;

      const queryParams = `?offset=${offset}&limit=${limit}${
        search ? `&search=${search}` : ""
      }&order=${order}&orderBy=${orderBy}${
        timezoneOffset ? `&timezoneOffset=${timezoneOffset}` : ""
      }${processedColumns ? `&columns=${processedColumns}` : ""}${
        filter ? `&filter=${filter}` : ""
      }${response ? `&response=${response}` : ""}${
        viewType ? `&viewType=${viewType}` : ""
      }${orderInfras ? `&orderInfras=${orderInfras}` : ""}${
        orgIds ? `&orgIds=${orgIds}` : ""
      }${venueIds ? `&venueIds=${venueIds}` : ""}${
        infraCategory ? `&infraCategory=${infraCategory}` : ""
      }${operations ? `&operations=${operations}` : ""}${
        firmwareVersion ? `&firmwareVersion=${firmwareVersion}` : ""
      }${ firmwareVersionType ? `&firmwareVersionType=${firmwareVersionType}` : ""
      }${ firmwareStatus ? `&firmwareStatus=${firmwareStatus}` : ""
      }${infraType ? `&infraType=${infraType}` : ""}${
        tasks ? `&tasks=${tasks}` : ""
      }${forAssociation ? `&forAssociation=${forAssociation}` : ""}${
        infraIds ? `&infraIds=${infraIds}` : ""
      }&exportData=true${status ? `&status=${status}` : ""}${searchWithVWHInfra ? `&searchWithVWHInfra=${searchWithVWHInfra}` : ""}`;

      const infraURL =
        `http://localhost:${process.env.PORT}/api/v1/organization/${orgId}/infrastructure` +
        queryParams;

      let infraRes = await this.apiClient.interMicroServiceCallUsingReq({method: "GET", url: infraURL});
      if (infraRes?.error) {
        this.error("Error fetching infrastructure data:", infraRes?.error);
        throw infraRes?.error;
      }
      
      let includeOrgVenue = false;
      const infraList = infraRes?.data
      const fileName = `Infra-List-${response}-${filter}-${orgId}.xlsx`;
      const sheetName = `Infra-List-${response}-${filter}-${orgId}`;
      var data = [] as any;
      var columnArray = Util.toArray(processedColumns, false);
      if (response === "Flat") {
        // remove Organization Venue from its original position
        if (columnArray.includes("Organization-Venue")){
          columnArray = columnArray.filter(
            (name: string) => name !== "Organization-Venue"
          );
        const indexAfterStatus = columnArray.indexOf("Status");
        if (indexAfterStatus !== -1) {
          columnArray.splice(indexAfterStatus + 1, 0, "Organization-Venue");
        }
      }
        columnArray.splice(1, 0, "Name");
    }
      if (columnArray.includes("Organization-Venue")) {
        let index = columnArray.indexOf("Organization-Venue");
        includeOrgVenue = true;

        if (index !== -1) {
          columnArray.splice(index, 1, "Organization", "Venue");
        }
      }
      if (columnArray.includes("AP Profile")) {
        columnArray.push("ApProfileId");
      }
      if (columnArray?.includes("Switch Profile")) {
        columnArray.push("SwitchProfileId");
      }
      if (columnArray?.includes("RF Profile")) {
        columnArray.push("RfProfileId");
      }

      if (columnArray.includes("Firmware")) {
        const index = columnArray.indexOf("Firmware");
        if (index !== -1) {
          columnArray[index] = "Release";
        }
      }
      if (columnArray.includes("CreatedAt")) {
        const index = columnArray.indexOf("CreatedAt");
        if (index !== -1) {
          columnArray[index] = "Created";
        }
      }

      // Insert sub-columns for Operations and Tasks at the appropriate positions
      const insertSubColumns = (baseColumn: string, subColumns: string[]) => {
        const index = columnArray.indexOf(baseColumn);
        if (index !== -1) {
          columnArray.splice(index, 1, ...subColumns);
        }
      };

      insertSubColumns("Operations", [
        "Operations_Alarm",
        "Operations_Ticket",
        "Operations_Firmware",
      ]);
      insertSubColumns("Tasks", [
        "Tasks_Initialized",
        "Tasks_Photos",
        "Tasks_Installed",
        "Tasks_Validated",
      ]);
      insertSubColumns("Speedtest", [
        "Speedtest_Ping",
        "Speedtest_Uplink",
        "Speedtest_Downlink",
      ]);


      if (response === "Flat") {

        const org = await this.organizationRepository.findOne({
          where: {
            orgId: orgId,
            isActive: true,
          },
          fields: ["orgTypeId"],
        });

        // Build type + id fields depending on orgTypeId
        let typeFields: string[] = [];
        let idFields: string[] = [];
      
        if (org?.orgTypeId != 3) {
          includeOrgVenue = columnArray.includes("Organization-Venue"); // Only include if "Organization-Venue" exists
          typeFields = ["Type", "InfraCategory","InfraType"];
          idFields = ["VenueId", "OrgId", "InfraItemId"];
          if (includeOrgVenue) {
            typeFields.push("OrgType", "VenueType");
          }
        } else {
          typeFields = ["VenueType", "Type", "InfraCategory","InfraType"];
          idFields = ["VenueId", "OrgId", "InfraItemId"]; // VenueType still included
        }
      
        if (!columnArray.includes("Name")) {
          columnArray.push("Name");
        }
        // Insert before "Name"
        const nameIndex = columnArray.indexOf("Name");
        if (nameIndex !== -1) {
          columnArray.splice(nameIndex, 0, ...typeFields, ...idFields,);
        }

        if (infraList?.length > 0) {
          const {} = await PromisePool.withConcurrency(infraList?.length)
            .for(infraList)
            .process(async (venue: any) => {
              var obj = {} as any;
              obj["Name"] = venue.infraName ?? "";
             
              if (columnArray?.includes("Created")) {
                obj["Created"] = venue.createdAt
                  ? this.formatProvisionedDate(venue.createdAt)
                  : "";
              }
              if (columnArray.includes("Operations_Ticket")) {
                obj["Operations_Ticket"] =
                  venue.optTicketCount != null ? venue.optTicketCount : "";
              }
              if (columnArray.includes("Operations_Alarm")) {
                obj["Operations_Alarm"] =
                  venue.optAlarmCount != null ? venue.optAlarmCount : "";
              }
              if (columnArray.includes("Operations_Firmware")) {
                obj["Operations_Firmware"] =
                  venue.optScheduleCount != null ? venue.optScheduleCount : "";
              }

              // Separate Tasks columns
              if (columnArray.includes("Tasks_Initialized")) {
                obj["Tasks_Initialized"] = venue.hasOwnProperty("initialized")
                  ? venue.initialized != null
                    ? `${venue.initialized}`
                    : ""
                  : "";
              }
              if (columnArray.includes("Tasks_Photos")) {
                obj["Tasks_Photos"] = venue.hasOwnProperty("photos")
                  ? venue.photos != null
                    ? `${venue.photos}`
                    : ""
                  : "";
              }
              if (columnArray.includes("Tasks_Installed")) {
                obj["Tasks_Installed"] = venue.hasOwnProperty("installed")
                  ? venue.installed != null
                    ? `${venue.installed}`
                    : ""
                  : "";
              }
              if (columnArray.includes("Tasks_Validated")) {
                obj["Tasks_Validated"] = venue.hasOwnProperty("validated")
                  ? venue.validated != null
                    ? `${venue.validated}`
                    : ""
                  : "";
              }

              if (columnArray.includes("Speedtest_Ping")) {
                obj["Speedtest_Ping"] =
                  venue.speedTestResult != null
                    ? venue.speedTestResult.ping
                    : "";
              }
              if (columnArray.includes("Speedtest_Uplink")) {
                obj["Speedtest_Uplink"] =
                  venue.speedTestResult != null
                    ? venue.speedTestResult.uplink
                    : "";
              }
              if (columnArray.includes("Speedtest_Downlink")) {
                obj["Speedtest_Downlink"] =
                  venue.speedTestResult != null
                    ? venue.speedTestResult.downlink
                    : "";
              }
              if (columnArray.includes("Entity"))
                columnArray = columnArray.filter(
                  (name: string) => name !== "Entity"
                );
              obj["InfraItemId"] = venue.infraItemId ?? "";
              obj["InfraCategory"] = infraCategoryDefinition[venue.infraCategory] ?? "";
              obj["Type"] = venue.type ?? "";
              obj["InfraType"] = venue.model ?? "";
              obj["VenueId"] = venue.venueId ?? "";
              obj["OrgId"] = venue.orgId ?? "";
              if (includeOrgVenue) {
                obj["OrgType"] = orgTypeDefinition[venue.orgTypeId] ?? "";
                obj["VenueType"] = venueTypeDefinition[venue.venueType] ?? "";
              }

              if (columnArray?.includes("Release")) {
                obj["Release"] = venue.firmwareVersion ?? "";
              }
              if (columnArray?.includes("Status")) {
                obj["Status"] =
                  venue.status == "demo"
                    ? "3rd Party"
                    : venue.status == "disconnected"
                    ? "Offline"
                    : venue.status == "connected"
                    ? "Online"
                    : venue.status == "pending"
                    ? "Pending"
                    : venue.status != null
                    ? venue.status
                    : "";
              }
             

              if (columnArray?.includes("MAC Address")) {
                obj["MAC Address"] = venue.macAddress ?? "";
              }
              if (columnArray?.includes("UpTime")){
                
                if (venue.enabled) {
                  if (venue.status === "demo" && venue.uptimeReported !== undefined) {
                      obj["UpTime"] = "";
                  } else if (venue.status === "disconnected") {
                      obj["UpTime"] = venue.uptimeReported ? "-" : "";;
                  } else if (venue.status === "connected") {
                      obj["UpTime"] = venue.uptimeReported ? this.formatUptime(venue.uptimeReported) : "";
                  }
              }else{
                obj["UpTime"] = "";
              }
            }
              if (columnArray?.includes("Room")) {
                obj["Room"] = venue.room ?? "";
              }
              if (columnArray?.includes("Location")) {
                obj["Location"] = venue.location ?? "";
              }

              if (columnArray?.includes("Private IP")) {
                obj["Private IP"] = venue.privateIP ?? "";
              }
              if (columnArray?.includes("Public IP")) {
                obj["Public IP"] = venue.publicIP ?? "";
              }
              if (columnArray?.includes("AP Profile")) {
                obj["AP Profile"] = venue.apProfile ?? "";
              }
              if (columnArray?.includes("ApProfileId")) {
                obj["ApProfileId"] = venue.apProfileId ?? "";
              }
              if (columnArray?.includes("Switch Profile")) {
                obj["Switch Profile"] = venue.switchProfile ?? "";
              }
              if (columnArray?.includes("SwitchProfileId")) {
                obj["SwitchProfileId"] = venue.switchProfileId ?? "";
              }
              if (columnArray?.includes("RF Profile")) {
                obj["RF Profile"] = venue.rfProfile ?? "";
              }
              if (columnArray?.includes("RfProfileId")) {
                obj["RfProfileId"] = venue.rfProfileId ?? "";
              }
              if (columnArray?.includes("Radio 2G")) {
                let val2G = null;
                if (venue.radio2G.supported == true) {
                  if (venue.radio2G.active == false) {
                    val2G = "Disabled";
                  } else if (venue.radio2G.active == true) {
                    val2G = `${
                      venue.radio2G.channel != null
                        ? `Ch ${venue.radio2G.channel}`
                        : ""
                    }${
                      venue.radio2G.channel_width != null
                        ? `, ${venue.radio2G.channel_width} MHz`
                        : ""
                    }${
                      venue.radio2G.tx_power != null
                        ? `, ${venue.radio2G.tx_power} dBm TX`
                        : ""
                    }`;
                  }
                }
                obj["Radio 2G"] = val2G === null || val2G === "" ? "" : val2G;
              }
              if (columnArray?.includes("Radio 5G")) {
                let val5G = null;
                if (venue.radio5G.supported == true) {
                  if (venue.radio5G.active == false) {
                    val5G = "Disabled";
                  } else if (venue.radio5G.active == true) {
                    val5G = `${
                      venue.radio5G.channel != null
                        ? `Ch ${venue.radio5G.channel}`
                        : ""
                    }${
                      venue.radio5G.channel_width != null
                        ? `, ${venue.radio5G.channel_width} MHz`
                        : ""
                    }${
                      venue.radio5G.tx_power != null
                        ? `, ${venue.radio5G.tx_power} dBm TX`
                        : ""
                    }`;
                  }
                }
                obj["Radio 5G"] = val5G === null || val5G === "" ? "" : val5G;
              }
              if (columnArray?.includes("Radio 6G")) {
                let val6G = null;
                if (venue.radio6G.supported == true) {
                  if (venue.radio6G.active == false) {
                    val6G = "Disabled";
                  } else if (venue.radio6G.active == true) {
                    val6G = `${
                      venue.radio6G.channel != null
                        ? `Ch ${venue.radio6G.channel}`
                        : ""
                    }${
                      venue.radio6G.channel_width != null
                        ? `, ${venue.radio6G.channel_width} MHz`
                        : ""
                    }${
                      venue.radio6G.tx_power != null
                        ? `, ${venue.radio6G.tx_power} dBm TX`
                        : ""
                    }`;
                  }
                }
                obj["Radio 6G"] = val6G === null || val6G === "" ? "" : val6G;
              }
              if (columnArray?.includes("Organization")) {
                obj["Organization"] = venue.orgName ?? "";
              }
              if (columnArray?.includes("Venue")) {
                obj["Venue"] = venue.venueName ?? "";
              }
              if (columnArray?.includes("Serial Number")) {
                obj["Serial Number"] = venue.serialNumber ?? "";
              }
              if (columnArray?.includes("Asset Tag")) {
                obj["Asset Tag"] = venue.assetTag ?? "";
              }
              if (columnArray?.includes("Temperature")) {
                obj["Temperature"] = venue?.temperatureData?.temperature ?? "";
              }
              if (columnArray?.includes("Connected To")) {
                const c = venue?.connectedTo;
              
                // Extract port number and increment
                let portValue = "";
                if (c?.port) {
                  const match = c.port.match(/\d+/); // extract number
                  if (match) {
                    portValue = `Port ${parseInt(match[0], 10) + 1}`;
                  }
                }
              
                const objData = {
                  infraName: c?.infra_name,
                  model: c?.model,
                  type: c?.type,
                  status: c?.status,
                  infraCategory: c?.infra_category,
                  port: portValue || undefined,
                };
              
                const filtered = Object.fromEntries(
                  Object.entries(objData).filter(([_, v]) => v)
                );
              
                obj["Connected To"] = Object.keys(filtered).length
                  ? JSON.stringify(filtered)
                  : "";
              }
              if (columnArray.includes("Speed")) {
                const rawSpeed = venue.speed != null ? venue.speed : null;
                obj["Speed"] = this.formatSpeed(rawSpeed);
            }
              if (columnArray.includes("Parent"))
                columnArray = columnArray.filter(
                  (name: string) => name !== "Parent"
                );
              if (columnArray.includes("Hierarchical"))
                columnArray = columnArray.filter(
                  (name: string) => name !== "Hierarchical"
                );
              data.push(obj);
            });
        }
      }
      //else

      const parentOrgLookup = new Map<number, string>();

      // Populate the org lookup with orgId and orgName
      function populateOrgLookup(org: any) {
        parentOrgLookup.set(org.orgId, org.orgName);
        if (org.children && org.children.length > 0) {
          org.children.forEach((childOrg: any) => {
            populateOrgLookup(childOrg);
          });
        }
      }

      if (response === "Tree") {
        const org = await this.organizationRepository.findOne({
          where: {
            orgId: orgId,
            isActive: true,
          },
          fields: ["orgTypeId"],
        });
        columnArray.unshift("Entity", "Hierarchical", "Parent", "Name");

        // Build type + id fields depending on orgTypeId
        let typeFields: string[] = [];
        let idFields: string[] = [];
      
        if (org?.orgTypeId != 3) {
          includeOrgVenue = true;
          typeFields = ["Type", "OrgType", "VenueType", "InfraType","InfraCategory"];
          idFields = ["VenueId", "OrgId", "InfraItemId"];
        } else {
          typeFields = ["VenueType", "Type", "InfraType","InfraCategory"];
          idFields = ["VenueId", "OrgId", "InfraItemId"]; // VenueType still included
        }
      
        // Insert before "Name"
        const nameIndex = columnArray.indexOf("Name");
        if (nameIndex !== -1) {
          columnArray.splice(nameIndex, 0, ...typeFields, ...idFields,);
        }
        if (infraList?.length > 0) {
          const traverseTree = (
            node: any,
            parentName: string = "",
            hierarchyPath: string = ""
          ) => {
            populateOrgLookup(node);
            const parent: any = node.parentOrgId
              ? parentOrgLookup.get(node.parentOrgId)
              : "";
            var obj = {} as any;
            obj["Name"] = node.orgTypeId
              ? node.orgName
              : node.venueType
              ? node.venueName
              : node.infraTypeId
              ? node.infraName
              : "";

            obj["InfraItemId"] = node.infraItemId ?? "";
            obj["InfraCategory"] = infraCategoryDefinition[node.infraCategory] ?? "";
            obj["Type"] = node.type ?? "";
            obj["InfraType"] = node.model ?? "";
            obj["VenueId"] = node.venueId ?? "";
            obj["OrgId"] = node.orgId ?? "";

            if (includeOrgVenue) {
              obj["OrgType"] = orgTypeDefinition[node.orgTypeId] ?? "";
            }
            obj["VenueType"] = venueTypeDefinition[node.venueType] ?? "";
            obj["Entity"] = node.orgTypeId
              ? "Organization"
              : node.venueType
              ? "Venue"
              : "Infrastructure";


              if (columnArray?.includes("Created")) {
                obj["Created"] = node.createdAt
                  ? this.formatProvisionedDate(node.createdAt)
                  : "";
              }  
            if (columnArray.includes("Operations_Ticket")) {
              obj["Operations_Ticket"] =
                node.optTicketCount != null ? node.optTicketCount : "";
            }
            if (columnArray.includes("Operations_Alarm")) {
              obj["Operations_Alarm"] =
                node.optAlarmCount != null ? node.optAlarmCount : "";
            }
            if (columnArray.includes("Operations_Firmware")) {
              obj["Operations_Firmware"] =
                node.optScheduleCount != null ? node.optScheduleCount : "";
            }

            // Separate Tasks columns
            if (columnArray.includes("Tasks_Initialized")) {
              obj["Tasks_Initialized"] = node.hasOwnProperty("initialized")
                ? node.initialized != null
                  ? `${node.initialized}`
                  : ""
                : "";
            }
            if (columnArray.includes("Tasks_Photos")) {
              obj["Tasks_Photos"] = node.hasOwnProperty("photos")
                ? node.photos != null
                  ? `${node.photos}`
                  : ""
                : "";
            }
            if (columnArray.includes("Tasks_Installed")) {
              obj["Tasks_Installed"] = node.hasOwnProperty("installed")
                ? node.installed != null
                  ? `${node.installed}`
                  : ""
                : "";
            }
            if (columnArray.includes("Tasks_Validated")) {
              obj["Tasks_Validated"] = node.hasOwnProperty("validated")
                ? node.validated != null
                  ? `${node.validated}`
                  : ""
                : "";
            }

            if (columnArray.includes("Speedtest_Ping")) {
              obj["Speedtest_Ping"] =
                node.speedTestResult != null ? node.speedTestResult.ping : "";
            }
            if (columnArray.includes("Speedtest_Uplink")) {
              obj["Speedtest_Uplink"] =
                node.speedTestResult != null ? node.speedTestResult.uplink : "";
            }
            if (columnArray.includes("Speedtest_Downlink")) {
              obj["Speedtest_Downlink"] =
                node.speedTestResult != null
                  ? node.speedTestResult.downlink
                  : "";
            }


            if (columnArray?.includes("Release")) {
              obj["Release"] = node.firmwareVersion ?? "";
            }
            if (columnArray?.includes("Status")) {
              obj["Status"] =
                node.status == "demo"
                  ? "3rd Party"
                  : node.status == "disconnected"
                  ? "Offline"
                  : node.status == "connected"
                  ? "Online"
                  : node.status == "pending"
                  ? "Pending"
                  : node.status != null
                  ? node.status
                  : "";
            }

            if (columnArray?.includes("MAC Address")) {
              obj["MAC Address"] = node.macAddress ?? "";
            }
            if (columnArray?.includes("UpTime")){
              if (node.enabled) {
                if (node.status === "demo" && node.uptimeReported !== undefined) {
                    obj["UpTime"] = "";
                } else if (node.status === "disconnected") {
                    obj["UpTime"] = node.uptimeReported ? "-" : "";;
                } else if (node.status === "connected") {
                    obj["UpTime"] = node.uptimeReported ? this.formatUptime(node.uptimeReported) : "";
                }
            }else{
              obj["UpTime"] = ""
            }
          }
             
            if (columnArray?.includes("Room")) {
              obj["Room"] = node.room ?? "";
            }
            if (columnArray?.includes("Location")) {
              obj["Location"] = node.location ?? "";
            }

            if (columnArray?.includes("Private IP")) {
              obj["Private IP"] = node.privateIP ?? "";
            }
            if (columnArray?.includes("Public IP")) {
              obj["Public IP"] = node.publicIP ?? "";
            }
            if (columnArray?.includes("AP Profile")) {
              obj["AP Profile"] = node.apProfile ?? "";
            }
            if (columnArray?.includes("ApProfileId")) {
              obj["ApProfileId"] = node.apProfileId ?? "";
            }
            if (columnArray?.includes("Switch Profile")) {
              obj["Switch Profile"] = node.switchProfile ?? "";
            }
            if (columnArray?.includes("SwitchProfileId")) {
              obj["SwitchProfileId"] = node.switchProfileId ?? "";
            }
            if (columnArray?.includes("RF Profile")) {
              obj["RF Profile"] = node.rfProfile ?? "";
            }
            if (columnArray?.includes("RfProfileId")) {
              obj["RfProfileId"] = node.rfProfileId ?? "";
            }
            if (columnArray?.includes("Radio 2G")) {
              let val2G = null;

              if (node.radio2G?.supported) {
                if (!node.radio2G.active) {
                  val2G = "Disabled";
                } else if (node.radio2G.active) {
                  val2G =
                    `${
                      node.radio2G.channel != null
                        ? `Ch ${node.radio2G.channel}`
                        : ""
                    }` +
                    `${
                      node.radio2G.channel_width != null
                        ? `, ${node.radio2G.channel_width} MHz`
                        : ""
                    }` +
                    `${
                      node.radio2G.tx_power != null
                        ? `, ${node.radio2G.tx_power} dBm TX`
                        : ""
                    }`;
                }
              }

              obj["Radio 2G"] = val2G === null || val2G === "" ? "" : val2G;
            }

            if (columnArray?.includes("Radio 5G")) {
              let val5G = null;

              if (node.radio5G?.supported) {
                if (!node.radio5G.active) {
                  val5G = "Disabled";
                } else if (node.radio5G.active) {
                  val5G =
                    `${
                      node.radio5G.channel != null
                        ? `Ch ${node.radio5G.channel}`
                        : ""
                    }` +
                    `${
                      node.radio5G.channel_width != null
                        ? `, ${node.radio5G.channel_width} MHz`
                        : ""
                    }` +
                    `${
                      node.radio5G.tx_power != null
                        ? `, ${node.radio5G.tx_power} dBm TX`
                        : ""
                    }`;
                }
              }

              obj["Radio 5G"] = val5G === null || val5G === "" ? "" : val5G;
            }

            if (columnArray?.includes("Radio 6G")) {
              let val6G = null;

              if (node.radio6G?.supported) {
                if (!node.radio6G.active) {
                  val6G = "Disabled";
                } else if (node.radio6G.active) {
                  val6G =
                    `${
                      node.radio6G.channel != null
                        ? `Ch ${node.radio6G.channel}`
                        : ""
                    }` +
                    `${
                      node.radio6G.channel_width != null
                        ? `, ${node.radio6G.channel_width} MHz`
                        : ""
                    }` +
                    `${
                      node.radio6G.tx_power != null
                        ? `, ${node.radio6G.tx_power} dBm TX`
                        : ""
                    }`;
                }
              }

              obj["Radio 6G"] = val6G === null || val6G === "" ? "" : val6G;
            }
            if (columnArray.includes("Organization"))
              columnArray = columnArray.filter(
                (name: string) => name !== "Organization"
              );
            if (columnArray?.includes("Venue")) {
              //obj["Venue"] = node.venueName ?? "";
              columnArray = columnArray.filter(
                (name: string) => name !== "Venue"
              );
            }
            if (columnArray?.includes("Serial Number")) {
              obj["Serial Number"] = node.serialNumber ?? "";
            }
            if (columnArray?.includes("Temperature")) {
              obj["Temperature"] = node?.temperatureData?.temperature ?? "";
            }
            if (columnArray?.includes("Connected To")) {
              const c = node?.connectedTo;
            
              // Extract port number and increment
              let portValue = "";
              if (c?.port) {
                const match = c.port.match(/\d+/); // extract number
                if (match) {
                  portValue = `Port ${parseInt(match[0], 10) + 1}`;
                }
              }
            
              const objData = {
                infraName: c?.infra_name,
                model: c?.model,
                type: c?.type,
                status: c?.status,
                infraCategory: c?.infra_category,
                port: portValue || undefined,
              };
            
              const filtered = Object.fromEntries(
                Object.entries(objData).filter(([_, v]) => v)
              );
            
              obj["Connected To"] = Object.keys(filtered).length
                ? JSON.stringify(filtered)
                : "";
            }
            if (columnArray.includes("Speed")) {
              const rawSpeed = node.speed != null ? node.speed : null;
              obj["Speed"] = this.formatSpeed(rawSpeed);
            }
            if (columnArray?.includes("Asset Tag")) {
              obj["Asset Tag"] = node.assetTag ?? "";
            }

            obj["Parent"] = parentName;
            const currentNodeName =
              node.orgName || node.venueName || node.infraName;
            const currentHierarchyPath = hierarchyPath
              ? `${hierarchyPath} > ${currentNodeName}`
              : currentNodeName;
            
            obj["Hierarchical"] = currentHierarchyPath;
            data.push(obj);

            if (node.children && node.children.length > 0) {
              node.children.forEach((child: any) =>
                traverseTree(
                  child,
                  node.venueName || node.orgName || node.infraName,
                  currentHierarchyPath
                )
              );
            }
          };

          infraList.forEach((node: any) => traverseTree(node));
        }
      }

      await this.createWorkSheetData(file, sheetName, columnArray, data, style);
      await this.createLegendSheetForInfraList(file, columnArray, style, orgId);
      file.write(fileName, (err: any, done: any) => {
        if (err) {
          this.error(
            `exportInfrasCsv: orgID: ${orgId} ${
              err.statusCode || err.status || 500
            } Error: ${JSON.stringify(err)}`
          );
        } else {
          const file = this.validateFileName(fileName);

          res.contentType(
            "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
          );
          res.setHeader(
            "Content-disposition",
            "attachment;filename=" + fileName
          );
          res.setHeader("Access-Control-Expose-Headers", "Content-Disposition");
          res.download(file, fileName);
          setTimeout(
            () =>
              fs.unlink(file, (err: any) => {
                if (err) {
                  console.log(err);
                } else {
                  console.log("File deleted successfully");
                }
              }),
            30000
          );
        }
      });

      return res;
    } catch (error: any) {
      this.error(`exportInfrasCsv: Error: `,error);
      Util.throwInternalError(error);
    }
  }

  // export orglist API
  @authenticate({
    strategy: "auth0-jwt",
    options: { scopes: [PERMISSION.ORG.VIEW], checkForVenue: true },
  })
  @get("/organization/{id}/orglist/export", {
    summary: 'Export hierarchical organization list data',
    description: `Generates and downloads an Excel workbook containing comprehensive organization information with hierarchical relationships, venue counts, infrastructure summaries, operational status, proposals, tasks, alarms, and uptime metrics for multi-level organizational structures.

**Purpose:**
Facilitates enterprise-level organizational management and analytics, enabling executive teams and MSPs to monitor organizational hierarchies, track venue deployments, analyze infrastructure distribution, assess operational status, review proposal pipelines, monitor task completion, track alarm conditions, and maintain comprehensive organizational documentation across parent-child relationships.

**Key Validations:**
- Validates that \`orgId\` exists and is active
- Verifies user has parent organization access
- Validates \`columns\` parameter contains valid column names from allowed set
- Validates \`order\` is either 'DESC' or 'ASC'
- Validates \`orderBy\` matches one of the sortable column names
- Validates \`filter\` is a valid organization filter value
- Validates \`viewType\` is a valid view type
- Validates \`response\` format is valid
- Validates \`state\`, \`country\` are properly formatted

**Required Fields:**
- Path parameter \`orgId\`: Organization identifier

**Query Parameters:**
- \`viewType\`: View type for data presentation
- \`timezoneOffset\`: User's timezone offset for timestamp conversion
- \`columns\`: Comma-separated column selection (e.g., State, CreatedAt, Operations, Venues, Proposed Amt, Design Sites, Deployment Sites, Live Sites, Tasks, Infrastructure, Country, Proposed Subscription, UpTime, Alarms)
- \`filter\`: Filter organizations by criteria
- \`order\`: Sort order ('DESC'/'ASC')
- \`orderBy\`: Column name to sort by
- \`search\`: Search filter across organization attributes
- \`country\`: Filter by country location
- \`state\`: Filter by organization state (Disabled, Live, Onboarding, Opportunity)
- \`getAlarms\`: Boolean flag to include alarm data
- \`getCurrentOrg\`: Boolean flag to include current organization
- \`response\`: Response format specification

**Response:**
- Returns Excel file (\`.xlsx\`) with organization data worksheet and legend sheet
- Includes a 'Column Info' legend sheet explaining each column
- File naming format: \`Organization-List-{response}-{filter}-{orgId}.xlsx\`
- Always presented in hierarchical Tree view
- Auto-downloads via HTTP response with appropriate headers

**Auto-populated Fields:**
- \`Entity\`, \`Hierarchical\`, \`Parent\` columns automatically prepended for hierarchical navigation
- Additional metadata columns: OrgType, VenueType, VenueId, OrgId, Name
- Column transformations: 'Proposed Amt' → 'Proposals', 'Proposed Subscription' → 'Proposed Subs', 'UpTime' → 'Avg Uptime', 'Design Sites' → 'Design', 'Deployment Sites' → 'Deployment', 'Live Sites' → 'Live', 'CreatedAt' → 'Created'
- Predefined column ordering ensures consistent export layout
- Sub-columns inserted for: Operations (Alarm/Ticket/Firmware), Infrastructure (Online/Total), Venues (Online/Total), Alarms (Critical/Major), Tasks (Pending/Total)

**Behavior:**
- Fetches up to 5000 organizations from internal microservice endpoint
- Always uses hierarchical Tree traversal through parent-child organization relationships
- Recursively processes organization hierarchy with indented names showing parent-child structure
- Builds hierarchical paths showing complete organizational lineage
- Formats operational metrics, venue counts, infrastructure summaries, proposal amounts
- Maps organization and venue states to human-readable names (e.g., 1: Disabled, 2: Live, 3: Onboarding, 4: Opportunity)
- Calculates time differences for Created field (years, months, days)
- Formats uptime in readable format (Days, Hours, Minutes, Seconds)

**Error Responses:**
- \`404\`: Organization not found or inactive
- \`403\`: Insufficient permissions or parent organization verification failed
- \`400\`: Invalid parameter format (e.g., invalid filter value, malformed values, invalid enum values)
- \`500\`: Internal server error during file generation, data retrieval, or internal API call failure`,
    responses: {}
  })
  @tags("APIs")
  @oas.response.file()
  async exportOrgListCsv(
    @param(orgIdPathProperty) orgId: number,
    @param(viewTypeProperty) viewType: string,
    @param(timezoneOffsetProperty) timezoneOffset: string,
    @param(orgColumnProperty) columns: string,
    @param(orgFilterProperty) filter: string,
    @param(orgOrderProperty) order: string,
    @param(orderByOrgProperty) orderBy: string,
    @param(searchOrgProperty) search: string,
    @param(locationQueryProperty) country: string,
    @param(venuestateQueryProperty) state: string,
    @param(getAlarmsQueryProperty) getAlarms: Boolean,
    @param(getCurrentOrgProperty) getCurrentOrg: Boolean,
    @param(listResponseProperty) response: string,
    @inject(RestBindings.Http.RESPONSE) res: Response
  ): Promise<any | null> {
    try {
      var file = new excel.Workbook();
      const style = file.createStyle({
        alignment: {
          vertical: "top",
          horizontal: "left",
        },
      });

      const offset = 0;
      const limit = 5000;


      const queryParams = `?offset=${offset}&limit=${limit}${
        search ? `&search=${search}` : ""
      }&order=${order}${orderBy ? `&orderBy=${orderBy}` : ""}${
        timezoneOffset ? `&timezoneOffset=${timezoneOffset}` : ""
      }${columns ? `&columns=${columns}` : ""}${
        viewType ? `&viewType=${viewType}` : ""
      }${filter ? `&filter=${filter}` : ""}${
        response ? `&response=${response}` : ""
      }${country ? `&country=${country}` : ""}${
        state ? `&state=${state}` : ""
      }&exportData=true${getAlarms ? `&getAlarms=${getAlarms}` : ""}${
        getCurrentOrg ? `&getCurrentOrg=${getCurrentOrg}` : ""}`;
      const orgURL =
        `http://localhost:${process.env.PORT}/api/v1/organization/${orgId}/orglist` +
        queryParams;

      let orgRes = await this.apiClient.interMicroServiceCallUsingReq({method: "GET", url: orgURL});
      if (orgRes?.error) {
        this.error("Error fetching infrastructure data:", orgRes?.error);        
        throw orgRes?.error
      }

      const orgList = orgRes?.data 
      const fileName = `Organization-List-${response}-${filter}-${orgId}.xlsx`;
      const sheetName = `Organization-List-${response}-${filter}-${orgId}`;
      var data = [] as any;
      var columnArray = Util.toArray(columns, false);
      const predefinedOrder = [
          "Entity","Hierarchical","Parent",,"OrgType","VenueType","VenueId","OrgId","Name",  // Fixed starting values
          "State","CreatedAt","Operations","Venues","Proposed Amt","Design Sites","Deployment Sites","Live Sites","Tasks","Infrastructure",
          "Country","Proposed Subscription","UpTime","Alarms",
        ];
      
      // Ensure columnArray follows the predefined order
      columnArray = predefinedOrder.filter((col: any) => columnArray.includes(col));
      
      columnArray.unshift("Entity", "Hierarchical", "Parent", "OrgType","VenueType","VenueId","OrgId", "Name");

     // columnArray.push("OrgId", "OrgType", "VenueId", "VenueType");


      // rename proposed amt
      if (columnArray.includes("Proposed Amt")) {
        const index = columnArray.indexOf("Proposed Amt");
        if (index !== -1) {
          columnArray[index] = "Proposals";
        }
      }

      if (columnArray.includes("Proposed Subscription")) {
        const index = columnArray.indexOf("Proposed Subscription");
        if (index !== -1) {
          columnArray[index] = "Proposed Subs";
        }
      }

      if (columnArray.includes("UpTime")) {
        const index = columnArray.indexOf("UpTime");
        if (index !== -1) {
          columnArray[index] = "Avg Uptime";
        }
      }
      if (columnArray.includes("Design Sites")) {
        const index = columnArray.indexOf("Design Sites");
        if (index !== -1) {
          columnArray[index] = "Design";
        }
      }
      if (columnArray.includes("Deployment Sites")) {
        const index = columnArray.indexOf("Deployment Sites");
        if (index !== -1) {
          columnArray[index] = "Deployment";
        }
      }
      if (columnArray.includes("Live Sites")) {
        const index = columnArray.indexOf("Live Sites");
        if (index !== -1) {
          columnArray[index] = "Live";
        }
      }
      if (columnArray.includes("CreatedAt")) {
        const index = columnArray.indexOf("CreatedAt");
        if (index !== -1) {
          columnArray[index] = "Created";
        }
      }

      // Insert sub-columns for Operations and Tasks at the appropriate positions
      const insertSubColumns = (baseColumn: string, subColumns: string[]) => {
        const index = columnArray.indexOf(baseColumn);
        if (index !== -1) {
          columnArray.splice(index, 1, ...subColumns);
        }
      };

      insertSubColumns("Operations", [
        "Operations_Alarm",
        "Operations_Ticket",
        "Operations_Firmware",
      ]);
      insertSubColumns("Infrastructure", [
        "Infrastructure_Online",
        "Infrastructure_Total",
      ]);
      insertSubColumns("Venues", ["Venues_Online", "Venues_Total"]);
      insertSubColumns("Alarms", ["Alarms_Critical", "Alarms_Major"]);
      insertSubColumns("Tasks",["Pending_Tasks", "Total_Tasks"]);

      if (orgList?.length > 0) {
        const traverseTree = (
          org: any,
          parentName: string = "",
          hierarchyPath: string = ""
        ) => {
          var obj = {} as any;
          obj["Name"] = org.orgTypeId
            ? org.orgName
            : org.venueType
            ? org.venueName
            : "";
          obj["OrgId"] = org.orgId ?? "";
          obj["OrgType"] = org.orgTypeId ? orgTypeDefinition[org.orgTypeId] : org.venueType ? "Business" : "";
          obj["Parent"] = parentName;
          obj["VenueId"] = org.venueId ?? "";
          obj["VenueType"] = venueTypeDefinition[org.venueType] ?? "";
          obj["Entity"] = org.orgTypeId ? "Organization" : "Venue";
          const currentNodeName = org.orgName || org.venueName;
          const currentHierarchyPath = hierarchyPath
            ? `${hierarchyPath} > ${currentNodeName}`
            : currentNodeName;

          obj["Hierarchical"] = currentHierarchyPath;
          if (columnArray?.includes("Country")) {
            obj["Country"] = org.country ?? "";
          }
          if (columnArray?.includes("State")) {
            if (org.venueType) {
              if (getAlarms) {
                obj["State"] = org.venueState
                  ? venueStateDefinitions[org.venueState]
                  : "";
              } else {
                obj["State"] = org.venueState
                ? venueStateDefinitions[org.venueState]
                : "";
              }
            }
            if (org.orgTypeId) {
              if (getAlarms) {
                obj["State"] = "";
              } else {
                if (org.orgTypeId === CONSTANT.LEVEL_TYPE.MSP.ID) {
                  obj["State"] = org.orgState
                    ? orgStateDefinitions.MSP[org.orgState]
                    : "";
                } else if (org.orgTypeId === CONSTANT.LEVEL_TYPE.BUSINESS.ID) {
                  obj["State"] = org.orgState
                    ? orgStateDefinitions.Business[org.orgState]
                    : "";
                } else {
                  obj["State"] = org.orgState
                    ? orgStateDefinitions.MSP[org.orgState]
                    : "";
                }
              }
            }
          }
          if (columnArray?.includes("Live")) {
            obj["Live"] = org.liveSites ?? "";
          }
          if (columnArray?.includes("Design")) {
            obj["Design"] = org.designSites ?? "";
          }
          if (columnArray?.includes("Deployment")) {
            obj["Deployment"] = org.deploymentSites ?? "";
          }
          if (columnArray?.includes("Avg Uptime")) {
            obj["Avg Uptime"] = org.realInfras === true ? this.formatUptime(org.uptimeReported ?? 0) : "-";
          }
          if (columnArray?.includes("Proposals")) {
            obj["Proposals"] = org.proposedAmt ?? "";
          }
          if (columnArray?.includes("Proposed Subs")) {
            obj["Proposed Subs"] = org.proposedSubscription ?? "";
          }
          if (columnArray.includes("Operations_Ticket")) {
            obj["Operations_Ticket"] =
              org.optTicketCount != null ? org.optTicketCount : "";
          }
          if (columnArray.includes("Operations_Alarm")) {
            obj["Operations_Alarm"] =
              org.optAlarmCount != null ? org.optAlarmCount : "";
          }
          if (columnArray.includes("Operations_Firmware")) {
            obj["Operations_Firmware"] =
              org.optScheduleCount != null ? org.optScheduleCount : "";
          }
          if (columnArray.includes("Infrastructure_Online")) {
            obj["Infrastructure_Online"] =
              org.onlineInfras != null ? org.onlineInfras : "";
          }
          if (columnArray.includes("Infrastructure_Total")) {
            obj["Infrastructure_Total"] =
              org.totalInfras != null ? org.totalInfras : "";
          }
          if (columnArray.includes("Venues_Online")) {
            obj["Venues_Online"] =
              org.onlineVenue != null ? org.onlineVenue : "";
          }
          if (columnArray.includes("Venues_Total")) {
            obj["Venues_Total"] = org.totalVenue != null ? org.totalVenue : "";
          }
          if (columnArray.includes("Alarms_Critical")) {
            obj["Alarms_Critical"] =
              org.criticalAlarms != null ? org.criticalAlarms : "";
          }
          if (columnArray.includes("Alarms_Major")) {
            obj["Alarms_Major"] =
              org.majorAlarms != null ? org.majorAlarms : "";
          }
          if (columnArray.includes("Pending_Tasks")) {
            obj["Pending_Tasks"] =
              org.pendingTasks != null ? org.pendingTasks : "";
          }
          if (columnArray.includes("Total_Tasks")) {
            obj["Total_Tasks"] =
              org.totalTasks != null ? org.totalTasks : "";
          }
          if (columnArray?.includes("Created")) {
            obj["Created"] = org.createdAt
              ? this.formatProvisionedDate(org.createdAt)
              : "";
          }
        
          data.push(obj);
          if (org.children && org.children.length > 0) {
            org.children.forEach((child: any) =>
              traverseTree(
                child,
                org.venueName || org.orgName,
                currentHierarchyPath
              )
            );
          }
        };
        orgList.forEach((node: any) => traverseTree(node));
      }

      await this.createWorkSheetData(file, sheetName, columnArray, data, style);

      await this.createLegendSheetForOrgList(file, columnArray, style, orgId);
      file.write(fileName, (err: any, done: any) => {
        if (err) {
          this.error(
            `exportOrgListCsv: orgID: ${orgId} ${
              err.statusCode || err.status || 500
            } Error: ${JSON.stringify(err)}`
          );
        } else {
          const file = this.validateFileName(fileName);

          res.contentType(
            "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
          );
          res.setHeader(
            "Content-disposition",
            "attachment;filename=" + fileName
          );
          res.setHeader("Access-Control-Expose-Headers", "Content-Disposition");
          res.download(file, fileName);
          setTimeout(
            () =>
              fs.unlink(file, (err: any) => {
                if (err) {
                  console.log(err);
                } else {
                  console.log("File deleted successfully");
                }
              }),
            30000
          );
        }
      });

      return res;
    } catch (error: any) {
      this.error(`exportOrgListCsv: Error: `,error);
      Util.throwInternalError(error);
    }
  }

  // export Venue->Infrastructure
  @authenticate({
    strategy: "auth0-jwt",
    options: { scopes: [PERMISSION.VENUE.VIEW], checkForVenue: true },
  })
  @get("/venues/{id}/infrastructure/export", {
    summary: 'Export infrastructure table data for specific venue',
    description: `Generates and downloads an Excel workbook containing comprehensive infrastructure device information with status, configuration, network details, radio settings, tasks, and speedtest results for all devices within the specified venue and optionally its sub-venues.

**Purpose:**
Enables venue-specific infrastructure inventory management and operational tracking, allowing site managers to audit device deployments within a venue, monitor configuration status, track task completion, analyze network performance, assess radio settings, and maintain hierarchical infrastructure documentation for site-level capacity planning and troubleshooting.

**Key Validations:**
- Validates that \`venueId\` exists and is active
- Validates venue access permissions
- Validates \`columns\` parameter contains valid column names from allowed set
- Validates \`order\` is either 'DESC' or 'ASC'
- Validates \`orderBy\` matches one of the sortable column names
- Validates \`filter\` is a valid infrastructure quick filter value
- Validates \`viewType\` is a valid view type
- Validates \`response\` is either 'Flat' or 'Tree'
- Validates \`infraCategory\`, \`infraType\`, \`status\`, \`operations\`, \`tasks\`, \`firmwareVersion\`, \`firmwareVersionType\`, \`firmwareStatus\`, \`venueIds\`, \`macAddress\` are properly formatted

**Required Fields:**
- Path parameter \`venueId\`: Venue identifier

**Query Parameters:**
- \`response\`: Response format ('Flat'/'Tree' for hierarchical venue/infra view)
- \`viewType\`: View type for data presentation
- \`timezoneOffset\`: User's timezone offset for timestamp conversion
- \`columns\`: Comma-separated column selection (excluding Operations, Traffic, Clients, Connectivity which are auto-removed)
- \`filter\`: Quick filter for infrastructure status
- \`order\`: Sort order ('DESC'/'ASC', note: DESC is inverted to ASC in query)
- \`orderBy\`: Column name to sort by
- \`search\`: Search filter across infrastructure attributes
- \`firmwareVersion\`: Filter by firmware version
- \`firmwareVersionType\`: Filter by firmware version type
- \`firmwareStatus\`: Filter by firmware status
- \`infraCategory\`: Filter by infrastructure category (Access Point/Switch)
- \`status\`: Filter by infrastructure status
- \`infraType\`: Filter by infrastructure type
- \`macAddress\`: Filter by MAC address
- \`operations\`: Filter by operational status
- \`tasks\`: Filter by task completion status
- \`venueIds\`: Comma-separated venue IDs to include
- \`includeCurrentVenue\`: Boolean flag to include current venue
- \`forAssociation\`: Boolean flag for association filtering
- \`orderInfras\`: Custom infrastructure ordering

**Response:**
- Returns Excel file (\`.xlsx\`) with infrastructure data worksheet and legend sheet
- Includes a 'Column Info' legend sheet with detailed column descriptions
- File naming format: \`Venue-Infra-List-{response}-{filter}-{venueId}.xlsx\`
- Supports both Flat (list) and Tree (hierarchical venue/infra) views
- Auto-downloads via HTTP response with appropriate headers

**Auto-populated Fields:**
- \`Entity\`, \`Hierarchical\`, \`Parent\` columns automatically prepended for hierarchical navigation
- Additional metadata columns: InfraCategory, InfraType, Type, VenueType, OrgId, VenueId, InfraItemId, Name
- Column transformations: 'Firmware' → 'Release', 'CreatedAt' → 'Created'
- Organization-Venue split into separate Organization and Venue columns
- Profile ID columns added: ApProfileId, SwitchProfileId, RfProfileId
- Sub-columns inserted for: Tasks (Initialized/Photos/Installed/Validated), Speedtest (Ping/Uplink/Downlink)
- Operations, Traffic, Clients, Connectivity columns automatically removed from export

**Behavior:**
- Fetches up to 5000 infrastructure devices from venue-specific internal microservice endpoint
- Order parameter inverted: DESC → ASC in query (note: ASC remains ASC)
- Creates venue lookup map for parent-child venue relationships
- Flat view: Direct list of all infrastructure with complete device details
- Tree view: Hierarchical traversal through venues → infrastructure with indented names
- Formats timestamps, uptimes, provisioned dates, temperatures, speedtest results, radio details
- Handles connected device relationships (uplink switch connectivity)
- Builds hierarchical paths showing venue/infra relationships
- Formats network speed (Mbps/Gbps)
- Legend sheet uses first infrastructure's orgId for context

**Error Responses:**
- \`404\`: Venue not found or inactive
- \`403\`: Insufficient venue-level permissions or unauthorized access
- \`400\`: Invalid parameter format (e.g., invalid filter value, malformed comma-separated values, invalid enum values)
- \`500\`: Internal server error during file generation, data retrieval, or internal API call failure`,
    responses: {}
  })
  @tags("APIs")
  @oas.response.file()
  async exportVenueInfraTableCsv(
    @param(venueIdPathProperty) venueId: number,
    @param(listResponseProperty) response: string,
    @param(viewTypeProperty) viewType: string,
    @param(timezoneOffsetProperty) timezoneOffset: string,
    @param(infraColumnProperty) columns: string,
    @param(infraQuickFilterProperty) filter: string,
    @param(orderProperty) order: string,
    @param(orderByInfraProperty) orderBy: string,
    @param(searchInfraProperty) search: string,
    @param(firmwareVersionQueryProperty) firmwareVersion: string,
    @param(firmwareVersionTypeProperty) firmwareVersionType: string,
    @param(firmwareStatusQueryProperty) firmwareStatus: string,
    @param(infraCategoryPathProperty) infraCategory: string,
    @param(infraStatusQueryProperty) status: string,
    @param(infraTypeQueryProperty) infraType: string,
    @param(macAddressQueryProperty) macAddress: string,
    @param(operationsQueryProperty) operations: string,
    @param(tasksQueryProperty) tasks: string,
    @param(venueIdsQueryProperty) venueIds: string,
    @param({
      name: "includeCurrentVenue",
      in: "query",
      description: "Include current venue in the list",
      schema: { type: "boolean", default: false },
    })
    includeCurrentVenue: boolean,
    @param(forAssociationQueryProperty) forAssociation: boolean,
    @param(orderInfrasProperty) orderInfras: string,
    @inject(RestBindings.Http.RESPONSE) res: Response
  ): Promise<any | null> {
    try {
      var file = new excel.Workbook();
      const style = file.createStyle({
        alignment: {
          vertical: "top",
          horizontal: "left",
        },
      });

      var colArr = Util.toArray(columns, false);
      const columnsToRemove = ["Operations", "Traffic", "Clients", "Connectivity"];
      colArr = colArr.filter(
        (column: string) => !columnsToRemove.includes(column)
      );
      const processedColumns = colArr
        .map((column: string) => column.trim())
        .join(",");

      const offset = 0;
      const limit = 5000;

      const queryParams = `?offset=${offset}&limit=${limit}${
        search ? `&search=${search}` : ""
      }${order === "DESC" ? `&order=ASC` : `&order=${order}`}${
        orderBy ? `&orderBy=${orderBy}` : ""
      }${timezoneOffset ? `&timezoneOffset=${timezoneOffset}` : ""}${
        processedColumns
          ? `&columns=${encodeURIComponent(processedColumns)}`
          : ""
      }${filter ? `&filter=${filter}` : ""}${
        response ? `&response=${encodeURIComponent(response.trim())}` : ""
      }${viewType ? `&viewType=${viewType}` : ""}${
        status ? `&status=${status}` : ""
      }${venueIds ? `&venueIds=${venueIds}` : ""}${
        infraType ? `&infraType=${infraType}` : ""
      }${macAddress ? `&macAddress=${macAddress}` : ""}${
        includeCurrentVenue ? `&includeCurrentVenue=${includeCurrentVenue}` : ""
      }${forAssociation ? `&forAssociation=${forAssociation}` : ""}${
        orderInfras ? `&orderInfras=${orderInfras}` : ""
      }${infraCategory ? `&infraCategory=${infraCategory}` : ""}${
        operations ? `&operations=${operations}` : ""
      }${
        firmwareVersion ? `&firmwareVersion=${firmwareVersion}` : ""
      }${ firmwareVersionType ? `&firmwareVersionType=${firmwareVersionType}` : ""
      }${ firmwareStatus ? `&firmwareStatus=${firmwareStatus}` : ""
      }&exportData=true${tasks ? `&tasks=${tasks}` : ""}`;

      const venueURL =
        `http://localhost:${process.env.PORT}/api/v1/venues/${venueId}/infrastructure` +
        queryParams;

      let venueRes: any = await this.apiClient.interMicroServiceCallUsingReq({method: "GET", url: venueURL});
      if (venueRes?.error) {
        this.error("Error fetching infrastructure data:", venueRes?.error);
        throw venueRes?.error;
      }
      
      const venueList: any = venueRes?.data ? venueRes?.data : [];
      const fileName = `Venue-Infra-List-${response}-${filter}-${venueId}.xlsx`;
      const sheetName = `Venue-Infra-List-${response}-${filter}-${venueId}`;
      var data = [] as any;
      var columnArray = Util.toArray(processedColumns, false);
      columnArray.unshift("Entity", "Hierarchical", "Parent",
      "InfraCategory",
      "InfraType",
      "Type",
      "VenueType",
      "OrgId",
      "VenueId",
      "InfraItemId",
      "Name");

      if (columnArray.includes("Organization-Venue")) {
        let index = columnArray.indexOf("Organization-Venue");

        if (index !== -1) {
          columnArray.splice(index, 1, "Organization", "Venue");
        }
      }
      if (columnArray.includes("AP Profile")) {
        columnArray.push("ApProfileId");
      }
      if (columnArray?.includes("Switch Profile")) {
        columnArray.push("SwitchProfileId");
      }
      if (columnArray?.includes("RF Profile")) {
        columnArray.push("RfProfileId");
      }


      if (columnArray.includes("Firmware")) {
        const index = columnArray.indexOf("Firmware");
        if (index !== -1) {
          columnArray[index] = "Release";
        }
      }
      if (columnArray.includes("CreatedAt")) {
        const index = columnArray.indexOf("CreatedAt");
        if (index !== -1) {
          columnArray[index] = "Created";
        }
      }
      const insertSubColumns = (baseColumn: string, subColumns: string[]) => {
        const index = columnArray.indexOf(baseColumn);
        if (index !== -1) {
          columnArray.splice(index, 1, ...subColumns);
        }
      };

      insertSubColumns("Tasks", [
        "Tasks_Initialized",
        "Tasks_Photos",
        "Tasks_Installed",
        "Tasks_Validated",
      ]);
      insertSubColumns("Speedtest", [
        "Speedtest_Ping",
        "Speedtest_Uplink",
        "Speedtest_Downlink",
      ]);

      const venueLookup = new Map<number, string>();

      // Populate the venue lookup with venueId and venueName
      venueList.forEach((venue: any) => {
        venueLookup.set(venue.venueId, venue.venueName);
      });

      if (response === "Flat") {
        if (venueList?.length > 0) {
          const {} = await PromisePool.withConcurrency(venueList?.length)
            .for(venueList)
            .process(async (venue: any) => {
              var obj = {} as any;
              obj["Name"] = venue.infraName ?? "";
              
              // Separate Tasks columns
              if (columnArray.includes("Tasks_Initialized")) {
                obj["Tasks_Initialized"] = venue.hasOwnProperty("initialized")
                  ? venue.initialized != null
                    ? `${venue.initialized}`
                    : ""
                  : "";
              }
              if (columnArray.includes("Tasks_Photos")) {
                obj["Tasks_Photos"] = venue.hasOwnProperty("photos")
                  ? venue.photos != null
                    ? `${venue.photos}`
                    : ""
                  : "";
              }
              if (columnArray.includes("Tasks_Installed")) {
                obj["Tasks_Installed"] = venue.hasOwnProperty("installed")
                  ? venue.installed != null
                    ? `${venue.installed}`
                    : ""
                  : "";
              }
              if (columnArray.includes("Tasks_Validated")) {
                obj["Tasks_Validated"] = venue.hasOwnProperty("validated")
                  ? venue.validated != null
                    ? `${venue.validated}`
                    : ""
                  : "";
              }

              if (columnArray.includes("Speedtest_Ping")) {
                obj["Speedtest_Ping"] =
                  venue.speedTestResult != null
                    ? venue.speedTestResult.ping
                    : "";
              }
              if (columnArray.includes("Speedtest_Uplink")) {
                obj["Speedtest_Uplink"] =
                  venue.speedTestResult != null
                    ? venue.speedTestResult.uplink
                    : "";
              }
              if (columnArray.includes("Speedtest_Downlink")) {
                obj["Speedtest_Downlink"] =
                  venue.speedTestResult != null
                    ? venue.speedTestResult.downlink
                    : "";
              }
              if (columnArray.includes("Entity"))
                columnArray = columnArray.filter(
                  (name: string) => name !== "Entity"
                );
              obj["InfraItemId"] = venue.infraItemId ?? "";
              obj["InfraCategory"] =  infraCategoryDefinition[venue.infraCategory] ?? "";
              obj["Type"] = venue.type ?? "";
              obj["InfraType"] = venue.model ?? "";
              obj["VenueId"] = venue.venueId ?? "";
              obj["OrgId"] = venue.orgId ?? "";
              obj["OrgType"] = orgTypeDefinition[venue.orgTypeId] ?? "";
              obj["VenueType"] = venueTypeDefinition[venue.venueType] ?? "";

              if (columnArray?.includes("Release")) {
                obj["Release"] = venue.firmwareVersion ?? "";
              }
              if (columnArray?.includes("Temperature")) {
                obj["Temperature"] = venue?.temperatureData?.temperature ?? "";
              }
              if (columnArray?.includes("Status")) {
                if(venue.enabled){
                  obj["Status"] =
                    venue.status == "demo"
                      ? "3rd Party"
                      : venue.status == "disconnected"
                      ? "Offline"
                      : venue.status == "connected"
                      ? "Online"
                      : venue.status == "pending"
                      ? "Pending"
                      : venue.status != null
                      ? venue.status
                      : "";
                  }else{
                    obj["Status"] = "Disabled"
                  }
              }

              if (columnArray?.includes("MAC Address")) {
                obj["MAC Address"] = venue.macAddress ?? "";
              }
              if (columnArray?.includes("UpTime"))
                if (venue.enabled) {
                  if (venue.status === "demo" && venue.uptimeReported !== undefined) {
                      obj["UpTime"] = "";
                  } else if (venue.status === "disconnected") {
                      obj["UpTime"] = venue.uptimeReported ? "-" : "";;
                  } else if (venue.status === "connected") {
                      obj["UpTime"] = venue.uptimeReported ? this.formatUptime(venue.uptimeReported) : "";
                  }
              }else{
                obj["UpTime"] = "";
              }
              if (columnArray?.includes("Room")) {
                obj["Room"] = venue.room ?? "";
              }
              if (columnArray?.includes("Connected To")) {
                const c = venue?.connectedTo;
              
                // Extract port number and increment
                let portValue = "";
                if (c?.port) {
                  const match = c.port.match(/\d+/); // extract number
                  if (match) {
                    portValue = `Port ${parseInt(match[0], 10) + 1}`;
                  }
                }
              
                const objData = {
                  infraName: c?.infra_name,
                  model: c?.model,
                  type: c?.type,
                  status: c?.status,
                  infraCategory: c?.infra_category,
                  port: portValue || undefined,
                };
              
                const filtered = Object.fromEntries(
                  Object.entries(objData).filter(([_, v]) => v)
                );
              
                obj["Connected To"] = Object.keys(filtered).length
                  ? JSON.stringify(filtered)
                  : "";
              }
              if (columnArray.includes("Speed")) {
                const rawSpeed = venue.speed != null ? venue.speed : null;
                obj["Speed"] = this.formatSpeed(rawSpeed);
            }
              if (columnArray?.includes("Location")) {
                obj["Location"] = venue.location ?? "";
              }

              if (columnArray?.includes("Private IP")) {
                obj["Private IP"] = venue.privateIP ?? "";
              }
              if (columnArray?.includes("Public IP")) {
                obj["Public IP"] = venue.publicIP ?? "";
              }
              if (columnArray?.includes("AP Profile")) {
                obj["AP Profile"] = venue.apProfile ?? "";
              }
              if (columnArray?.includes("ApProfileId")) {
                obj["ApProfileId"] = venue.apProfileId ?? "";
              }
              if (columnArray?.includes("Switch Profile")) {
                obj["Switch Profile"] = venue.switchProfile ?? "";
              }
              if (columnArray?.includes("SwitchProfileId")) {
                obj["SwitchProfileId"] = venue.switchProfileId ?? "";
              }
              if (columnArray?.includes("RF Profile")) {
                obj["RF Profile"] = venue.rfProfile ?? "";
              }
              if (columnArray?.includes("RfProfileId")) {
                obj["RfProfileId"] = venue.rfProfileId ?? "";
              }
              if (columnArray?.includes("Radio 2G")) {
                let val2G = null;
                if (venue.radio2G.supported == true) {
                  if (venue.radio2G.active == false) {
                    val2G = "Disabled";
                  } else if (venue.radio2G.active == true) {
                    val2G = `${
                      venue.radio2G.channel != null
                        ? `Ch ${venue.radio2G.channel}`
                        : ""
                    }${
                      venue.radio2G.channel_width != null
                        ? `, ${venue.radio2G.channel_width} MHz`
                        : ""
                    }${
                      venue.radio2G.tx_power != null
                        ? `, ${venue.radio2G.tx_power} dBm TX`
                        : ""
                    }`;
                  }
                }
                obj["Radio 2G"] = val2G === null || val2G === "" ? "" : val2G;
              }
              if (columnArray?.includes("Radio 5G")) {
                let val5G = null;
                if (venue.radio5G.supported == true) {
                  if (venue.radio5G.active == false) {
                    val5G = "Disabled";
                  } else if (venue.radio5G.active == true) {
                    val5G = `${
                      venue.radio5G.channel != null
                        ? `Ch ${venue.radio5G.channel}`
                        : ""
                    }${
                      venue.radio5G.channel_width != null
                        ? `, ${venue.radio5G.channel_width} MHz`
                        : ""
                    }${
                      venue.radio5G.tx_power != null
                        ? `, ${venue.radio5G.tx_power} dBm TX`
                        : ""
                    }`;
                  }
                }
                obj["Radio 5G"] = val5G === null || val5G === "" ? "" : val5G;
              }
              if (columnArray?.includes("Radio 6G")) {
                let val6G = null;
                if (venue.radio6G.supported == true) {
                  if (venue.radio6G.active == false) {
                    val6G = "Disabled";
                  } else if (venue.radio6G.active == true) {
                    val6G = `${
                      venue.radio6G.channel != null
                        ? `Ch ${venue.radio6G.channel}`
                        : ""
                    }${
                      venue.radio6G.channel_width != null
                        ? `, ${venue.radio6G.channel_width} MHz`
                        : ""
                    }${
                      venue.radio6G.tx_power != null
                        ? `, ${venue.radio6G.tx_power} dBm TX`
                        : ""
                    }`;
                  }
                }
                obj["Radio 6G"] = val6G === null || val6G === "" ? "" : val6G;
              }
              if (columnArray?.includes("Organization")) {
                obj["Organization"] = venue.orgName ?? "";
              }
              if (columnArray?.includes("Venue")) {
                obj["Venue"] = venue.venueName ?? "";
              }
              if (columnArray?.includes("Serial Number")) {
                obj["Serial Number"] = venue.serialNumber ?? "";
              }
              if (columnArray?.includes("Asset Tag")) {
                obj["Asset Tag"] = venue.assetTag ?? "";
              }
              if (columnArray?.includes("Created")) {
                obj["Created"] = venue.createdAt
                  ? this.formatProvisionedDate(venue.createdAt)
                  : "";
              }
              if (columnArray.includes("Hierarchical"))
                columnArray = columnArray.filter(
                  (name: string) => name !== "Hierarchical"
                );
              if (columnArray.includes("Parent"))
                columnArray = columnArray.filter(
                  (name: string) => name !== "Parent"
                );

              data.push(obj);
            });
        }
      }
      //else

      const parentOrgLookup = new Map<number, string>();

      // Populate the org lookup with orgId and orgName
      function populateOrgLookup(org: any) {
        parentOrgLookup.set(org.orgId, org.orgName);
        if (org.children && org.children.length > 0) {
          org.children.forEach((childOrg: any) => {
            populateOrgLookup(childOrg);
          });
        }
      }

      if (response === "Tree") {
        if (venueList?.length > 0) {
          const traverseTree = (
            node: any,
            parentName: string = "",
            hierarchyPath: string = ""
          ) => {
            populateOrgLookup(node);
            const parent: any = node.parentOrgId
              ? parentOrgLookup.get(node.parentOrgId)
              : "";
            var obj = {} as any;
            obj["Name"] = node.orgTypeId
              ? node.orgName
              : node.venueType
              ? node.venueName
              : node.infraTypeId
              ? node.infraName
              : "";

            obj["InfraItemId"] = node.infraItemId ?? "";
            obj["InfraCategory"] = infraCategoryDefinition[node.infraCategory] ?? "";
            obj["Type"] = node.type ?? "";
            obj["InfraType"] = node.model ?? "";
            obj["VenueId"] = node.venueId ?? "";
            obj["OrgId"] = node.orgId ?? "";
            obj["OrgType"] = orgTypeDefinition[node.orgTypeId] ?? "";
            obj["VenueType"] = venueTypeDefinition[node.venueType] ?? "";
            obj["Entity"] = node.orgTypeId
              ? "Organization"
              : node.venueType
              ? "Venue"
              : "Infrastructure";

            if (columnArray.includes("Operations_Ticket")) {
              obj["Operations_Ticket"] =
                node.optTicketCount != null ? node.optTicketCount : "";
            }
            if (columnArray.includes("Operations_Alarm")) {
              obj["Operations_Alarm"] =
                node.optAlarmCount != null ? node.optAlarmCount : "";
            }
            if (columnArray.includes("Operations_Firmware")) {
              obj["Operations_Firmware"] =
                node.optScheduleCount != null ? node.optScheduleCount : "";
            }

            // Separate Tasks columns
            if (columnArray.includes("Tasks_Initialized")) {
              obj["Tasks_Initialized"] = node.hasOwnProperty("initialized")
                ? node.initialized != null
                  ? `${node.initialized}`
                  : ""
                : "";
            }
            if (columnArray.includes("Tasks_Photos")) {
              obj["Tasks_Photos"] = node.hasOwnProperty("photos")
                ? node.photos != null
                  ? `${node.photos}`
                  : ""
                : "";
            }
            if (columnArray.includes("Tasks_Installed")) {
              obj["Tasks_Installed"] = node.hasOwnProperty("installed")
                ? node.installed != null
                  ? `${node.installed}`
                  : ""
                : "";
            }
            if (columnArray.includes("Tasks_Validated")) {
              obj["Tasks_Validated"] = node.hasOwnProperty("validated")
                ? node.validated != null
                  ? `${node.validated}`
                  : ""
                : "";
            }

            if (columnArray.includes("Speedtest_Ping")) {
              obj["Speedtest_Ping"] =
                node.speedTestResult != null ? node.speedTestResult.ping : "";
            }
            if (columnArray.includes("Speedtest_Uplink")) {
              obj["Speedtest_Uplink"] =
                node.speedTestResult != null ? node.speedTestResult.uplink : "";
            }
            if (columnArray.includes("Speedtest_Downlink")) {
              obj["Speedtest_Downlink"] =
                node.speedTestResult != null
                  ? node.speedTestResult.downlink
                  : "";
            }

            if (columnArray?.includes("Release")) {
              obj["Release"] = node.firmwareVersion ?? "";
            }
            if (columnArray?.includes("Temperature")) {
              obj["Temperature"] = node?.temperatureData?.temperature ?? "";
            }
            if (columnArray?.includes("Status")) {
              obj["Status"] =
                node.status == "demo"
                  ? "3rd Party"
                  : node.status == "disconnected"
                  ? "Offline"
                  : node.status == "connected"
                  ? "Online"
                  : node.status == "pending"
                  ? "Pending"
                  : node.status != null
                  ? node.status
                  : "";
            }

            if (columnArray?.includes("MAC Address")) {
              obj["MAC Address"] = node.macAddress ?? "";
            }
            if (columnArray?.includes("UpTime"))
              if (node.enabled) {
                if (node.status === "demo" && node.uptimeReported !== undefined) {
                    obj["UpTime"] = "";
                } else if (node.status === "disconnected") {
                    obj["UpTime"] = node.uptimeReported ? "-" : "";;
                } else if (node.status === "connected") {
                    obj["UpTime"] = node.uptimeReported ? this.formatUptime(node.uptimeReported) : "";
                }
            }else{
              obj["UpTime"] = "";
            }
            if (columnArray?.includes("Room")) {
              obj["Room"] = node.room ?? "";
            }
            if (columnArray?.includes("Location")) {
              obj["Location"] = node.location ?? "";
            }
            if (columnArray?.includes("Connected To")) {
              const c = node?.connectedTo;
            
              // Extract port number and increment
              let portValue = "";
              if (c?.port) {
                const match = c.port.match(/\d+/); // extract number
                if (match) {
                  portValue = `Port ${parseInt(match[0], 10) + 1}`;
                }
              }
            
              const objData = {
                infraName: c?.infra_name,
                model: c?.model,
                type: c?.type,
                status: c?.status,
                infraCategory: c?.infra_category,
                port: portValue || undefined,
              };
            
              const filtered = Object.fromEntries(
                Object.entries(objData).filter(([_, v]) => v)
              );
            
              obj["Connected To"] = Object.keys(filtered).length
                ? JSON.stringify(filtered)
                : "";
            }
            if (columnArray.includes("Speed")) {
              const rawSpeed = node.speed != null ? node.speed : null;
              obj["Speed"] = this.formatSpeed(rawSpeed);
          }
            if (columnArray?.includes("Private IP")) {
              obj["Private IP"] = node.privateIP ?? "";
            }
            if (columnArray?.includes("Public IP")) {
              obj["Public IP"] = node.publicIP ?? "";
            }
            if (columnArray?.includes("AP Profile")) {
              obj["AP Profile"] = node.apProfile ?? "";
            }
            if (columnArray?.includes("ApProfileId")) {
              obj["ApProfileId"] = node.apProfileId ?? "";
            }
            if (columnArray?.includes("Switch Profile")) {
              obj["Switch Profile"] = node.switchProfile ?? "";
            }
            if (columnArray?.includes("SwitchProfileId")) {
              obj["SwitchProfileId"] = node.switchProfileId ?? "";
            }
            if (columnArray?.includes("RF Profile")) {
              obj["RF Profile"] = node.rfProfile ?? "";
            }
            if (columnArray?.includes("RfProfileId")) {
              obj["RfProfileId"] = node.rfProfileId ?? "";
            }
            if (columnArray?.includes("Radio 2G")) {
              let val2G = null;

              if (node.radio2G?.supported) {
                if (!node.radio2G.active) {
                  val2G = "Disabled";
                } else if (node.radio2G.active) {
                  val2G =
                    `${
                      node.radio2G.channel != null
                        ? `Ch ${node.radio2G.channel}`
                        : ""
                    }` +
                    `${
                      node.radio2G.channel_width != null
                        ? `, ${node.radio2G.channel_width} MHz`
                        : ""
                    }` +
                    `${
                      node.radio2G.tx_power != null
                        ? `, ${node.radio2G.tx_power} dBm TX`
                        : ""
                    }`;
                }
              }

              obj["Radio 2G"] = val2G === null || val2G === "" ? "" : val2G;
            }

            if (columnArray?.includes("Radio 5G")) {
              let val5G = null;

              if (node.radio5G?.supported) {
                if (!node.radio5G.active) {
                  val5G = "Disabled";
                } else if (node.radio5G.active) {
                  val5G =
                    `${
                      node.radio5G.channel != null
                        ? `Ch ${node.radio5G.channel}`
                        : ""
                    }` +
                    `${
                      node.radio5G.channel_width != null
                        ? `, ${node.radio5G.channel_width} MHz`
                        : ""
                    }` +
                    `${
                      node.radio5G.tx_power != null
                        ? `, ${node.radio5G.tx_power} dBm TX`
                        : ""
                    }`;
                }
              }

              obj["Radio 5G"] = val5G === null || val5G === "" ? "" : val5G;
            }

            if (columnArray?.includes("Radio 6G")) {
              let val6G = null;

              if (node.radio6G?.supported) {
                if (!node.radio6G.active) {
                  val6G = "Disabled";
                } else if (node.radio6G.active) {
                  val6G =
                    `${
                      node.radio6G.channel != null
                        ? `Ch ${node.radio6G.channel}`
                        : ""
                    }` +
                    `${
                      node.radio6G.channel_width != null
                        ? `, ${node.radio6G.channel_width} MHz`
                        : ""
                    }` +
                    `${
                      node.radio6G.tx_power != null
                        ? `, ${node.radio6G.tx_power} dBm TX`
                        : ""
                    }`;
                }
              }

              obj["Radio 6G"] = val6G === null || val6G === "" ? "" : val6G;
            }
            if (columnArray.includes("Organization"))
              columnArray = columnArray.filter(
                (name: string) => name !== "Organization"
              );
            if (columnArray?.includes("Venue")) {
              columnArray = columnArray.filter(
                (name: string) => name !== "Venue"
              );
            }
            if (columnArray?.includes("Serial Number")) {
              obj["Serial Number"] = node.serialNumber ?? "";
            }
            if (columnArray?.includes("Asset Tag")) {
              obj["Asset Tag"] = node.assetTag ?? "";
            }
            if (columnArray?.includes("Created")) {
              obj["Created"] = node.createdAt
                ? this.formatProvisionedDate(node.createdAt)
                : "";
            }

            obj["Parent"] = node.orgTypeId ? "" : parentName;
            const currentNodeName =
              node.orgName || node.venueName || node.infraName;
            const currentHierarchyPath = hierarchyPath
              ? `${hierarchyPath} > ${currentNodeName}`
              : currentNodeName;
            obj["Hierarchical"] = currentHierarchyPath;
            data.push(obj);

            if (node.children && node.children.length > 0) {
              node.children.forEach((child: any) =>
                traverseTree(
                  child,
                  node.venueName || node.orgName || node.infraName,
                  currentHierarchyPath
                )
              );
            }
          };

          venueList.forEach((node: any) => traverseTree(node));
        }
      }

      await this.createWorkSheetData(file, sheetName, columnArray, data, style);
      if (venueList.length > 0) {
        await this.createLegendSheetForInfraList(
          file,
          columnArray,
          style,
          venueList[0].orgId
        );
      }
      file.write(fileName, (err: any, done: any) => {
        if (err) {
          this.error(
            `exportVenuesCsv: venueID: ${venueId} ${
              err.statusCode || err.status || 500
            } Error: ${JSON.stringify(err)}`
          );
        } else {
          const file = this.validateFileName(fileName);
          

          res.contentType(
            "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
          );
          res.setHeader(
            "Content-disposition",
            "attachment;filename=" + fileName
          );
          res.setHeader("Access-Control-Expose-Headers", "Content-Disposition");
          res.download(file, fileName);
          setTimeout(
            () =>
              fs.unlink(file, (err: any) => {
                if (err) {
                  console.log(err);
                } else {
                  console.log("File deleted successfully");
                }
              }),
            30000
          );
        }
      });

      return res;
    } catch (error: any) {
      this.error(`exportVenuesCsv: Error: `,error);
      Util.throwInternalError(error);
    }
  }

  // export orglist API
  @authenticate({
    strategy: "auth0-jwt",
    options: { scopes: [PERMISSION.ORG.VIEW], checkForVenue: true },
  })
  @get("alert/organization/{id}/list/export", {
    summary: 'Export alert notifications list for organization',
    description: `Generates and downloads an Excel workbook containing comprehensive alert notification data including alarms, notifications, and tickets with severity levels, affected entities, summaries, descriptions, venue details, and timestamps for the specified organization.

**Purpose:**
Enables proactive issue monitoring and historical alert analysis for organizational oversight, allowing operations teams to track active alarms, review notification history, analyze ticket patterns, identify affected infrastructure/venues, assess severity distributions, and maintain audit trails for compliance and troubleshooting across the organizational hierarchy.

**Key Validations:**
- Validates that \`orgId\` exists and is active
- Verifies user has parent organization access
- Validates \`columns\` parameter contains valid column names from allowed set
- Validates \`order\` is either 'DESC' or 'ASC'
- Validates \`orderBy\` matches one of the sortable column names
- Validates \`filter\` is a valid notification filter value
- Validates \`status\` is valid (defaults to 'open' if not specified)
- Validates \`alertType\`, \`alertImpacts\`, \`venueIds\`, \`infraId\`, \`orgIds\` are properly formatted

**Required Fields:**
- Path parameter \`orgId\`: Organization identifier

**Query Parameters:**
- \`columns\`: Comma-separated column selection from: Type, Id, Affected Entity, Affects, Summary, Description, Venue, Created, Severity
- \`filter\`: Filter notifications by criteria
- \`order\`: Sort order ('DESC'/'ASC')
- \`orderBy\`: Column name to sort by
- \`search\`: Search filter across notification attributes
- \`status\`: Filter by status ('open'/'closed', defaults to 'open')
- \`alertType\`: Filter by alert type (Alarm/Notification/Ticket)
- \`venueIds\`: Comma-separated venue IDs to filter
- \`infraId\`: Filter by infrastructure ID
- \`orgIds\`: Comma-separated organization IDs to filter
- \`alertImpacts\`: Comma-separated severity levels to filter (Minor/Major/Critical)
- \`children\`: Boolean flag to include child organizations (defaults to false)

**Response:**
- Returns Excel file (\`.xlsx\`) with notifications data worksheet and legend sheet
- Includes a 'Column Info' legend sheet explaining each column
- File naming format: \`Notifications-List-{Actionable|Historical}-{orgId}.xlsx\`
- Sheet name: 'Actionable' for open status, 'Historical' for closed status
- Auto-downloads via HTTP response with appropriate headers
- Limited to 5000 most recent notifications

**Auto-populated Fields:**
- \`Id\` column automatically added to column list
- \`Description\` column auto-added when Summary is selected
- \`Affected Entity\` column auto-added when Affects is selected
- Default column ordering: Type, Id, Affected Entity, Affects, Summary, Description, Venue, Created, Severity

**Behavior:**
- Fetches up to 5000 notifications from internal alert microservice endpoint with 20-second timeout
- Status defaults to 'open' (actionable alerts) if not specified
- Processes alert descriptions using \`getAlertDesc\` helper for contextual formatting
- Type mapping: 1 → 'Alarm', 2 → 'Notification', 3 → 'Ticket'
- Severity mapping: 1 → 'Minor', 2 → 'Major', 3 → 'Critical'
- Affected Entity derived from \`affects\` field (e.g., 1 → 'Organization', 2 → 'Venue', 3 → 'Infrastructure')
- Formats timestamps in user's timezone
- Venue details formatted as: "VenueName (VenueType: Site/Sub Venue)"
- Alert descriptions include context-aware details based on alert codes (e.g., alr_1 for offline devices, alr_6 for AAA issues, venue_alr_1 for venue-level aggregations)

**Error Responses:**
- \`404\`: Organization not found or inactive
- \`403\`: Insufficient permissions or parent organization verification failed
- \`400\`: Invalid parameter format (e.g., invalid filter value, malformed comma-separated values, invalid enum values)
- \`500\`: Internal server error during file generation, data retrieval, alert microservice call failure, or timeout (20s)`,
    responses: {}
  })
  @tags("APIs")
  @oas.response.file()
  async exportNotificationsListCsv(
    @param(orgIdPathProperty) orgId: number,
    @param(alertsColumnProperty) columns: string,
    @param(orgFilterProperty) filter: string,
    @param(orgOrderProperty) order: string,
    @param(notificationOrderByProperty) orderBy: string,
    @param(searchOrgProperty) search: string,
    @param(statusNotificationProperty) status: string,
    @param(alertTypeFilterNotificationProperty) alertType: string,
    @param(venueIdAlertQueryProperty) venueIds: string,
    @param(infraIdAlertQueryProperty) infraId: string,
    @param(orgIdAlertQueryProperty) orgIds: string,
    @param(impactFilterNotificationProperty) alertImpacts: string,
    @param({
      name: 'children',
      in: 'query',
      description: 'Set if child organizations should be included or not',
      schema: { type: 'boolean'},
    })
    children: boolean,
    @inject(RestBindings.Http.RESPONSE) res: Response
  ): Promise<any | null> {
    try {

      let limit = 5000
      let offset = 0
      status = status ? status : 'open'

      const orgRes = await this.organizationRepository.findOne({ where: { orgId: orgId, isActive: true } });
          if (!orgRes) {
            this.error(`exportNotificationsListCsv: orgID: ${orgId} Error: ${ErrorMessage.ORGANIZATION_NOT_FOUND}`)
            Util.throwCustomError(
                404,
                ErrorMessage.ORGANIZATION_NOT_FOUND,
                ErrorCode.ORGANIZATION_NOT_FOUND,
            )
          }

      await this.orgUtil.verifyParent(orgId);

      var file = new excel.Workbook();
      const style = file.createStyle({
        alignment: {
          vertical: "top",
          horizontal: "left",
        },
      });

      const defaultColumnsOrder = [
        "Type",
        "Id",
        "Affected Entity",
        "Affects",
        "Summary",
        "Description",
        "Venue",
        "Created",
        "Severity"
      ];

      var colArr = Util.toArray(columns, false)
      colArr.push("Id")
      if(colArr?.includes('Affects')) colArr.push('Affected Entity')
      if(colArr?.includes('Summary')) colArr.push('Description')

      let columnArray = defaultColumnsOrder
        .filter((column: string) => colArr.includes(column.trim()))

      const queryParams = `?offset=${offset}&limit=${limit}${
        search ? `&search=${search}` : ""}${
        order ?  `&order=${order}` : ""}${
        orderBy ? `&orderBy=${orderBy}` : ""}${
        children ? `&children=${children}` : `&children=false`}${
        status ? `&status=${status}` : `&status=open`}${
        alertType ? `&alertType=${alertType}` : ""}${
        orgIds ? `&orgIds=${orgIds}` : ""}${
        venueIds ? `&venueId=${venueIds}` : ""}${
        infraId ? `&infraId=${infraId}` : ""}${
        alertImpacts ? `&alertImpact=${alertImpacts}` : ""}&getCount=true`

      const notificationsURL =
      `http://localhost:${process.env.PORT}/api/v1/alert/organization/${orgId}/list` +
      queryParams

      const fileName = `Notifications-List-${status == 'open' ? 'Actionable' : 'Historical'}-${orgId}.xlsx`
      const sheetName = `${status == 'open' ? 'Actionable' : 'Historical'}`
      var data = [] as any

      let notificationsRes: any = await this.apiClient.interMicroServiceCallUsingReq({method: "GET", url: notificationsURL,requestTimeoutMS: 20 * 1000});
      let dbRes = notificationsRes?.data?.response || []

      if (dbRes?.length > 0) {
        const {} = await PromisePool.withConcurrency(dbRes?.length)
          .for(dbRes)
          .process(async (element: any) => {
            var obj = {} as any;

            let alertImpact = element.alert_impact
            let alertType: string = element.alert_type
            let affectedEntities = element?.affected_entities
            alertType = alertType[0].toUpperCase() + alertType.slice(1)            
            let alertId: string = element.alert_id
            let id = alertType + ' ' + alertId 
  
            obj["Id"] = id

            if (columnArray?.includes("Type")) {
              obj["Type"] = alertType ?? "";
            }

            if (columnArray?.includes("Summary")) {
              obj["Summary"] = element?.display_name ?? "";
            }

            let venueNameArr:string[] = []
  
            if(columnArray?.includes("Venue") && ((element?.alert_type == 'alarm' && element?.alert_code?.startsWith('alr')) || element?.alert_type == 'ticket')) {
              let venueName = element?.venue_name ?? ""
              let venueId = element?.venue_id ?? ""
              if(!venueId) 
                venueNameArr.push('-')
              else 
                venueNameArr.push(`${venueName} (${venueId})`)
            }
            else if((element.alert_type == 'alarm' && element.alert_code.startsWith('ven')) || element.alert_type == 'notification') {
              affectedEntities?.map((element:any) => {
                element?.venues?.map((ele:any) => {
                  let venueId = ele?.venue_id
                  let venueName = ele?.venue_name
                  if(!venueId) 
                    venueNameArr.push('-')
                  else 
                    venueNameArr.push(`${venueName} (${venueId})`)
                })
              })
            }

            let venueName = venueNameArr.join(', ')

            if (columnArray?.includes("Venue")) {
              obj["Venue"] = venueName ?? "";
            }

            let infraName = element?.affected_entities[0]?.infra_name
            let infraId = element?.affected_entities[0]?.infra_id
            let infraCategory = element?.affected_entities[0]?.infra_category == 'ap' ? 'AP' : element?.affected_entities[0]?.infra_category == 'switch' ? 'Switch' : ''
            let alertCode = element?.alert_code
            let metaData = element?.metadata_payload

            if (columnArray?.includes("Affects")) {
              if(element.alert_type == 'notification') {
                obj["Affects"] = venueName
                obj["Affected Entity"] = 'Venue'
              } 


              else if(element.alert_type == 'alarm' && element?.alert_code?.startsWith('alr')) {
                obj["Affects"] = `${infraName} (${infraId})`
                obj["Affected Entity"] = infraCategory
              }

              else if(element.alert_type == 'alarm' && element?.alert_code?.startsWith('ven')) {
                obj["Affects"] = venueName
                obj["Affected Entity"] = 'Venue'
              }

              else if(element.alert_type == 'ticket') {
                if(affectedEntities[0]?.hasOwnProperty('org_id')) {
                  obj["Affects"] = `${affectedEntities[0]?.org_name} (${affectedEntities[0]?.org_id})`
                  obj["Affected Entity"] = 'Organization'
                }
                else if(affectedEntities[0]?.hasOwnProperty('venue_id')) {
                  obj["Affects"] = `${affectedEntities[0]?.venue_name} (${affectedEntities[0]?.venue_id})`
                  obj["Affected Entity"] = 'Venue'
                }
                else if(affectedEntities[0]?.hasOwnProperty('infra_id')) {
                  obj["Affects"] = `${affectedEntities[0]?.infra_name} (${affectedEntities[0]?.infra_id})`
                  obj["Affected Entity"] = 'Infrastructure'
                }
              }

            }

            if (columnArray?.includes("Description")) {
              obj["Description"] = await this.getAlertDesc({alertCode, infraCategory, metaData}) ?? "";
            }

            if (columnArray?.includes("Created")) {
              obj["Created"] = element.created_at ?? "";
            }

            if (columnArray?.includes("Severity")) {
              let severity = alertImpact == 0 ? 'Minor' : alertImpact == 1 ? 'Major' : alertImpact == 2 ? 'Critical' : ''
              obj["Severity"] = severity
            }            

            data.push(obj);
          });
      }

      await this.createWorkSheetData(file, sheetName, columnArray, data, style)
      await this.createLegendSheetForNotificationsList(file, columnArray, style, orgId)
      file.write(fileName, (err: any, done: any) => {
        if (err) {
          this.error(
            `exportInfrasCsv: orgID: ${orgId} ${
              err.statusCode || err.status || 500
            } Error: ${JSON.stringify(err)}`
          )
        } else {
          const file = this.validateFileName(fileName)

          res.contentType(
            "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
          )
          res.setHeader(
            "Content-disposition",
            "attachment;filename=" + fileName
          )
          res.setHeader("Access-Control-Expose-Headers", "Content-Disposition")
          res.download(file, fileName)
          setTimeout(
            () =>
              fs.unlink(file, (err: any) => {
                if (err) {
                  console.log(err);
                } else {
                  console.log("File deleted successfully");
                }
              }),
            30000
          )
        }
      })

      return res
    }
    catch (e) {
      this.error(`exportNotificationsListCsv: Error: ${Util.stringifyError(error)}`)
      Util.throwInternalError(error)
    }
  }




// export site venues sub venue
@authenticate({
  strategy: "auth0-jwt",
  options: { scopes: [PERMISSION.VENUE.VIEW], checkForVenue: true },
})
  @get("/venues/{id}/children/export", {
    summary: 'Export sub-venue table data for parent venue',
    description: `Generates and downloads an Excel workbook containing comprehensive sub-venue (child venue) information with operational metrics, infrastructure summaries, task tracking, alarm conditions, and hierarchical relationships for all child venues under the specified parent venue.

**Purpose:**
Enables parent venue managers to monitor and analyze all sub-venues within a site hierarchy, facilitating site-level oversight by tracking child venue status, infrastructure distribution, operational metrics, task completion, alarm conditions, and hierarchical relationships for multi-level venue management and capacity planning.

**Key Validations:**
- Validates that parent \`venueId\` exists and is active
- Validates venue access permissions
- Validates \`columns\` parameter contains valid column names from allowed set
- Validates \`order\` is either 'DESC' or 'ASC'
- Validates \`orderBy\` matches one of the sortable column names
- Validates \`filter\` is a valid venue filter value
- Validates \`viewType\` is a valid view type

**Required Fields:**
- Path parameter \`id\` (venueId): Parent venue identifier

**Query Parameters:**
- \`viewType\`: View type for data presentation
- \`timezoneOffset\`: User's timezone offset for timestamp conversion
- \`columns\`: Comma-separated column selection (excluding Traffic, Clients, Connectivity which are auto-removed)
- \`filter\`: Filter sub-venues by criteria
- \`order\`: Sort order ('DESC'/'ASC')
- \`orderBy\`: Column name to sort by
- \`search\`: Search filter across sub-venue attributes
- \`includeCurrentVenue\`: Boolean flag to include the parent venue itself in results
- \`stateSorting\`: Boolean flag to enable state-based sorting (forced to false in this endpoint)
- \`getAlarms\`: Boolean flag to include alarm data

**Response:**
- Returns Excel file (\`.xlsx\`) with sub-venue data worksheet and legend sheet
- Includes a 'Column Info' legend sheet explaining each column
- File naming format: \`Sub-Venue-List-{filter}-{venueId}.xlsx\`
- Always presented in hierarchical Tree view structure
- Auto-downloads via HTTP response with appropriate headers

**Auto-populated Fields:**
- \`Hierarchical\`, \`Parent\` columns automatically prepended for hierarchical navigation
- Additional metadata columns: VenueType, OrgId, VenueId, Name
- Column transformations: 'Firmware' → 'Release', 'Tasks' → 'Pending Tasks', 'UpTime' → 'Avg Uptime', 'CreatedAt' → 'Created'
- Sub-columns inserted for: Operations (Alarm/Ticket/Firmware), Infrastructure (Online/Total), Pending Tasks (Pending/Total), Alarms (Critical/Major/Minor)
- Operations, Traffic, Clients, Connectivity columns automatically removed from export

**Behavior:**
- Fetches up to 5000 sub-venues from venue children internal microservice endpoint
- \`stateSorting\` is forced to false regardless of input
- Always uses hierarchical Tree traversal through parent-child venue relationships
- Creates venue lookup map for parent name resolution
- Recursively processes venue hierarchy with indented names showing parent-child structure
- Builds hierarchical paths showing complete venue lineage
- Formats operational metrics, infrastructure summaries, task counts, alarm counts
- Maps venue states to human-readable names (1: Deployment, 2: Design, 3: Disabled, 4: Live)
- Maps venue types (1: Site Venue, 2: Sub Venue)
- Calculates time differences for Created field
- Formats uptime in readable format
- Formats venue address details when available

**Error Responses:**
- \`404\`: Parent venue not found or inactive
- \`403\`: Insufficient venue-level permissions or unauthorized access
- \`400\`: Invalid parameter format (e.g., invalid filter value, malformed values, invalid enum values)
- \`500\`: Internal server error during file generation, data retrieval, or internal API call failure`,
    responses: {}
  })
  @tags("APIs")
  @oas.response.file()
  async exportSubVenueTableCsv(
    @param(venueIdPathProperty) id: number,
    @param(viewTypeProperty) viewType: string,
    @param(timezoneOffsetProperty) timezoneOffset: string,
    @param(venueColumnProerty) columns: string,
    @param(venueFilterProperty) filter: string,
    @param(venueOrderProperty) order: string,
    @param(venueOrderByProperty) orderBy: string,
    @param(venueSearchProperty) search: string,
   // @param(listResponseProperty) response: string,
    @param({
      name: 'stateSorting',
      in: 'query',
      description: 'Enable state sorting for venues. Primary sorting will be based on views, then on orderBy parameter',
      schema: { type: 'boolean', default: false},
  })
  stateSorting: boolean,
  @param({
      name: 'getAlarms',
      in: 'query',
      description: 'Set to true if zone has to be returned',
      schema: { type: 'boolean', default: false},
  })
  getAlarms: boolean,
    @param({
      name: 'includeCurrentVenue',
      in: 'query',
      description: 'Include current venue in the list',
      schema: { type: 'boolean', default: false }
    })
    includeCurrentVenue: boolean,
    @inject(RestBindings.Http.RESPONSE) res: Response
  ): Promise<any | null> {
    try {
        stateSorting = false;
      var file = new excel.Workbook();
      const style = file.createStyle({
        alignment: {
          vertical: "top",
          horizontal: "left",
        },
      });

      var colArr = Util.toArray(columns, false);
      const columnsToRemove = ["Traffic", "Clients", "Connectivity"];
      colArr = colArr.filter(
        (column: string) => !columnsToRemove.includes(column)
      );
      const processedColumns = colArr
        .map((column: string) => column.trim())
        .join(",");

      const offset = 0;
      const limit = 5000;

      const queryParams = `?offset=${offset}&limit=${limit}${
        search ? `&search=${search}` : ""
      }${order ? `&order=${order}` : ""}${
        orderBy ? `&orderBy=${orderBy}` : ""
      }${timezoneOffset ? `&timezoneOffset=${timezoneOffset}` : ""}${
        processedColumns
          ? `&columns=${encodeURIComponent(processedColumns)}`
          : ""
      }${filter ? `&filter=${filter}` : ""}${
        viewType ? `&viewType=${viewType}` : ""}${
        includeCurrentVenue ? `&includeCurrentVenue=${includeCurrentVenue}` : ""}${
          stateSorting ? `&stateSorting=${stateSorting}` : ""}&exportData=true`;

      const venueURL =
        `http://localhost:${process.env.PORT}/api/v1/venues/${id}/children` + queryParams
  

      let venueRes: any = await this.apiClient.interMicroServiceCall({method: "GET", url: venueURL});
      if (venueRes?.error) {
        this.error("Error fetching venue's children data:", venueRes?.error);
        throw venueRes?.error;
      }
      
      const venueList: any = venueRes?.data ? venueRes?.data : [];
      const fileName = `Sub-Venue-List-${filter}-${id}.xlsx`;
      const sheetName = `Sub-Venue-List-${filter}-${id}`;
      var data = [] as any;
      var columnArray = Util.toArray(processedColumns, false);
      columnArray.unshift("Hierarchical", "Parent", "VenueType", "OrgId", "VenueId", "Name");

      if (columnArray.includes("Firmware")) {
        const index = columnArray.indexOf("Firmware");
        if (index !== -1) {
          columnArray[index] = "Release";
        }
      }
      if (columnArray.includes("CreatedAt")) {
        const index = columnArray.indexOf("CreatedAt");
        if (index !== -1) {
          columnArray[index] = "Created";
        }
      }
      if (columnArray.includes("Tasks")) {
        const index = columnArray.indexOf("Tasks");
        if (index !== -1) {
          columnArray[index] = "Pending Tasks";
        }
      }
      if (columnArray.includes("UpTime")) {
        const index = columnArray.indexOf("UpTime");
        if (index !== -1) {
          columnArray[index] = "Avg Uptime";
        }
      }
      


      const insertSubColumns = (baseColumn: string, subColumns: string[]) => {
        const index = columnArray.indexOf(baseColumn);
        if (index !== -1) {
          columnArray.splice(index, 1, ...subColumns);
        }
      };

      insertSubColumns("Operations", [
        "Operations_Alarm",
        "Operations_Ticket",
        "Operations_Firmware",
      ]);
      insertSubColumns("Infrastructure", [
        "Infrastructure_Online",
        "Infrastructure_Total",
      ]);
      insertSubColumns("Pending Tasks", ["Pending_Tasks", "Pending_Total"]);
      insertSubColumns("Alarms", [
        "Alarms_Critical",
        "Alarms_Major",
        "Alarms_Minor",
      ]);

      const venueLookup = new Map<number, string>();

      // Populate the venue lookup with venueId and venueName
      venueList.forEach((venue: any) => {
        venueLookup.set(venue.venueId, venue.venueName);
      });


      const parentOrgLookup = new Map<number, string>();

      // Populate the org lookup with orgId and orgName
      function populateOrgLookup(org: any) {
        parentOrgLookup.set(org.orgId, org.orgName);
        if (org.children && org.children.length > 0) {
          org.children.forEach((childOrg: any) => {
            populateOrgLookup(childOrg);
          });
        }
      }

     // if (response === "Tree") {
        if (venueList?.length > 0) {
          const traverseTree = (
            node: any,
            parentName: string = "",
            hierarchyPath: string = ""
          ) => {
            populateOrgLookup(node);
            const parent: any = node.parentOrgId
              ? parentOrgLookup.get(node.parentOrgId)
              : "";
            const currentNodeName = node.orgName || node.venueName;
            const currentHierarchyPath = hierarchyPath
              ? `${hierarchyPath} > ${currentNodeName}`
              : currentNodeName;
            let obj: any = {
              VenueId: node.venueId ?? "",
              Parent: node.orgTypeId ? parent : parentName,
              Hierarchical: currentHierarchyPath,
              OrgId: node.orgId ?? "",
              VenueType: venueTypeDefinition[node.venueType] ?? "",
              Name: node.orgTypeId ? node.orgName : node.venueName || "",
            };

            if (columnArray?.includes("State")) {
              if (node.venueType) {
                obj["State"] = node.state
                  ? venueStateDefinitions[node.state]
                  : "";
              }
              if (node.orgTypeId) {
                if (node.orgTypeId === CONSTANT.LEVEL_TYPE.MSP.ID) {
                  obj["State"] = node.state
                    ? orgStateDefinitions.MSP[node.state]
                    : "";
                } else if (node.orgTypeId === CONSTANT.LEVEL_TYPE.BUSINESS.ID) {
                  obj["State"] = node.state
                    ? orgStateDefinitions.Business[node.state]
                    : "";
                } else {
                  obj["State"] = node.state
                    ? orgStateDefinitions.MSP[node.state]
                    : "";
                }
              }
            }
            if (columnArray.includes("Organization"))
              columnArray = columnArray.filter(
                (name: string) => name !== "Organization"
              );
            if (columnArray?.includes("Country"))
              obj["Country"] = node.country ?? "";
            if (columnArray.includes("Release")) {
              obj["Release"] = node.firmwareVersion ?? "";
            }
            if (columnArray.includes("Cost")) obj["Cost"] = node.cost ?? "";
            if (columnArray.includes("Proposed"))
              obj["Proposed"] = node.quoted ?? "";
            if (columnArray.includes("Proposal Count"))
              obj["Proposal Count"] = node.proposalCount ?? "";
            if (columnArray.includes("In-Service"))
              obj["In-Service"] = node.inService
                ? this.getDifferenceFromTimestamp(node.inService)
                : "";
            if (columnArray?.includes("VenueAddress")) {
              obj["VenueAddress"] = node.venueAddress
                ? JSON.stringify({
                    addressLine: node.venueAddress.addressLine || "",
                    latitude: node.venueAddress.latitude || "",
                    longitude: node.venueAddress.longitude || "",
                  })
                : "";
            }

            if (columnArray.includes("Operations_Ticket")) {
              obj["Operations_Ticket"] =
                node.optTicketCount != null ? node.optTicketCount : "";
            }
            if (columnArray.includes("Operations_Alarm")) {
              obj["Operations_Alarm"] =
                node.optAlarmCount != null ? node.optAlarmCount : "";
            }
            if (columnArray.includes("Operations_Firmware")) {
              obj["Operations_Firmware"] =
                node.optScheduleCount != null ? node.optScheduleCount : "";
            }

            if (columnArray.includes("Alarms_Critical")) {
              obj["Alarms_Critical"] =
                node.criticalAlarm != null ? node.criticalAlarm : "";
            }
            if (columnArray.includes("Alarms_Major")) {
              obj["Alarms_Major"] =
                node.majorAlarm != null ? node.majorAlarm : "";
            }
            if (columnArray.includes("Alarms_Minor")) {
              obj["Alarms_Minor"] =
                node.minorAlarm != null ? node.minorAlarm : "";
            }

            if (columnArray.includes("Infrastructure_Online")) {
              obj["Infrastructure_Online"] =
                node.onlineInfras != null ? node.onlineInfras : "";
            }
            if (columnArray.includes("Infrastructure_Total")) {
              obj["Infrastructure_Total"] =
                node.totalInfras != null ? node.totalInfras : "";
            }
  
            if (columnArray.includes("Pending_Tasks")) {
              obj["Pending_Tasks"] =
                node.pendingTasks != null ? node.pendingTasks : "";
            }
            if (columnArray.includes("Pending_Total")) {
              obj["Pending_Total"] =
                node.totalTasks != null ? node.totalTasks : "";
            }
            if (columnArray?.includes("Created")) {
              obj["Created"] = node.createdAt
                ? this.formatProvisionedDate(node.createdAt)
                : "";
            }
            if (columnArray.includes("Avg Uptime")) {
              obj["Avg Uptime"] = node.realInfra === true ? this.formatUptime(node.uptimeReported ?? 0) : "-";
            }

            data.push(obj);

            if (node.children && node.children.length > 0) {
              node.children.forEach((child: any) =>
                traverseTree(
                  child,
                  node.venueName || node.orgName,
                  currentHierarchyPath
                )
              );
            }
          };

          venueList.forEach((node: any) => traverseTree(node));
        }
      //}

      await this.createWorkSheetData(file, sheetName, columnArray, data, style);
      await this.createLegendSheetForVenueList(file, columnArray, style, id);
      file.write(fileName, (err: any, done: any) => {
        if (err) {
          this.error(
            `exportVenuesCsv: orgID: ${id} ${
              err.statusCode || err.status || 500
            } Error: ${JSON.stringify(err)}`
          );
        } else {
          const file = this.validateFileName(fileName);

          res.contentType(
            "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
          );
          res.setHeader(
            "Content-disposition",
            "attachment;filename=" + fileName
          );
          res.setHeader("Access-Control-Expose-Headers", "Content-Disposition");
          res.download(file, fileName);
          setTimeout(
            () =>
              fs.unlink(file, (err: any) => {
                if (err) {
                  console.log(err);
                } else {
                  console.log("File deleted successfully");
                }
              }),
            30000
          );
        }
      });

      return res;
    } catch (error: any) {
      this.error(`exportVenuesCsv: Error: `,error);
      Util.throwInternalError(error);
    }
  }


// export vw list 
@authenticate({
  strategy: "auth0-jwt",
  options: { scopes: [PERMISSION.INFRA.VIEW], checkForVenue: true },
})
@get("/organization/{id}/virtual-warehouse/export", {
  summary: 'Export virtual warehouse inventory for organization',
  description: `Generates and downloads an Excel workbook containing comprehensive virtual warehouse infrastructure inventory with device status, types, network information, provisioning details, firmware versions, serial numbers, and DHCP-VSI configuration for unassigned or warehoused devices in the specified organization.

**Purpose:**
Facilitates virtual warehouse inventory management and device provisioning planning, enabling procurement and operations teams to track unassigned infrastructure devices, monitor device availability, verify provisioning status, manage serial numbers and asset tags, track firmware versions, and prepare devices for deployment to venues across the organization.

**Key Validations:**
- Validates that organization access is authorized
- Validates \`columns\` parameter contains valid column names from allowed set
- Validates \`order\` is either 'DESC' or 'ASC'
- Validates \`orderBy\` matches one of the sortable column names
- Validates \`filter\` is a valid infrastructure quick filter value
- Validates \`viewType\` is a valid view type
- Validates \`response\` is either 'Flat' or 'Tree'
- Validates \`infraCategory\`, \`infraType\`, \`status\`, \`operations\`, \`tasks\`, \`firmwareVersion\`, \`orgIds\`, \`venueIds\`, \`infraIds\` are properly formatted

**Required Fields:**
- Path parameter \`orgId\`: Organization identifier

**Query Parameters:**
- \`response\`: Response format ('Flat' for list view; Tree not fully supported for VWH)
- \`viewType\`: View type for data presentation
- \`timezoneOffset\`: User's timezone offset for timestamp conversion
- \`columns\`: Comma-separated column selection (e.g., Status, Name, Type, MAC Address, Private IP, Provisioned, Firmware, DHCP VSI, Serial Number, Asset Tag, CreatedAt)
- \`filter\`: Quick filter for infrastructure status
- \`order\`: Sort order ('DESC'/'ASC')
- \`orderBy\`: Column name to sort by
- \`search\`: Search filter across infrastructure attributes
- \`orgIds\`: Comma-separated organization IDs to filter
- \`venueIds\`: Comma-separated venue IDs to filter
- \`infraIds\`: Comma-separated infrastructure IDs to filter
- \`firmwareVersion\`: Filter by firmware version
- \`infraCategory\`: Filter by infrastructure category (Access Point/Switch)
- \`status\`: Filter by infrastructure status
- \`infraType\`: Filter by infrastructure type
- \`operations\`: Filter by operational status
- \`tasks\`: Filter by task completion status
- \`orderInfras\`: Custom infrastructure ordering
- \`forAssociation\`: Boolean flag for association filtering

**Response:**
- Returns Excel file (\`.xlsx\`) with virtual warehouse data worksheet and legend sheet
- Includes a 'Column Info' legend sheet with detailed column descriptions
- File naming format: \`Virtual-Warehouse-List-{response}-{filter}-{orgId}.xlsx\`
- Primarily supports Flat view for warehouse inventory listing
- Auto-downloads via HTTP response with appropriate headers

**Auto-populated Fields:**
- \`Name\` column automatically prepended if not present
- Column transformations: 'Firmware' → 'Release', 'Provisioned' → 'Provisioned Date', 'DHCP VSI' → 'DHCP-VSI', 'CreatedAt' → 'Created'
- For Flat response: \`Actual Timestamp\` added when Provisioned Date is selected
- For Flat response: \`InfraCategory\` and \`InfraType\` added if not already present
- Predefined column ordering: Status, Name, Type, MAC Address, Private IP, Provisioned Date, Release, DHCP-VSI, Serial Number, Asset Tag, Created, Actual Timestamp, InfraType, InfraCategory
- Traffic, Clients, Connectivity columns automatically removed from export

**Behavior:**
- Fetches up to 5000 virtual warehouse infrastructure devices from organization infrastructure endpoint with \`exportData=true\`
- Removes non-exportable columns: Traffic, Clients, Connectivity
- Creates InfraType lookup map from database for type name resolution
- Flat view: Direct list of all warehoused devices with complete details
- Formats provisioned dates in 'DD MMM \\'YY' format (e.g., "15 Jan '26")
- Formats Created field as time elapsed since creation
- Maps infrastructure categories (1: Access Point, 2: Switch)
- Resolves infrastructure type IDs to human-readable type names
- Displays actual timestamp for provisioning alongside formatted date

**Error Responses:**
- \`404\`: Organization not found or inactive
- \`403\`: Insufficient permissions or unauthorized access
- \`400\`: Invalid parameter format (e.g., invalid filter value, malformed comma-separated values, invalid enum values)
- \`500\`: Internal server error during file generation, data retrieval, database query failure, or internal API call failure`,
  responses: {}
})
@tags("APIs")
@oas.response.file()
async exportVwTableCsv(
  @param(orgIdPathProperty) orgId: number,
  @param(listResponseProperty) response: string,
  @param(viewTypeProperty) viewType: string,
  @param(timezoneOffsetProperty) timezoneOffset: string,
  @param(vwColumnProperty) columns: string,
  @param(infraQuickFilterProperty) filter: string,
  @param(orderProperty) order: string,
  @param(orderByInfraProperty) orderBy: string,
  @param(searchInfraProperty) search: string,
  @param(orgIdsQueryProperty) orgIds: string,
  @param(venueIdsQueryProperty) venueIds: string,
  @param(infraIdsQueryProperty) infraIds: string,
  @param(firmwareVersionQueryProperty) firmwareVersion: string,
  @param(infraCategoryPathProperty) infraCategory: string,
  @param(infraStatusQueryProperty) status: string,
  @param(infraTypeQueryProperty) infraType: string,
  @param(operationsQueryProperty) operations: string,
  @param(tasksQueryProperty) tasks: string,
  @param(orderInfrasProperty) orderInfras: string,
  @param(forAssociationQueryProperty) forAssociation: boolean,
  @inject(RestBindings.Http.RESPONSE) res: Response
): Promise<any | null> {
  try {
    var file = new excel.Workbook();
    const style = file.createStyle({
      alignment: {
        vertical: "top",
        horizontal: "left",
      },
    });

    const initialColumnOrder = [
      "Status",
      "Name",
      "Type",
      "MAC Address",
      "Private IP",
      "Provisioned Date", // renamed from Provisioned
      "Release", // renamed from Firmware
      "DHCP-VSI", // renamed from dhcpVSI
      "Serial Number",
      "Asset Tag",
      "Created",               
      "Actual Timestamp",
      "InfraType",
      "InfraCategory"  // conditionally added
    ];
    

    var colArr = Util.toArray(columns, false);
    const columnsToRemove = ["Traffic", "Clients", "Connectivity"];
    colArr = colArr.filter(
      (column: string) => !columnsToRemove.includes(column)
    );

    const processedColumns = colArr.join(", ");
    const offset = 0;
    const limit = 5000;

    const queryParams = `?offset=${offset}&limit=${limit}${
      search ? `&search=${search}` : ""
    }&order=${order}&orderBy=${orderBy}${
      timezoneOffset ? `&timezoneOffset=${timezoneOffset}` : ""
    }${processedColumns ? `&columns=${processedColumns}` : ""}${
      filter ? `&filter=${filter}` : ""
    }${response ? `&response=${response}` : ""}${
      viewType ? `&viewType=${viewType}` : ""
    }${orderInfras ? `&orderInfras=${orderInfras}` : ""}${
      orgIds ? `&orgIds=${orgIds}` : ""
    }${venueIds ? `&venueIds=${venueIds}` : ""}${
      infraCategory ? `&infraCategory=${infraCategory}` : ""
    }${operations ? `&operations=${operations}` : ""}${
      firmwareVersion ? `&firmwareVersion=${firmwareVersion}` : ""
    }${infraType ? `&infraType=${infraType}` : ""}${
      tasks ? `&tasks=${tasks}` : ""
    }${forAssociation ? `&forAssociation=${forAssociation}` : ""}${
      infraIds ? `&infraIds=${infraIds}` : ""
    }&exportData=true${status ? `&status=${status}` : ""}`;

    const infraURL =
      `http://localhost:${process.env.PORT}/api/v1/organization/${orgId}/infrastructure` +
      queryParams;

    let infraRes = await this.apiClient.interMicroServiceCallUsingReq({method: "GET", url: infraURL});
    if(infraRes?.error){
      this.error("Error fetching infrastructure data:", infraRes?.error);
      throw infraRes?.error;
    }
    
    const infraList = infraRes?.data ? infraRes?.data : [];
    const fileName = `Virtual-Warehouse-List-${response}-${filter}-${orgId}.xlsx`;
    const sheetName = `Virtual-Warehouse-List-${response}-${filter}`;
    var data = [] as any;

    let selectedCols = Util.toArray(processedColumns, false);

       selectedCols = selectedCols.map((col: string) => {
         if (col === "Firmware") return "Release";
         if (col === "Provisioned") return "Provisioned Date";
         if (col === "DHCP VSI") return "DHCP-VSI";
         if (col === "CreatedAt") return "Created";
         return col;
       });

    if (!selectedCols.includes("Name")) {
        selectedCols.unshift("Name");
    }
    if (response === "Flat" && selectedCols.includes("Provisioned Date")) {
      selectedCols.push("Actual Timestamp");
    }
    if (response === "Flat" && !selectedCols.includes("InfraCategory") && !selectedCols.includes("InfraType")) { 
      selectedCols.push("InfraCategory");
      selectedCols.push("InfraType");
    }

    const columnArray = initialColumnOrder.filter(col => selectedCols.includes(col));

    const infraTypeMap = new Map<number, string>();
    if(columnArray.includes("InfraType")){
    const infraTypeList = await this.infraTypeRepository.find();
    infraTypeList.forEach((type:any) => {
          infraTypeMap.set(type.infraTypeId, type.infraType);
    });
  }

    if (response === "Flat") {
      if (infraList?.length > 0) {
        const {} = await PromisePool.withConcurrency(infraList?.length)
          .for(infraList)
          .process(async (infra: any) => {
            var obj = {} as any;
            obj["Name"] = infra.infraName ?? "";
            obj["Type"] = infra.type ?? "";
            if (columnArray?.includes("InfraType")) {
              obj["InfraType"] = infraTypeMap.get(infra.infraTypeId) ?? "";
            }if (columnArray?.includes("InfraCategory")) {
              obj["InfraCategory"] = infraCategoryDefinition[infra.infraCategory] ?? "";
            }
            if (columnArray?.includes("Release")) {
              obj["Release"] = infra.firmwareVersion ?? "";
            }
            if (columnArray?.includes("Status")) {
              if(infra.enabled){
                obj["Status"] =
                  infra.status == "demo"
                    ? "3rd Party"
                    : infra.status == "disconnected"
                    ? "Offline"
                    : infra.status == "connected"
                    ? "Online"
                    : infra.status == "pending"
                    ? "Pending"
                    : infra.status != null
                    ? infra.status
                    : "";
                }else{
                  obj["Status"] = "Disabled"
                }
            }

            if (columnArray?.includes("MAC Address")) {
              obj["MAC Address"] = infra.macAddress ?? "";
            }

            if (columnArray?.includes("Private IP")) {
              obj["Private IP"] = infra.privateIP ?? "";
            }
            if (columnArray?.includes("Serial Number")) {
              obj["Serial Number"] = infra.serialNumber ?? "";
            }
            if (columnArray?.includes("Asset Tag")) {
              obj["Asset Tag"] = infra.assetTag ?? "";
            }

            if (columnArray?.includes("Provisioned Date")) {
              obj["Provisioned Date"] = infra.provisioned ? this.formatProvisionedDate(infra.provisioned) : "";
            }
            if (columnArray?.includes("Created")) {
              obj["Created"] = infra.createdAt ? this.formatProvisionedDate(infra.createdAt) : "";
            }
            if (columnArray?.includes("DHCP-VSI")) {
              obj["DHCP-VSI"] = infra.dhcpVSI?.value ?? "";
            }
            if (columnArray?.includes("Actual Timestamp")) {
              obj["Actual Timestamp"] = infra.provisioned ?? "";
            }
            data.push(obj);
          });
      }
    }
  
    await this.createWorkSheetData(file, sheetName, columnArray, data, style);
    await this.createLegendSheetForInfraList(file, columnArray, style, orgId);
    file.write(fileName, (err: any, done: any) => {
      if (err) {
        this.error(
          `exportInfrasCsv: orgID: ${orgId} ${
            err.statusCode || err.status || 500
          } Error: ${JSON.stringify(err)}`
        );
      } else {
        const file = this.validateFileName(fileName);

        res.contentType(
          "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
        );
        res.setHeader(
          "Content-disposition",
          "attachment;filename=" + fileName
        );
        res.setHeader("Access-Control-Expose-Headers", "Content-Disposition");
        res.download(file, fileName);
        setTimeout(
          () =>
            fs.unlink(file, (err: any) => {
              if (err) {
                console.log(err);
              } else {
                console.log("File deleted successfully");
              }
            }),
          30000
        );
      }
    });

    return res;
  } catch (error: any) {
    this.error(`exportInfrasCsv: Error: `,error);
    Util.throwInternalError(error);
  }
}







}
