import {authenticate, AuthenticationBindings} from "@loopback/authentication";
import {inject} from "@loopback/core";
import {repository} from "@loopback/repository";
import {
  del,
  get,
  HttpErrors,
  oas,
  param,
  post,
  put,
  requestBody,
  response,
  Response,
  RestBindings,
  SchemaObject,
  tags
} from "@loopback/rest";
import Ajv from "ajv";
import {APIClient, APIClientBindings, APIClientReq, TipBindings, TipRestAPI} from '../components';
import {CATEGORY_AP, CATEGORY_SWITCH, OPERATION_CUSTOM_CONFIG, OPERATION_VXLAN, STATUS_DEMO} from "../constants";
import {compareSpeedDuplex, NUMBER_OF_SSID} from '../global';
import {BaseLogger} from "../logging";
import {customConfigQueryProperty, deleteNetworkProperty, infraItemIdPathProperty, networkIDPathProperty, orgIdQueryProperty} from "../models";
import {
  vxLanConfigurationProperty,
  vxLanProperty,
} from "../models/approfile.constants";
import {
  AttachedNetworkRepository,
  InfraNetworkRepository,
  InfraPasswordRepository,
  InfrastructureRepository,
  InfraTypeRepository,
  InheritRepository,
  NetworkRepository,
  OrganizationRepository,
  ProfileRepository,
} from "../repositories";
import {InfraFunctionService, InfraProcessingService, NetworkService, OrgUtility, SwitchConfigService} from "../services";
import path from 'path';
var excel = require("excel4node");
const fs = require("fs");
const ajv = new Ajv();

function getWANStats(object: any, key: any) {
  // Convert target key to lower case for comparison
  const normalizedKey = key.toLowerCase();

  // Iterate over the object keys and compare them with the normalized key
  for (let originalKey in object) {
    if (originalKey.toLowerCase() === normalizedKey) {
      return object[originalKey];  // Return the value corresponding to the original key
    }
  }

  // If the key does not exist, return undefined or a default value
  return undefined;
}

export class InfrastructureController extends BaseLogger {
  constructor(
    @repository(InfrastructureRepository)
    public infrastructureRepository: InfrastructureRepository,
    @repository(OrganizationRepository)
    public organizationRepository: OrganizationRepository,
    @repository(NetworkRepository)
    public networkRepository: NetworkRepository,
    @repository(AttachedNetworkRepository)
    public attachedNetworkRepository: AttachedNetworkRepository,
    @repository(InfraNetworkRepository)
    public infraNetworkRepository: InfraNetworkRepository,
    @repository(ProfileRepository)
    public profileRepository: ProfileRepository,
    @repository(InheritRepository)
    public inheritRepository: InheritRepository,
    @repository(InfraTypeRepository)
    public infraTypeRepository: InfraTypeRepository,
    @repository(InfraPasswordRepository)
    public infraPasswordRepository: InfraPasswordRepository,
    @inject(TipBindings.REST_API) public tipService: TipRestAPI,
    @inject("services.org-service") private orgUtil: OrgUtility,
    @inject(APIClientBindings.CLIENT_REQ) private apiClientReq: APIClientReq,
    @inject("services.network-service") private networkService: NetworkService,
    @inject("services.infraprocessing-service") private infraProcessing: InfraProcessingService,
    @inject("services.function-service") private infraFunction: InfraFunctionService,
    @inject(RestBindings.Http.RESPONSE) protected response: Response,
    @inject(APIClientBindings.CLIENT) private apiClient: APIClient,
    @inject("services.switchconfig-service")
    private switchConfigService: SwitchConfigService,
    @inject(AuthenticationBindings.CURRENT_USER, {optional: true})
    private currentUser: IdentityContext = {} as IdentityContext
  ) {
    super({
      method: currentUser.method,
      identifier: `${currentUser?.tokenType} user:${currentUser?.identityId || "unknown"}`,
      url: currentUser.url,
      os: currentUser.os,
      browser: currentUser.browser,
    });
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
      if (header == "Description") {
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
        sheet.column(index + 1).setWidth(60);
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
          if (data[i]["Column Name"] == "InfraTypeId") {
            sheet.cell(rowIndex, columnIndex).string(value).style(wrapStyle);
          }
        } else if (typeof value === "number") {
          sheet.cell(rowIndex, columnIndex).number(value).style(style);
        }
      }
      rowIndex = rowIndex + 1;
    }
  }

  private validateFileName(fileName: string) {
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

  formatBytes(bytes: number): string {
    if (bytes === 0 || bytes == null) return "";

    const k = 1024; // use 1000 if you want decimal MB
    const sizes = ["B","KB", "MB", "GB", "TB"];
    const i = Math.floor(Math.log(bytes) / Math.log(k));
    const value = bytes / Math.pow(k, i);

    return `${value.toFixed(1)} ${sizes[i]}`;
  }

  formatRate(rateBps: number) {
    if (!rateBps) return "";

    const units = ["bps", "Kbps", "Mbps", "Gbps"];
    let unitIndex = 0;

    while (rateBps >= 1024 && unitIndex < units.length - 1) {
      rateBps /= 1024;
      unitIndex++;
    }

    return `${rateBps.toFixed(1)} ${units[unitIndex]}`;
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
      if (columnArray[i] == "Port") {
        obj["Column Name"] = "Port";
        obj["Description"] =
          "Identifier of the physical switch port (e.g Ethernet1- 1).";
      }
      if (columnArray[i] == "Status") {
        obj["Column Name"] = "Status";
        obj["Description"] =
          "The current status of the switch port (1.Connected, 2.Disconnected, 3.Warning).";
      }
      if (columnArray[i] == "Speed") {
        obj["Column Name"] = "Speed";
        obj["Description"] = "Current link speed of the port (e.g. 1 Gbps, 2.5 Gbps).";
      }
      if(columnArray[i] == "PoE"){
        obj["Column Name"] = "PoE";
        obj["Description"] = "Power over Ethernet usage — min (actual) and max (limit) power in watts."
      }
      if (columnArray[i] == "Native VLAN") {
        obj["Column Name"] = "Native VLAN";
        obj["Description"] =
          "Default VLAN used for untagged traffic on a Trunk port.";
      }
      if (columnArray[i] == "Trunk VLAN") {
        obj["Column Name"] = "Trunk VLAN";
        obj["Description"] =
          "Allowed VLANs on Trunk ports, shown as comma-separated VLAN IDs.";
      }
      if (columnArray[i] == "LLDP") {
        obj["Column Name"] = "LLDP";
        obj["Description"] =
          "Device details received via LLDP from the connected device";
      }
      if (columnArray[i] == "Rate Tx") {
        obj["Column Name"] = "Rate Tx";
        obj["Description"] =
          "Real-time transmitted traffic rate on the port.";
      }
      if (columnArray[i] == "Rate Rx") {
        obj["Column Name"] = "Rate Rx";
        obj["Description"] =
          "Real-time received traffic rate on the switch port (in Mbps or bps).";
      }
      if (columnArray[i] == "Packets Tx") {
        obj["Column Name"] = "Packets Tx";
        obj["Description"] =
          "Total number of packets transmitted on the port.";
      }
      if (columnArray[i] == "Packets Rx") {
        obj["Column Name"] = "Packets Rx";
        obj["Description"] =
          "Total number of packets received on the port.";
      }
      if (columnArray[i] == "Traffic Tx") {
        obj["Column Name"] = "Traffic Tx";
        obj["Description"] =
          "Total amount of data transmitted from the port.";
      }
      if (columnArray[i] == "Traffic Rx") {
        obj["Column Name"] = "Traffic Rx";
        obj["Description"] =
          "Total amount of data received by the port.";
      }
      if (columnArray[i] == "Drops Tx") {
        obj["Column Name"] = "Drops Tx";
        obj["Description"] =
          "Packets dropped during transmission due to congestion or errors";
      }
      if (columnArray[i] == "Drops Rx") {
        obj["Column Name"] = "Drops Rx";
        obj["Description"] =
          "Packets dropped during reception due to congestion or errors";
      }
      if (columnArray[i] == "Error Tx") {
        obj["Column Name"] = "Error Tx";
        obj["Description"] =
          "Transmission errors detected while sending packets.";
      }
      if (columnArray[i] == "Error Rx") {
        obj["Column Name"] = "Error Rx";
        obj["Description"] =
          "Reception errors detected while receiving packets.";
      }
      if (columnArray[i] == "STP State") {
        obj["Column Name"] = "STP State";
        obj["Description"] =
          "Current Spanning Tree Protocol status of the port (e.g., Forwarding, Discarding).";
      }
      if (columnArray[i] == "Role") {
        obj["Column Name"] = "Role";
        obj["Description"] =
          "STP-assigned function of the port within the network topology (e.g., Root, Designated, Alternate, Disabled).";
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


  @get("/infrastructure/{id}/vxlan")
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: {scopes: [PERMISSION.INFRA.VIEW], checkForVenue: true},
  })
  @response(200, {
    description: "AP Profile for an Infrastructure",
    content: {
      "application/json": {
        schema: {
          type: "object",
          properties: Util._objectWithoutProperties(
            vxLanConfigurationProperty,
            []
          ),
        },
      },
    },
  })
  async getInfraVxLAN(
    @param(infraItemIdPathProperty) id: number
  ): Promise<any> {
    const identId = this.currentUser?.identityId;

    try {
      this.info(`Params => infrastructure id: ${id}`);

      const infra = await this.infrastructureRepository.findOne({
        where: {infraItemId: id, isActive: true, status: {nin: ["demo"]}, enabled: true},
      });
      if (!infra) {
        this.error(`Error: No Infra ${id} found`);
        this.response.status(404);
        Util.throwCustomError(
          404,
          ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
          ErrorCode.INFRASTRUCTURE_NOT_FOUND
        );
      }
      const events = await this.orgUtil.verifyParent(infra?.orgId!);

      this.debug(`ValidateOrg result: ${events}`);

      if (!events) {
        this.error(`Error: ${ErrorMessage.INVALID_ORGANIZATION}`);
        this.response.status(403);
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION
        );
      }

      const orgData = await this.organizationRepository.findOne({
        where: {orgId: infra?.orgId, isActive: true},
      });

      if (!orgData?.vxLAN) {
        this.error(`Error: ${ErrorMessage.NOT_AUTHORIZED}`);
        this.response.status(403);
        Util.throwCustomError(
          403,
          ErrorMessage.NOT_AUTHORIZED,
          ErrorCode.NOT_AUTHORIZED
        );
      }

      this.orgUtil.verifyVenueLevel({
        venueId: infra?.venueId,
        sessionId: infra?.orgId,
      });

      return infra?.vxLanConfiguration ? infra.vxLanConfiguration : null;
    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @get("/infrastructure/{id}/radios")
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: {scopes: [PERMISSION.INFRA.VIEW], checkForVenue: true},
  })
  @response(200, {
    description: "AP Profile for an Infrastructure",
    content: {
      "application/json": {
        schema: {
          type: "object",
          properties: {
            "2G": {type: "boolean"},
            "5G": {type: "boolean"},
            "6G": {type: "boolean"},
          },
        },
      },
    },
  })
  async infraRadios(@param(infraItemIdPathProperty) id: number): Promise<any> {
    const identId = this.currentUser?.identityId;

    try {
      this.info(`Params => infrastructure id: ${id}`);

      const infra = await this.infrastructureRepository.findOne({
        where: {infraItemId: id, isActive: true, status: {nin: ["demo"]}, enabled: true},
      });
      if (!infra) {
        this.error(`Error: No Infra ${id} found`);
        this.response.status(404);
        Util.throwCustomError(
          404,
          ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
          ErrorCode.INFRASTRUCTURE_NOT_FOUND
        );
      }
      const events = await this.orgUtil.verifyParent(infra?.orgId!);

      this.debug(`ValidateOrg result: ${events}`);

      if (!events) {
        this.error(`Error: ${ErrorMessage.INVALID_ORGANIZATION}`);
        this.response.status(403);
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION
        );
      }
      this.orgUtil.verifyVenueLevel({
        venueId: infra?.venueId,
        sessionId: infra?.orgId,
      });

      const profileData: any = await this.profileRepository.findOne({
        where: {profileId: infra?.rfProfileId, isActive: true},
      });

      const responseObj = {} as any;
      let finalRespones = {} as any;

      profileData?.profileConfiguration.rfProfile.radios.map((radio: any) => {
        responseObj[radio.band] = radio.enable;
      });
      const sortedKeys = Object.keys(responseObj).sort();
      for (const key of sortedKeys) {
        finalRespones[key] = responseObj[key]
      }

      return finalRespones;
    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @put("/infrastructure/{id}/vxlan")
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: {scopes: [PERMISSION.INFRA.MANAGE], checkForVenue: true},
  })
  @response(204, {
    description: "VxLAN Updated for an Infrastructure",
    content: {
      "application/json": {
        schema: {
          type: "object",
          properties: Util._objectWithoutProperties(
            vxLanConfigurationProperty,
            []
          ),
        },
      },
    },
  })
  async updateAPofInfra(
    @param(infraItemIdPathProperty) id: number,
    @requestBody({
      description: "VxLAN for an Infrastructure",
      content: {
        "application/json": {
          schema: {
            type: "object",
            additionalProperties: false,
            required: ["reset"],
            properties: Util._objectWithProperties(vxLanConfigurationProperty, [
              "vxlan_evpn",
              "reset",
            ]) as SchemaObject,
          },
        },
      },
    })
    vxLAN: any
  ): Promise<any> {
    const identId = this.currentUser?.identityId;

    try {
      this.info(`Params => infrastructure id: ${id}`);

      const AP = await global.infraTypeCache.getInfraTypes(CATEGORY_AP);

      const infra = await this.infrastructureRepository.findOne({
        where: {
          infraItemId: id,
          isActive: true,
          infraTypeId: {inq: AP},
          status: {nin: [STATUS_DEMO]},
          enabled: true
        },
      });
      if (!infra) {
        this.error(`Error: No Infra ${id} found`);
        this.response.status(404);
        Util.throwCustomError(
          404,
          ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
          ErrorCode.INFRASTRUCTURE_NOT_FOUND
        );
      } else {
        const events = await this.orgUtil.verifyParent(infra?.orgId!, true);

        this.debug(`ValidateOrg result: ${events}`);

        if (!events) {
          this.error(`Error: ${ErrorMessage.INVALID_ORGANIZATION}`);
          this.response.status(403);
          Util.throwCustomError(
            403,
            ErrorMessage.INVALID_ORGANIZATION,
            ErrorCode.INVALID_ORGANIZATION
          );
        }

        const orgData = await this.organizationRepository.findOne({
          where: {orgId: infra?.orgId, isActive: true},
        });

        if (!orgData?.vxLAN) {
          this.error(`Error: ${ErrorMessage.NOT_AUTHORIZED}`);
          this.response.status(403);
          Util.throwCustomError(
            403,
            ErrorMessage.NOT_AUTHORIZED,
            ErrorCode.NOT_AUTHORIZED
          );
        }

        this.orgUtil.verifyVenueLevel({
          venueId: infra.venueId,
          sessionId: infra.orgId,
        });

        if (vxLAN.reset) {
          vxLAN = null;
        } else {
          delete vxLAN.reset;
          const validateVxLANService = ajv.compile(vxLanProperty);
          const validService = validateVxLANService(vxLAN.vxlan_evpn);

          if (!validService) {
            this.response.status(422);
            Util.throwCustomError(
              422,
              ErrorMessage.INVALID_VXLAN_BODY,
              ErrorCode.INVALID_VXLAN_BODY
            );
          }
        }


        infra.vxLanConfiguration = vxLAN;
        await this.infrastructureRepository.updateById(infra?.infraItemId, {
          vxLanConfiguration: vxLAN,
        });

        this.infraProcessing.updateInfrastructureConfiguration([infra], OPERATION_VXLAN, CATEGORY_AP, identId);
        return vxLAN;
      }
    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @authenticate({
    strategy: "auth0-jwt",
    options: {scopes: [PERMISSION.INFRA.VIEW], checkForVenue: true},
  })
  @tags("APIs")
  @get("/infrastructure/{id}/switchstatistics")
  @response(200, {
    description: "Get TIP Statistics of Switch Infrastructure",
    content: {
      "application/json": {
        schema: {
          title: "SwitchDetails",
          description: "Switch Infrastructure Details",
          type: "object",
          properties: {
            publicIp: {
              type: "string",
            },
            EthernetStatus: {
              type: "object",
            },
            devices: {
              type: "object",
            },
          },
        },
      },
    },
  })
  async getInfrastructureSwitchStatistics(
    @param(infraItemIdPathProperty) id: number,
    @param({
      name: 'columns',
      in: 'query',
      description: 'List of columns with comma seperated [Status, Traffic, Errors, Speed, LoopDetection, Native VLAN, Trunk VLAN, PoE, TxPackets, RxPackets, TxTraffic, RxTraffic, TxDrops, RxDrops, TxError, RxError, TxRate, RxRate ]',
      schema: {type: 'string'},
    })
    columns: string,
    @param({
      name: 'interval',
      in: 'query',
      description: 'Time interval in minutes [5,30,60,1440]',
      schema: {type: 'number', enum: [5, 30, 60, 1440], default: 5},
    })
    interval: number,
    @param({
      name: 'filter',
      in: 'query',
      description: 'filter',
      schema: {type: 'string', enum: ['All', 'Connected', 'POE', 'Errors'], default: 'All'},
    })
    filter: string,
    @param({
      name: 'search',
      in: 'query',
      description: 'Search by port name',
      schema: {type: 'string'},
    })
    search: string,
    @param({
      name: 'order',
      in: 'query',
      description: 'Sorting order',
      schema: {type: 'string', enum: ['DESC', 'ASC']},
    })
    order: string,
    @param({
      name: 'orderBy',
      in: 'query',
      description: 'Sorting key',
      schema: {type: 'string', enum: ['Port', 'Status', 'Speed', 'Native VLAN', 'Trunk VLAN', 'PoE', 'TxPackets', 'RxPackets', 'TxTraffic', 'RxTraffic', 'TxDrops', 'RxDrops', 'TxError', 'RxError', 'TxRate', 'RxRate']},
    })
    orderBy: string,
    @param({
      name: 'getCount',
      in: 'query',
      description: 'Get filter count',
      schema: {type: 'boolean', default: false},
    })
    getCount: boolean
  ): Promise<Object | undefined> {

    const identId = this.currentUser?.identityId;

    try {
      // interval = interval ? interval : 5;
      columns = columns ? columns : 'Port,Status';
      filter = filter ? filter : 'All';
      search = search ? search.trim().toLowerCase() : search
      orderBy = orderBy ? orderBy : 'Port';
      order = order ? order : 'ASC';
      getCount = getCount ? getCount : false;
      var tempEthernetObj = {} as any;

      this.info(`Params => id: ${id}`);

      const response = await this.infrastructureRepository.findOne({
        where: {infraItemId: id, isActive: true, enabled: true},
      });
      this.debug(`infraRepo findOne response: ${JSON.stringify(response)}`);

      if (!response) {
        this.error(`Error: ${ErrorMessage.INFRASTRUCTURE_NOT_FOUND}`);
        this.response.status(404);
        Util.throwCustomError(
          404,
          ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
          ErrorCode.INFRASTRUCTURE_NOT_FOUND
        );
      }

      if(!response?.macAddress){
        this.error(`Error: Shell Infrastructure ${id} found`);
        this.response.status(404);
        Util.throwCustomError(
          404,
          ErrorMessage.SHELL_STATISTICS,
          ErrorCode.SHELL_STATISTICS
        );
      }

      const switchTypes = await global.infraTypeCache.getInfraTypes(
        CATEGORY_SWITCH
      );

      if (!switchTypes.includes(response?.infraTypeId)) {
        this.error(
          `infraItemId: ${id} Error: ${ErrorMessage.SWITCH_OPERATION}`
        );
        this.response.status(403);
        Util.throwCustomError(
          403,
          ErrorMessage.SWITCH_OPERATION,
          ErrorCode.SWITCH_OPERATION
        );
      }

      const validateOrg = await this.orgUtil.verifyParent(
        response?.orgId ? response?.orgId : -1
      );
      this.orgUtil.verifyVenueLevel({
        venueId: response?.venueId,
        sessionId: response?.orgId,
      });
      this.debug(`ValidateOrg result: ${validateOrg}`);
      if (!validateOrg) {
        this.error(`Error: ${ErrorMessage.INVALID_ORGANIZATION}`);
        this.response.status(403);
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION
        );
      }

      const inheritRes = await this.inheritRepository.findOne({where: {infraItemId: id}});

      const profileRes: any = await this.profileRepository.findById(response?.switchProfileId);


      var queryparams = `?orgId=${response?.orgId}&columns=${columns}`
      if(interval){
        queryparams += `&interval=${interval}`
      }
      console.log("queryparams", queryparams)

      // for switch overview page
      if (!interval) {
        columns = `Port, Status, Speed, Native VLAN, Trunk VLAN, Traffic, Errors, PoE`
     //   queryparams = `?orgId=${response?.orgId}&columns=${columns}`
      }

      const portStats = await this.apiClient.interMicroServiceCall({method: 'GET', url: `${process.env.TELEMETRY_URL}/infrastructure/${response?.macAddress}/port-statistics` + queryparams})

      if(portStats.error){
        this.error(`Error: `,portStats.error);
      }else{
        this.info(`Port statistics response for switch: ${JSON.stringify(portStats.data)}`);
      }

      if (inheritRes != null && profileRes != null) {
        const typeId = response?.infraTypeId as any;
        const prfConfig =
          profileRes?.profileConfiguration.switchProfile.switchModels[typeId];

        var buildConf = await this.switchConfigService.mergeConfiguration(
          inheritRes?.inheritConfiguration,
          prfConfig,
          identId
        );

        this.info(`Port statistics config response for switch: ${JSON.stringify(buildConf)}`);

        var portsConfig = buildConf?.portsConfiguration;
      }

      let infraTypeRes: any = await this.infraTypeRepository.findById(response?.infraTypeId);
      let uplinkPorts = [] as any;
      let uplinkData = infraTypeRes?.ports?.Uplink as any;
      uplinkData?.map((port: any) => {
        uplinkPorts.push(port.portNumber)
      })

      var data = {} as any;
      var tipResponse = portStats.data;
      var finalResponse = {
        EthernetStatus: {},
        devices: {},
        downstream:{}
      } as any;
      var lldp = {} as any;
      var load = {} as any;

      if (!portStats.error) {
        if (tipResponse["linkState"]) {
          if (tipResponse["linkState"].upstream) {
            for (let key in tipResponse["linkState"].upstream) {

              data[key] = {} as any;
              data[key]['key'] = key;

              let connectedStatus =
                tipResponse["linkState"].upstream[key].carrier;

              if (connectedStatus) {

                //if (columns?.includes('Status') || filter == 'Connected') {
                data[key]['status'] = "Connected"
                //}

                //if (columns?.includes('Speed')) {
                data[key]['speed'] = tipResponse["linkState"].upstream[key].speed,
                  data[key]['duplex'] = tipResponse["linkState"].upstream[key].duplex
                //}
              } else {
                //if (columns?.includes('Status') || filter == 'Connected') {
                data[key]['status'] = "Disconnected"
                //}
                //if (columns?.includes('Speed')) {
                data[key]['speed'] = null;
                data[key]['duplex'] = null;
                //}
              }

              if (tipResponse["linkState"].upstream[key]["transceiver-info"]) {
                let sfpData = tipResponse["linkState"].upstream[key]["transceiver-info"];
                if (sfpData != undefined) {
                  data[key]['vendorName'] = sfpData["vendor-name"] || '';
                  data[key]['partNumber'] = sfpData["part-number"] || 0;
                  data[key]['temperature'] = sfpData["temperature"] ? parseFloat(parseFloat(sfpData["temperature"]).toFixed(2)) : 0;
                  data[key]['rxPower'] = sfpData["rx-optical-power"] ? parseFloat(parseFloat(sfpData["rx-optical-power"]).toFixed(2)) : 0;
                  data[key]['txPower'] = sfpData["tx-optical-power"] ? parseFloat(parseFloat(sfpData["tx-optical-power"]).toFixed(2)) : 0;
                }
              }

              const portConfigData = portsConfig[key];
              data[key]['name'] = portConfigData?.name || null;
              data[key]['portNumber'] = parseInt(key.split('Ethernet')[1]) + 1;

              if (columns?.includes('Native VLAN')) {
                data[key]['nativeVLAN'] = null;
                if (portConfigData.vlan == undefined || portConfigData.vlan['inherit'] == true) {
                  if (portConfigData.vlanProfileValue) {
                    data[key]['nativeVLAN'] = portConfigData.vlanProfileValue['untaggedVlan'] || null;
                  }
                } else if (portConfigData.vlan['inherit'] == undefined || portConfigData.vlan['inherit'] == false) {
                  data[key]['nativeVLAN'] = portConfigData.vlan['untaggedVlan'] || null;
                }
              }

              if (columns?.includes('Trunk VLAN')) {
                data[key]['trunkVLAN'] = null;
                if (portConfigData.vlan == undefined || portConfigData.vlan['inherit'] == true) {
                  if (portConfigData.vlanProfileValue && portConfigData.vlanProfileValue['mode'] == 'Trunk') {
                    data[key]['trunkVLAN'] = portConfigData.vlanProfileValue['taggedVlans'] || null;
                  }
                } else if (portConfigData.vlan['inherit'] == undefined || portConfigData.vlan['inherit'] == false) {
                  if (portConfigData.vlan['mode'] == 'Trunk') {
                    data[key]['trunkVLAN'] = portConfigData.vlan['taggedVlans'] || null;
                  }
                }
              }

              const portData = portStats?.data?.portsData?.find((item: any) => item.port === key.toLowerCase())
            // console.log("portData", portData)
              data[key]['isUplinkPort'] = portData?.isUplinkPort || false;

              if (columns?.includes('PoE') || filter == 'POE') {data[key]['poe'] = portData?.PoE != undefined ? parseFloat(parseFloat(portData?.PoE).toFixed(2)) : null}
              if (columns?.includes('TxTraffic')) {data[key]['txTraffic'] = portData?.txTraffic != undefined ? parseInt(portData?.txTraffic) : null}
              if (columns?.includes('RxTraffic')) {data[key]['rxTraffic'] = portData?.rxTraffic != undefined ? parseInt(portData?.rxTraffic) : null}
              if (columns?.includes('TxDrops') || filter == 'Errors') {data[key]['txDropped'] = portData?.txDropped != undefined ? parseInt(portData?.txDropped) : null}
              if (columns?.includes('RxDrops') || filter == 'Errors') {data[key]['rxDropped'] = portData?.rxDropped != undefined ? parseInt(portData?.rxDropped) : null}
              if (columns?.includes('TxError') || filter == 'Errors') {data[key]['txError'] = portData?.txError != undefined ? parseInt(portData?.txError) : null}
              if (columns?.includes('RxError') || filter == 'Errors') {data[key]['rxError'] = portData?.rxError != undefined ? parseInt(portData?.rxError) : null}
              if (columns?.includes('TxPackets')) {data[key]['txPackets'] = portData?.txPackets != undefined ? parseInt(portData?.txPackets) : null}
              if (columns?.includes('RxPackets')) {data[key]['rxPackets'] = portData?.rxPackets != undefined ? parseInt(portData?.rxPackets) : null}
              if (columns?.includes('TxRate')) {data[key]['txRate'] = portData?.txRate != undefined ? portData?.txRate : null}
              if (columns?.includes('RxRate')) {data[key]['rxRate'] = portData?.rxRate != undefined ? portData?.rxRate : null}
              if (columns?.includes('Traffic')) {data[key]['traffic'] = portData?.traffic != undefined ? portData?.traffic : null}
              if (columns?.includes('Errors')) {data[key]['errors'] = portData?.errors != undefined ? portData?.errors : null}
              if (columns?.includes('LoopDetection')) {data[key]['loopDetection'] = portData?.loopDetection != undefined ? portData?.loopDetection : null}
            }
          }
        }

        if (tipResponse["lldpPeers"]) {
          if (tipResponse["lldpPeers"].upstream) {
            for (let key in tipResponse["lldpPeers"].upstream) {
              load[key] = tipResponse["lldpPeers"].upstream[key];
            }
          }
        }

        if (tipResponse["lldpPeers"]) {
          if (tipResponse["lldpPeers"].downstream) {
            for (let key in tipResponse["lldpPeers"].downstream) {
              lldp[key] = tipResponse["lldpPeers"].downstream[key];
            }
          }
        }

        if (tipResponse["publicIp"]) {
          finalResponse.publicIp = tipResponse["publicIp"];
        } else {
          finalResponse.publicIp = "Unavailable";
        }

        // Inline helper to reset port stats
        const resetPortStats = (data: any, key: string, columns: string[]) => {
          columns = columns.map(col => col.trim());
          if (columns?.includes('TxPackets')) {data[key]['txPackets'] = 0}
          if (columns?.includes('RxPackets')) {data[key]['rxPackets'] = 0}
          if (columns?.includes('TxRate')) {data[key]['txRate'] = 0}
          if (columns?.includes('RxRate')) {data[key]['rxRate'] = 0}
          if (columns?.includes('TxTraffic')) {data[key]['txTraffic'] = 0}
          if (columns?.includes('RxTraffic')) {data[key]['rxTraffic'] = 0}
          if (columns?.includes('TxDrops')) {data[key]['txDropped'] = 0}
          if (columns?.includes('RxDrops')) {data[key]['rxDropped'] = 0}
          if (columns?.includes('TxError')) {data[key]['txError'] = 0}
          if (columns?.includes('RxError')) {data[key]['rxError'] = 0}
          if (columns?.includes('PoE')) {data[key]['poe'] = 0}
          if (columns?.includes('Traffic')) {data[key]['traffic'] = []}
          if (columns?.includes('Errors')) {data[key]['errors'] = []}
          if (columns?.includes('LoopDetection')) {data[key]['loopDetection'] = {}}
        };

        let conf: any = response?.configuration;

        if (conf?.ethernet) {
          conf.ethernet.map((eth: any) => {
            let obj = {
              name: eth["select-ports"][0],
              status: eth.enabled,
              speed: eth.speed ? eth.speed : "Auto",
              duplex: eth.duplex ? eth.duplex : "Auto",
            };

            for (let key in data) {
              if (obj.name == key) {
                if (obj.status == false) {
                  data[key].status = "Blocked";
                  resetPortStats(data, key, columns.split(','));
                } else if (data[key].status == "Disconnected") {
                  data[key].status = "Disconnected";
                  resetPortStats(data, key, columns.split(','));
                } else if (obj.speed == "Auto") {
                  if (
                    data[key].status == "Connected" &&
                    (data[key].speed < compareSpeedDuplex.speed ||
                      data[key].duplex != compareSpeedDuplex.duplex)
                    && !uplinkPorts?.includes(data[key].portNumber)
                  ) {
                    data[key].status = "Warning";
                    let speedValue = `${compareSpeedDuplex.speed / 1000} Gbps`
                    if (compareSpeedDuplex.speed < 1000) {
                      speedValue = `${compareSpeedDuplex.speed} Mbps`
                    }
                    if (data[key].speed < compareSpeedDuplex.speed && data[key].duplex != compareSpeedDuplex.duplex) {
                      data[key]['warningReason'] = `Operational speed is less than ${speedValue} and duplex is not ${compareSpeedDuplex.duplex}`
                    } else if (data[key].speed < compareSpeedDuplex.speed) {
                      data[key]['warningReason'] = `Operational speed is less than ${speedValue}`
                    } else if (data[key].duplex != compareSpeedDuplex.duplex) {
                      data[key]['warningReason'] = `Operational duplex is not ${compareSpeedDuplex.duplex}`
                    }
                  } else {
                    data[key].status = "Connected";
                  }
                } else if (
                  data[key].status == "Connected" &&
                  (data[key].speed < obj.speed ||
                    data[key].duplex != obj.duplex)
                  && !uplinkPorts?.includes(data[key].portNumber)
                ) {
                  data[key].status = "Warning";
                  let speedValue = `${obj.speed / 1000} Gbps`
                  if (obj.speed < 1000) {
                    speedValue = `${obj.speed} Mbps`
                  }
                  if (data[key].speed < obj.speed && data[key].duplex != obj.duplex) {
                    data[key]['warningReason'] = `Operational speed is less than ${speedValue} and duplex is not ${obj.duplex}`
                  } else if (data[key].speed < obj.speed) {
                    data[key]['warningReason'] = `Operational speed is less than ${speedValue}`
                  } else if (data[key].duplex != obj.duplex) {
                    data[key]['warningReason'] = `Operational duplex is not ${obj.duplex}`
                  }
                } else {
                  data[key].status = "Connected";
                }

                if (!interval && data[key].status == "Disconnected") {
                  data[key].poe = 0;
                }
              }
            }
          });
        }

        finalResponse.EthernetStatus = data;
        finalResponse.devices = load;
        finalResponse.downstream = lldp;
        tempEthernetObj = data;

        if (filter != 'All') {
          finalResponse.EthernetStatus = Object.fromEntries(
            Object.entries(finalResponse.EthernetStatus).filter(([key, value]) => {
              const port = value as any;
              if (filter == 'Connected') return port.status === "Connected"
              if (filter == 'POE') return port.poe > 0
              if (filter == 'Errors') return (port.txError > 0 || port.rxError > 0 || port.txDropped > 0 || port.rxDropped > 0)
            }
            )
          );
        }

        if (search) {
          const isNumericSearch = /^\d+$/.test(search);
          const searchNumber = parseInt(search, 10);

          const sortedEntries = Object.entries(finalResponse.EthernetStatus).sort(([keyA, valueA], [keyB, valueB]) => {
            const numA = (valueA as any).portNumber;
            const numB = (valueB as any).portNumber;
            return numA - numB;
          });

          let foundNext = false;
          finalResponse.EthernetStatus = Object.fromEntries(
            sortedEntries.filter(([key, value]) => {
              const portName = (value as any).name?.toLowerCase();
              const portNumber = (value as any).portNumber;

              if (isNumericSearch) {
                if (portName && portName.includes(search)) {
                  return true;
                }

                if (portNumber !== null) {
                  if (portNumber === searchNumber || (!foundNext && portNumber > searchNumber)) {
                    foundNext = true;
                    return true;
                  }
                }

                return false;
              } else {
                return portName?.includes(search.toLowerCase());
              }
            })
          );
        }

        finalResponse.EthernetStatus = this.switchConfigService.sortEthernetStatus(orderBy, order, finalResponse.EthernetStatus);

        let index = 0;
        Object.entries(finalResponse.EthernetStatus).forEach(([key, value]) => {
          (value as any)['index'] = index;
          index++;
        });

        if (getCount == true) {
          var count = {
            "All": Object.keys(finalResponse.EthernetStatus)?.length ? Object.keys(finalResponse.EthernetStatus)?.length : 0,
            "Connected": 0,
            "POE": 0,
            "Errors": 0
          }

          Object.entries(finalResponse.EthernetStatus).forEach(([key, value]) => {
            const port = value as any;
            if (port.status === "Connected") count.Connected++;
            if (port.poe > 0) count.POE++;
            if (port.txError > 0 || port.rxError > 0 || port.txDropped > 0 || port.rxDropped > 0) count.Errors++;
          });

          finalResponse.count = count;
        }
      }
      return finalResponse;
    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @get("/infrastructure/{id}/ports")
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: {scopes: [PERMISSION.INFRA.VIEW], checkForVenue: true},
  })
  @response(200, {
    description: "AP Profile for an Infrastructure",
    content: {
      "application/json": {
        schema: {
          type: "object",
          properties: {
            uplinkPort: {type: "object"},
            downlinkPort: {type: "object"},
          },
        },
      },
    },
  })
  async portStatusOfAP(
    @param(infraItemIdPathProperty) id: number
  ): Promise<any> {
    const identId = this.currentUser?.identityId;

    try {
      this.info(`Params => infrastructure id: ${id}`);

      const AP = await global.infraTypeCache.getInfraTypes(CATEGORY_AP);

      const infra = await this.infrastructureRepository.findOne({
        where: {
          infraItemId: id,
          isActive: true,
          enabled: true
        },
      });
      if (!infra) {
        this.error(`Error: No Infra ${id} found`);
        this.response.status(404);
        Util.throwCustomError(
          404,
          ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
          ErrorCode.INFRASTRUCTURE_NOT_FOUND
        );
      }

      if(!infra?.macAddress){
        this.error(`Error: Shell Infrastructure ${id} found`);
        this.response.status(404);
        Util.throwCustomError(
          404,
          ErrorMessage.SHELL_STATISTICS,
          ErrorCode.SHELL_STATISTICS
        );
      }

      if (!AP.includes(infra?.infraTypeId)) {
        this.error(
          `infraItemId: ${id} Error: ${ErrorMessage.AP_OPERATION}`
        );
        this.response.status(404);
        Util.throwCustomError(
          403,
          ErrorMessage.AP_OPERATION,
          ErrorCode.AP_OPERATION
        );
      }

      const events = await Promise.all([
        global.infraTypeCache.get(infra?.infraTypeId || 0), //this.infraTypeRepository.findOne({where: {infraTypeId: infra?.infraTypeId}}),
        this.orgUtil.verifyParent(infra?.orgId!),
      ]);

      this.debug(`ValidateOrg result: ${events[1]}`);

      if (!events[1]) {
        this.error(`Error: ${ErrorMessage.INVALID_ORGANIZATION}`);
        this.response.status(403);
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION
        );
      }

      if (!events[0]) {
        this.error(`Error: ${ErrorMessage.INFRATYPE_NOT_FOUND}`);
        this.response.status(404);
        Util.throwCustomError(
          404,
          ErrorMessage.INFRATYPE_NOT_FOUND,
          ErrorCode.INFRATYPE_NOT_FOUND
        );
      }

      this.orgUtil.verifyVenueLevel({
        venueId: infra?.venueId,
        sessionId: infra?.orgId,
      });

      var queryparams = `?orgId=${infra?.orgId}`

      const stats = await this.apiClient.interMicroServiceCall({method: 'GET', url: `${process.env.TELEMETRY_URL}/infrastructure/${infra?.macAddress}/port-statistics`+queryparams})

      this.info(`Response of Telemetry => ${JSON.stringify(stats)}`);

      var tipResponse = stats.data;
      var uplinkPort = {} as any;

      var downlinkPort = {} as any;
      var lldpInformation = {} as any;
      var lldpWanInfo = [] as any;
      var lldpLanInfo = {} as any;


      var maxSpeed = 0;
      var upLinkMaxSpeed = 0;
      if (events[0]?.ports["LAN"].length > 0) {
        maxSpeed = events[0]?.ports["LAN"][0]["Speed"];
      }

      if (events[0]?.ports["Uplink"].length > 0) {
        upLinkMaxSpeed = events[0]?.ports["Uplink"][0]["Speed"];
      }

      if (tipResponse["linkState"]) {
        if (
          tipResponse["linkState"].upstream &&
          events[0]?.ports["Uplink"].length > 0
        ) {
          let i = 1;
          for (let key in tipResponse["linkState"].upstream) {
            let connectedStatus =
              tipResponse["linkState"].upstream[key].carrier;

            if (connectedStatus) {
              uplinkPort[`WAN${i}`] = {
                status: "Connected",
                speed: tipResponse["linkState"].upstream[key].speed,
                duplex: tipResponse["linkState"].upstream[key].duplex,
              };
            } else {
              uplinkPort[`WAN${i}`] = {
                status: "Disconnected",
              };
            }

            i++;
          }
        }

        if (
          tipResponse["linkState"].downstream &&
          events[0]?.ports["LAN"].length > 0
        ) {
          let i = 1;
          for (let key in tipResponse["linkState"].downstream) {
            let connectedStatus =
              tipResponse["linkState"].downstream[key].carrier;

            if (connectedStatus) {
              downlinkPort[`LAN${i}`] = {
                status: "Connected",
                speed: tipResponse["linkState"].downstream[key].speed,
                duplex: tipResponse["linkState"].downstream[key].duplex,
              };
            } else {
              downlinkPort[`LAN${i}`] = {
                status: "Disconnected",
              };
            }

            i++;
          }
        }
      }

      let conf: any = infra?.configuration;
      var ports = [] as any;

      if (Object.keys(downlinkPort).length == 1) {
        downlinkPort["LAN"] = downlinkPort["LAN1"];
        delete downlinkPort["LAN1"];
      }

      if (conf?.ethernet) {
        conf.ethernet.map((eth: any) => {
          let obj = {
            name: eth["select-ports"][0],
            status: eth.enabled,
            speed: eth.speed ? eth.speed : "Auto",
            duplex: eth.duplex ? eth.duplex : "Auto",
          };

          for (let key in downlinkPort) {
            if (obj.name == key || (obj.name == "LAN1" && key == "LAN")) {
              if (obj.status == false) {
                downlinkPort[key].status = "Blocked";
              } else if (downlinkPort[key].status == "Disconnected") {
                downlinkPort[key].status = "Disconnected";
              } else if (obj.speed == "Auto") {
                if (
                  downlinkPort[key].status == "Connected" &&
                  (downlinkPort[key].speed < compareSpeedDuplex.speed ||
                    downlinkPort[key].duplex != compareSpeedDuplex.duplex)
                ) {
                  downlinkPort[key].status = "Warning";
                } else {
                  downlinkPort[key].status = "Connected";
                }
              } else if (
                downlinkPort[key].status == "Connected" &&
                (downlinkPort[key].speed < obj.speed ||
                  downlinkPort[key].duplex != obj.duplex)
              ) {
                downlinkPort[key].status = "Warning";
              } else {
                downlinkPort[key].status = "Connected";
              }
            }
          }
        });
      }

      if (conf.services.lldp) {
        lldpInformation = conf.services.lldp;
      }

      for (let key in uplinkPort) {
        if (
          uplinkPort[key].status == "Connected" &&
          (uplinkPort[key].speed < compareSpeedDuplex.speed ||
            uplinkPort[key].duplex != compareSpeedDuplex.duplex)
        ) {
          uplinkPort[key].status = "Warning";
        }
      }

      if (tipResponse["lldpPeers"]) {
        if (tipResponse["lldpPeers"].upstream) {

          lldpWanInfo = getWANStats(tipResponse["lldpPeers"].upstream, "WAN");
        }
      }

      if (tipResponse["lldpPeers"]) {
        if (tipResponse["lldpPeers"]?.downstream) {
          for (let key in tipResponse["lldpPeers"]?.downstream) {
            lldpLanInfo[key] = tipResponse["lldpPeers"]?.downstream[key];
          }
        }
      }

      return {uplinkPort, downlinkPort, lldpInformation, lldpWanInfo, lldpLanInfo};
    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @authenticate({
    strategy: "auth0-jwt",
    options: {scopes: [PERMISSION.NETWORK.MANAGE], checkForVenue: true},
  })
  @tags("APIs")
  @put("/infrastructure/{id}/network/{networkId}")
  @response(204, {
    description: "Add Network to an Infrastructure",
  })
  async addNetworkToInfra(
    @param(infraItemIdPathProperty) id: number,
    @param(networkIDPathProperty) networkId: number,
    @param(orgIdQueryProperty) orgId: number
  ): Promise<any> {
    const identId = this.currentUser?.identityId;

    try {
      this.info(`Request Body InfraItemId : ${id} NetworkId : ${networkId} orgId: ${orgId}`);

      var presentCheck = await Promise.all([
        this.infrastructureRepository.findOne({
          where: {infraItemId: id, isActive: true, orgId: orgId, enabled: true},
        }),
        this.networkRepository.findOne({
          where: {networkId: networkId, isActive: true, orgId: orgId},
        }),
      ]);

      if (!presentCheck[0]) {
        this.error(`Error: Infrastructure is not present in the system`);
        this.response.status(404);
        Util.throwCustomError(
          404,
          ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
          ErrorCode.INFRASTRUCTURE_NOT_FOUND
        );
      }

      if (!presentCheck[1]) {
        this.error(`Error:  Network is not present in the system`);
        this.response.status(404);
        Util.throwCustomError(
          404,
          ErrorMessage.NETWORK_NOT_FOUND,
          ErrorCode.NETWORK_NOT_FOUND
        );
      }

      const networkAttached = await Promise.all([
        this.attachedNetworkRepository.findOne({
          where: {networkId: networkId, venueId: presentCheck[0]?.venueId},
        }),
        this.attachedNetworkRepository.find({
          where: {venueId: presentCheck[0]?.venueId},
        }),
        this.infraNetworkRepository.findOne({
          where: {infraItemId: id, networkId: networkId}
        }),
        this.infraNetworkRepository.find({
          where: {infraItemId: id}
        })
      ]);

      if (networkAttached[0]) {
        this.error(
          `Venue ${presentCheck[0]?.venueId} already attached to network`
        );
        this.response.status(403);
        Util.throwCustomError(
          409,
          ErrorMessage.VENUE_ATTACH_NETWORK,
          ErrorCode.VENUE_ATTACH_NETWORK
        );
      }

      if (networkAttached[2]) {
        this.error(
          `Infra ${id} already attached to network`
        );
        this.response.status(403);
        Util.throwCustomError(
          409,
          ErrorMessage.INFRA_ATTACH_NETWORK,
          ErrorCode.INFRA_ATTACH_NETWORK
        );
      }

      if ((networkAttached[1].length + networkAttached[3].length + 1) > NUMBER_OF_SSID) {
        this.response.status(405);
        Util.throwCustomError(
          405,
          ErrorMessage.MAXIMUM_NETWORK_ATTACHED_AP + (presentCheck[0]?.infraDisplayName),
          ErrorCode.MAXIMUM_NETWORK_ATTACHED_AP
        );
      }

      const validateOrg = await this.orgUtil.verifyParent(orgId, true);

      this.orgUtil.verifyVenueLevel({
        venueId: presentCheck[0]?.venueId,
        sessionId: orgId,
      });

      if (!validateOrg) {
        this.error(`Org Validate : ${ErrorMessage.INVALID_ORGANIZATION}`);
        this.response.status(403);
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION
        );
      }

      await this.networkService.unassignSameNetwork([], orgId, presentCheck[1]?.networkName, networkId, [id], identId);

      this.infraProcessing.createNetworkProcess([id], [], networkId, identId);
    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @authenticate({
    strategy: "auth0-jwt",
    options: {scopes: [PERMISSION.NETWORK.MANAGE], checkForVenue: true},
  })
  @tags("APIs")
  @del("/infrastructure/{id}/network/{networkId}")
  @response(201, {
    description: "Remove Network from an Infrastructure",
  })
  async deleteNetworkFromInfra(
    @param(infraItemIdPathProperty) id: number,
    @param(networkIDPathProperty) networkId: number,
    @param(orgIdQueryProperty) orgId: number,
    @param(deleteNetworkProperty) deleteNetwork: boolean,
  ): Promise<any> {
    const identId = this.currentUser?.identityId;

    try {
      this.info(`Request Body InfraItemId : ${id} NetworkId : ${networkId} orgId: ${orgId}`);

      deleteNetwork = deleteNetwork ? deleteNetwork : deleteNetworkProperty.schema.default;

      var presentCheck = await Promise.all([
        this.infrastructureRepository.findOne({
          where: {infraItemId: id, isActive: true, orgId: orgId, enabled: true},
        }),
        this.networkRepository.findOne({
          where: {networkId: networkId, isActive: true, orgId: orgId},
        }),
      ]);

      if (!presentCheck[0]) {
        this.error(`Error: Infrastructure is not present in the system`);
        this.response.status(404);
        Util.throwCustomError(
          404,
          ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
          ErrorCode.INFRASTRUCTURE_NOT_FOUND
        );
      }

      if (!presentCheck[1]) {
        this.error(`Error:  Network is not present in the system`);
        this.response.status(404);
        Util.throwCustomError(
          404,
          ErrorMessage.NETWORK_NOT_FOUND,
          ErrorCode.NETWORK_NOT_FOUND
        );
      }

      const networkAttached = await this.infraNetworkRepository.findOne({where: {infraItemId: id, networkId: networkId}});

      if (!networkAttached) {
        this.error(
          `Infra ${id} already dettached from network`
        );
        this.response.status(403);
        Util.throwCustomError(
          409,
          ErrorMessage.INFRA_REMOVE_NETWORK,
          ErrorCode.INFRA_REMOVE_NETWORK
        );
      }

      const validateOrg = await this.orgUtil.verifyParent(
        orgId, true
      );
      this.orgUtil.verifyVenueLevel({
        venueId: presentCheck[0]?.venueId,
        sessionId: orgId,
      });

      if (!validateOrg) {
        this.error(`Org Validate : ${ErrorMessage.INVALID_ORGANIZATION}`);
        this.response.status(403);
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION
        );
      }

      this.infraProcessing.deleteNetworkProcess([id], [], networkId, identId);

      if (deleteNetwork) {
        await this.networkRepository.updateById(networkId, {isActive: false});
      }

    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @authenticate({
    strategy: "auth0-jwt",
    options: {scopes: [PERMISSION.NETWORK.MANAGE], checkForVenue: true},
  })
  @tags("APIs")
  @put("/infrastructure/{id}/networkvalidation")
  @response(204, {
    description: "Add Validation Network to an Infrastructure",
    content: {
      "application/json": {
        schema: {
          title: "ValidationResponse",
          description: "Validation Response",
          type: "object",
          additionalProperties: false,
          properties: {
            networkId: {type: "integer"}
          },
        },
      },
    },
  })
  async ValidationInfraAdd(
    @param(infraItemIdPathProperty) id: number,
    @param(orgIdQueryProperty) orgId: number
  ): Promise<any> {
    const identId = this.currentUser?.identityId;

    try {
      this.info(`Request Body InfraItemId : ${id} orgId: ${orgId}`);

      var infraData = await this.infrastructureRepository.findOne(
        {
          where: {infraItemId: id, isActive: true, orgId: orgId, status: {nin: [STATUS_DEMO]}, enabled: true}
        }
      )

      if (!infraData) {
        this.error(`Error: Infrastructure is not present in the system`);
        this.response.status(404);
        Util.throwCustomError(
          404,
          ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
          ErrorCode.INFRASTRUCTURE_NOT_FOUND
        );
      }

      if(!infraData?.macAddress){
        this.error(`Error: Shell Infrastructure ${id} found`);
        this.response.status(404);
        Util.throwCustomError(
          404,
          ErrorMessage.INVALID_SHELL_OPERATION,
          ErrorCode.INVALID_SHELL_OPERATION
        );
      }

      const networkAttached = await Promise.all([
        this.attachedNetworkRepository.find({
          where: {venueId: infraData?.venueId},
        }),
        this.infraNetworkRepository.find({
          where: {infraItemId: id}
        })
      ]);

      if ((networkAttached[0].length + networkAttached[1].length + 1) > NUMBER_OF_SSID) {
        this.response.status(405);
        Util.throwCustomError(
          405,
          ErrorMessage.MAXIMUM_NETWORK_ATTACHED_AP + (infraData?.infraDisplayName),
          ErrorCode.MAXIMUM_NETWORK_ATTACHED_AP
        );
      }

      const validateOrg = await this.orgUtil.verifyParent(orgId, true);

      this.orgUtil.verifyVenueLevel({
        venueId: infraData?.venueId,
        sessionId: orgId,
      });

      if (!validateOrg) {
        this.error(`Org Validate : ${ErrorMessage.INVALID_ORGANIZATION}`);
        this.response.status(403);
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION
        );
      }

      let networkObj = {
        networkName: `ValidationNet-${infraData?.macAddress}`,
        configuration: {
          "name": `ValidationNet-${infraData?.macAddress}`,
          "clientIsolation": "OFF",
          "description": "Test Network For Validation Flow",
          "hidden": false,
          "password": "abcd1234",
          "securityType": "WPA2",
          "networkTypeId": 1,
          "wifiBands": [
            "2G",
            "5G"
          ],
          "stickySteer": true,
          "ieee80211k": {
            "neighbor-reports": {
              "enable": true,
              "band-config": {
                "2G": {
                  "max-neighbors": 21,
                  "include-self": true,
                  "include-bands": {
                    "0": "5G",
                    "1": "2G"
                  }
                },
                "5G": {
                  "max-neighbors": 21,
                  "include-self": true,
                  "include-bands": {
                    "0": "5G",
                    "1": "6G"
                  }
                },
                "6G": {
                  "max-neighbors": 21,
                  "include-self": true,
                  "include-bands": {
                    "0": "6G",
                    "1": "5G"
                  }
                }
              }
            }
          }
        },
        networkTypeId: 1,
        orgId: orgId,
        description: "Test Network For Validation Flow",
      };

      const networkData = await this.networkRepository.create(networkObj);

      await this.networkService.unassignSameNetwork([], orgId, networkData.networkName, networkData.networkId, [id], identId);

      const networkValidationResult = await this.infraProcessing.createValidationNetwork(infraData, networkData.networkId, identId);

      let response = {
        networkId: networkData.networkId,
      }

      if (!networkValidationResult) {
        response.networkId = 0;
        await Promise.all([
          this.networkRepository.updateById(networkData.networkId, {isActive: false}),
          this.infraNetworkRepository.deleteAll({networkId: networkData.networkId})
        ])
      }

      return response;

    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @get("/infrastructure/{id}/maverickpassword")
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: {scopes: [PERMISSION.INFRA.VIEW], checkForVenue: true},
  })
  @response(200, {
    description: "Get Maverick Password for an Infrastructure",
    content: {
      "application/json": {
        schema: {
          type: "object",
          properties: {
            password: {type: "string"},
          },
        },
      },
    },
  })
  async getMaverickPassword(
    @param(infraItemIdPathProperty) id: number
  ): Promise<any> {
    const identId = this.currentUser?.identityId;

    try {
      this.info(`Params => infrastructure id: ${id}`);

      const infra = await this.infrastructureRepository.findOne({
        where: {infraItemId: id, isActive: true, enabled: true},
      });
      if (!infra) {
        this.error(`Error: No Infra ${id} found`);
        this.response.status(404);
        Util.throwCustomError(
          404,
          ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
          ErrorCode.INFRASTRUCTURE_NOT_FOUND
        );
      }

      const events = await this.orgUtil.verifyParent(infra?.orgId!);

      this.debug(`ValidateOrg result: ${events}`);

      if (!events) {
        this.error(`Error: ${ErrorMessage.INVALID_ORGANIZATION}`);
        this.response.status(403);
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION
        );
      }

      this.orgUtil.verifyVenueLevel({
        venueId: infra?.venueId,
        sessionId: infra?.orgId,
      });

      const configuration = infra?.configuration as any;
      const password = configuration?.services?.["admin-ui"]?.["wifi-key"];

      if (!password) {
        this.error(`Error: Maverick password not found for infrastructure ${id}`);
        this.response.status(404);
        Util.throwCustomError(
          404,
          ErrorMessage.NO_MAVERICK_SSID_FOUND,
          ErrorCode.NO_MAVERICK_SSID_FOUND
        );
      }

      return {password};
    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @get("/infrastructure/{id}/configuration")
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: {scopes: [PERMISSION.INFRA.VIEW], checkForVenue: true},
  })
  @response(200, {
    description: "Get Configuration for an Infrastructure",
    content: {
      "application/json": {
        schema: {
          type: "object",
          properties: {
            configuration: {type: "object"},
          },
        },
      },
    },
  })
  async getInfrastructureConfiguration(
    @param(infraItemIdPathProperty) id: number
  ): Promise<any> {
    const identId = this.currentUser?.identityId;

    try {
      this.info(`Params => infrastructure id: ${id}`);

      const infra = await this.infrastructureRepository.findOne({
        where: {infraItemId: id, isActive: true, enabled: true},
      });
      if (!infra) {
        this.error(`Error: No Infra ${id} found`);
        this.response.status(404);
        Util.throwCustomError(
          404,
          ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
          ErrorCode.INFRASTRUCTURE_NOT_FOUND
        );
      }

      const events = await this.orgUtil.verifyParent(infra?.orgId!);

      this.debug(`ValidateOrg result: ${events}`);

      if (!events) {
        this.error(`Error: ${ErrorMessage.INVALID_ORGANIZATION}`);
        this.response.status(403);
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION
        );
      }

      this.orgUtil.verifyVenueLevel({
        venueId: infra?.venueId,
        sessionId: infra?.orgId,
      });

      if (!infra?.configuration) {
        this.error(`Error: Configuration not found for infrastructure ${id}`);
        this.response.status(404);
        Util.throwCustomError(
          404,
          ErrorMessage.INFRA_CONFIGURATION_NOT_FOUND,
          ErrorCode.INFRA_CONFIGURATION_NOT_FOUND
        );
      }

      return {configuration: infra?.configuration, customConfig: infra?.customConfig};
    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @put("/infrastructure/{id}/configuration")
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: {scopes: [PERMISSION.INFRA.MANAGE], checkForVenue: true},
  })
  @response(204, {
    description: "Update Configuration for an Infrastructure",
    content: {
      "application/json": {
        schema: {
          type: "object",
          properties: {
            configuration: {type: "object"},
          },
        },
      },
    },
  })
  async updateInfrastructureConfiguration(
    @param(infraItemIdPathProperty) id: number,
    @param(customConfigQueryProperty) customConfig: boolean,
    @requestBody({
      description: "Configuration for an Infrastructure",
      content: {
        "application/json": {
          schema: {
            type: "object",
            required: ["configuration"],
            properties: {
              configuration: {type: "object"},
            },
          },
        },
      },
    })
    requestBody: {
      configuration: object;
    }
  ): Promise<any> {
    const identId = this.currentUser?.identityId;

    try {
      this.info(`Params => infrastructure id: ${id}, customConfig: ${customConfig}, request body: ${JSON.stringify(requestBody)}`);

      if (!this.currentUser.isShastaAdmin) {
        this.response.status(403);
        Util.throwCustomError(
          403,
          ErrorMessage.INSUFFICIENT_SCOPE,
          ErrorCode.INSUFFICIENT_SCOPE
        );
      }


      const infra = await this.infrastructureRepository.findOne({
        where: {infraItemId: id, isActive: true, enabled: true},
      });
      if (!infra) {
        this.error(`Error: No Infra ${id} found`);
        this.response.status(404);
        Util.throwCustomError(
          404,
          ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
          ErrorCode.INFRASTRUCTURE_NOT_FOUND
        );
      }

      const events = await this.orgUtil.verifyParent(infra?.orgId!);

      this.debug(`ValidateOrg result: ${events}`);

      if (!events) {
        this.error(`Error: ${ErrorMessage.INVALID_ORGANIZATION}`);
        this.response.status(403);
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION
        );
      }

      this.orgUtil.verifyVenueLevel({
        venueId: infra?.venueId,
        sessionId: infra?.orgId,
      });

      this.infrastructureRepository.updateById(id, {
        customConfig: customConfig
      });

      if(customConfig) {
        let inf = JSON.parse(JSON.stringify(infra));
        inf.configuration = requestBody.configuration;
        inf.customConfig = customConfig;


        // Trigger infrastructure processing to apply the new configuration
        this.infraFunction.batchPushInfraConfiguration([inf], identId);
      }else{
        this.infraProcessing.updateInfrastructureConfiguration([infra], OPERATION_CUSTOM_CONFIG, CATEGORY_AP, identId);
      }

      return {success: true};
    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @post("/infrastructure/{id}/randompassword")
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: { scopes: [PERMISSION.INFRA.MANAGE], checkForVenue: true },
  })
  @response(200, {
    description: "Generate and store random password for Infrastructure",
    content: {
      "application/json": {
        schema: {
          type: "object",
          properties: {
            password: { type: "string" },
          },
        },
      },
    },
  })
  async generateRandomPassword(
    @param(infraItemIdPathProperty) id: number,
    @param(orgIdQueryProperty) orgId: number
  ): Promise<any> {
    const identId = this.currentUser?.identityId;

    try {
      this.info(`Params => infrastructure id: ${id}, orgId: ${orgId}`);

      // Check if infrastructure exists
      const infra = await this.infrastructureRepository.findOne({
        where: { infraItemId: id, isActive: true, enabled: true },
      });

      if (!infra) {
        this.error(`Error: No Infra ${id} found`);
        this.response.status(404);
        Util.throwCustomError(
          404,
          ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
          ErrorCode.INFRASTRUCTURE_NOT_FOUND
        );
      }

      // Verify organization
      const validateOrg = await this.orgUtil.verifyParent(orgId);
      if (!validateOrg) {
        this.error(`Error: ${ErrorMessage.INVALID_ORGANIZATION}`);
        this.response.status(403);
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION
        );
      }

      // Verify venue level access
      this.orgUtil.verifyVenueLevel({
        venueId: infra?.venueId,
        sessionId: orgId,
      });

      const profile:any = await this.profileRepository.findOne({where:{profileId:infra?.apProfileId, isActive:true}});

      if(this.currentUser.isMSPAdmin){
        if(profile?.profileConfiguration?.apProfile?.services?.ssh && profile?.profileConfiguration?.apProfile?.services?.ssh.length == 0){
          this.response.status(403);
          Util.throwCustomError(
            403,
            ErrorMessage.INSUFFICIENT_SCOPE,
            ErrorCode.INSUFFICIENT_SCOPE
          );
        }
      }
      else if (!this.currentUser.isShastaAdmin) {
        this.response.status(403);
        Util.throwCustomError(
          403,
          ErrorMessage.INSUFFICIENT_SCOPE,
          ErrorCode.INSUFFICIENT_SCOPE
        );
      }

      await this.infraPasswordRepository.updateAll({isActive:false}, {infraItemId: id, passwordTypeId: 1});

      // Generate random password
      var res: any = await this.infraFunction.createRandomPassword(id, 1);
      res.password = this.infraFunction.decryptRandomPassword(res.password);

      this.infraProcessing.updateInfrastructureConfiguration([infra], OPERATION_CUSTOM_CONFIG, CATEGORY_AP, identId);

      return res;
    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }


  @get("/infrastructure/{id}/randompassword")
  @tags("APIs")
  @authenticate({
    strategy: "auth0-jwt",
    options: { scopes: [PERMISSION.INFRA.MANAGE], checkForVenue: true },
  })
  @response(200, {
    description: "Get random passwords for Infrastructure",
    content: {
      "application/json": {
        schema: {
          type: "object",
          properties: {
            password: { type: "string" },
          },
        },
      },
    },
  })
  async getRandomPassword(
    @param(infraItemIdPathProperty) id: number,
    @param(orgIdQueryProperty) orgId: number
  ): Promise<any> {
    const identId = this.currentUser?.identityId;

    try {
      this.info(`Params => infrastructure id: ${id}, orgId: ${orgId}`);

      // Check if infrastructure exists
      const infra = await this.infrastructureRepository.findOne({
        where: { infraItemId: id, isActive: true, enabled: true },
      });

      if (!infra) {
        this.error(`Error: No Infra ${id} found`);
        this.response.status(404);
        Util.throwCustomError(
          404,
          ErrorMessage.INFRASTRUCTURE_NOT_FOUND,
          ErrorCode.INFRASTRUCTURE_NOT_FOUND
        );
      }

      // Verify organization
      const validateOrg = await this.orgUtil.verifyParent(orgId);
      if (!validateOrg) {
        this.error(`Error: ${ErrorMessage.INVALID_ORGANIZATION}`);
        this.response.status(403);
        Util.throwCustomError(
          403,
          ErrorMessage.INVALID_ORGANIZATION,
          ErrorCode.INVALID_ORGANIZATION
        );
      }

      // Verify venue level access
      this.orgUtil.verifyVenueLevel({
        venueId: infra?.venueId,
        sessionId: orgId,
      });

      const profile:any = await this.profileRepository.findOne({where:{profileId:infra?.apProfileId, isActive:true}});

      if(this.currentUser.isMSPAdmin){
        if(profile?.profileConfiguration?.apProfile?.services?.ssh && profile?.profileConfiguration?.apProfile?.services?.ssh.length == 0){
          this.response.status(403);
          Util.throwCustomError(
            403,
            ErrorMessage.INSUFFICIENT_SCOPE,
            ErrorCode.INSUFFICIENT_SCOPE
          );
        }
      }
      else if (!this.currentUser.isShastaAdmin) {
        this.response.status(403);
        Util.throwCustomError(
          403,
          ErrorMessage.INSUFFICIENT_SCOPE,
          ErrorCode.INSUFFICIENT_SCOPE
        );
      }

      let lastUsedPasswords = await this.infraPasswordRepository.find({
        where:{infraItemId: id, passwordTypeId: 1},
        order:["passwordId DESC"],
        limit: 5
      });

      lastUsedPasswords.map((password:any) =>{
        password.password = this.infraFunction.decryptRandomPassword(password.password);
      })

      return lastUsedPasswords;
    } catch (e) {
      this.error(`Error: ${Util.stringifyError(e)}`);
      Util.throwInternalError(e);
    }
  }

  @authenticate({
    strategy: "auth0-jwt",
    options: { scopes: [PERMISSION.INFRA.VIEW], checkForVenue: true },
  })
  @get("infrastructure/{id}/export-port-statistics")
  @tags("APIs")
  @oas.response.file()
  async exportPortStats(
    @param(infraItemIdPathProperty) id: number,
    @param(orgIdQueryProperty) orgId: number,
    @param({
      name: 'columns',
      in: 'query',
      description: 'List of columns with comma seperated [Status, Traffic, Errors, Speed, PoE, Native VLAN, Trunk VLAN, LoopDetection, LLDP, TxRate, RxRate, TxPackets, RxPackets, TxTraffic, RxTraffic, TxDrops, RxDrops, TxError, RxError, STP State, Role]',
      schema: {type: 'string'},
    })
    columns: string,
    @param({
      name: 'interval',
      in: 'query',
      description: 'Time interval in minutes [5,30,60,1440]',
      schema: {type: 'number', enum: [5, 30, 60, 1440], default: 5},
    })
    interval: number,
    @param({
      name: 'filter',
      in: 'query',
      description: 'filter',
      schema: {type: 'string', enum: ['All', 'Connected', 'POE', 'Errors'], default: 'All'},
    })
    filter: string,
    @param({
      name: 'search',
      in: 'query',
      description: 'Search by port name',
      schema: {type: 'string'},
    })
    search: string,
    @param({
      name: 'order',
      in: 'query',
      description: 'Sorting order',
      schema: {type: 'string', enum: ['DESC', 'ASC']},
    })
    order: string,
    @param({
      name: 'orderBy',
      in: 'query',
      description: 'Sorting key',
      schema: {type: 'string', enum: ['Port', 'Status', 'Speed', 'Native VLAN', 'Trunk VLAN', 'PoE', 'TxPackets', 'RxPackets', 'TxTraffic', 'RxTraffic', 'TxDrops', 'RxDrops', 'TxError', 'RxError', 'TxRate', 'RxRate']},
    })
    orderBy: string,
    @param({
      name: 'getCount',
      in: 'query',
      description: 'Get filter count',
      schema: {type: 'boolean', default: false},
    })
    getCount: boolean,
    @inject(RestBindings.Http.RESPONSE) res: Response
  ): Promise<any | null> {
    try {
      console.log("export started")
      var file = new excel.Workbook();
      const style = file.createStyle({
        alignment: {
          vertical: "top",
          horizontal: "left",
        },
      });
      var colArr = Util.toArray(columns, false);
      const columnsToRemove = ["Traffic", "Errors", "LoopDetection"];
      colArr = colArr.filter(
        (column: string) => !columnsToRemove.includes(column)
      );

    // Detect if STP columns are requested
    const wantsSTPState = colArr.includes("STP State");
    const wantsSTPRole = colArr.includes("Role");
    if (wantsSTPState || wantsSTPRole) {
      if (!colArr.includes("LoopDetection")) {
        colArr.push("LoopDetection");
      }
    }
    colArr = colArr.filter((c: string) => c !== "STP State" && c !== "Role");




      const processedColumns = colArr
      .map((column: string) => column.trim())
      .join(",");

      const queryParams = `?getCount=${getCount}${
        search ? `&search=${search}` : ""
      }${order ? `&order=${order}` : ""}${
        orderBy ? `&orderBy=${orderBy}` : ""
      }${processedColumns ? `&columns=${encodeURIComponent(processedColumns)}`: ""}${
        filter ? `&filter=${filter}` : ""
      }${interval ? `&interval=${interval}` : ""}`;

      const infraURL = `http://localhost:${process.env.PORT}/api/v1/infrastructure/${id}/switchstatistics` + queryParams;
      const maxPoeURL = `http://localhost:${process.env.PORT}/api/v1/inherit/switch/${id}?orgId=${orgId}`;
      let [infraRes, maxRes] = await Promise.all([
        this.apiClientReq.interMicroServiceCallUsingReq({method: 'GET', url: infraURL}),
        this.apiClientReq.interMicroServiceCallUsingReq({method: 'GET', url: maxPoeURL})
      ])

      const infraList = infraRes?.data ? infraRes?.data : {};
      const poeList = maxRes?.data ? maxRes?.data : {};
      const fileName = `Infra-Port-Statistics-${id}.xlsx`;
      const sheetName = `Infra-Port-Statistics-${id}`;
      var data = [] as any;

      let columnArray = Util.toArray(processedColumns, false);
      columnArray.unshift("Port");
      if(wantsSTPState) columnArray.push("STP State");
      if(wantsSTPRole) columnArray.push("Role");
      columnArray = columnArray.filter((c: string) => c != "LoopDetection");
      const renameMap: Record<string, string> = {
        "TxRate": "Rate Tx",
        "RxRate": "Rate Rx",
        "TxPackets": "Packets Tx",
        "RxPackets": "Packets Rx",
        "TxTraffic": "Traffic Tx",
        "RxTraffic": "Traffic Rx",
        "TxDrops": "Drops Tx",
        "RxDrops": "Drops Rx",
        "TxError": "Error Tx",
        "RxError": "Error Rx",

      };
      columnArray = columnArray.map((c: string) => renameMap[c] || c);

      if (infraList && typeof infraList === 'object' && infraList.EthernetStatus && Object.keys(infraList.EthernetStatus).length > 0) {
          const { EthernetStatus, devices } = infraList;

          const portKeys = Object.keys(EthernetStatus);

          for (const key of portKeys) {
            const portData = EthernetStatus[key];
            var obj: any = {};

            if(columnArray.includes("Port"))
              obj["Port"] = portData.portNumber;

            if (columnArray.includes("Status")) {
              obj["Status"] = portData.status ?? "";
            }
            if (columnArray.includes("Speed")) {
              const rawSpeed = portData.speed != null ? portData.speed : null;
              obj["Speed"] = this.formatSpeed(rawSpeed);
            }
            if (columnArray.includes("PoE")) {
              const poeMin = portData.poe ?? "";
              const poeMaxMilliwatts = poeList?.configuration?.portsConfiguration?.[key]?.poeProfileValue?.["power-limit"];
              const poeMax = poeMaxMilliwatts ? poeMaxMilliwatts / 1000 : null; // Convert to watts

              if (poeMax !== null) {
                obj["PoE"] = `${poeMin} W/${poeMax} W`;
              } else {
                obj["PoE"] = "";
              }
            }
            if (columnArray.includes("Native VLAN")) {
              obj["Native VLAN"] = portData.nativeVLAN ?? "";
            }
            if (columnArray.includes("Trunk VLAN")) {
              obj["Trunk VLAN"] = Array.isArray(portData.trunkVLAN)
              ? portData.trunkVLAN.join(", ")
              : portData.trunkVLAN ?? "";
            }
            if (columnArray.includes("Rate Tx")) {
              obj["Rate Tx"] = this.formatRate(portData.txRate);
            }
            if (columnArray.includes("Rate Rx")) {
              obj["Rate Rx"] = this.formatRate(portData.rxRate);
            }
            if (columnArray.includes("Packets Tx")) {
              obj["Packets Tx"] =  (portData.txPackets == 0) ? "" : portData.txPackets?.toLocaleString("en-US") ;
            }
            if (columnArray.includes("Packets Rx")) {
              obj["Packets Rx"] = (portData.rxPackets == 0) ? "" : portData.rxPackets?.toLocaleString("en-US");
            }
            if (columnArray.includes("LLDP")) {
              const lldpEntry = devices?.[key]?.[0];
              obj["LLDP"] = lldpEntry?.lldp || "";
            }
            if (columnArray.includes("Traffic Tx")) {
              obj["Traffic Tx"] = this.formatBytes(portData.txTraffic ?? 0);

            }if (columnArray.includes("Traffic Rx")) {
              obj["Traffic Rx"] = this.formatBytes(portData.rxTraffic ?? 0);

            }if (columnArray.includes("Drops Tx")) {
              obj["Drops Tx"] = (portData.txDropped == 0) ? "" : portData.txDropped ;
            }if (columnArray.includes("Drops Rx")) {
              obj["Drops Rx"] = (portData.rxDropped == 0) ? "" : portData.rxDropped;
            }if (columnArray.includes("Error Tx")) {
              obj["Error Tx"] = (portData.txError == 0) ? "" : portData.txError;
            }if (columnArray.includes("Error Rx")) {
              obj["Error Rx"] = (portData.rxError == 0) ? "" : portData.rxError;
            }
           if (columnArray.includes("STP State")) {
            obj["STP State"] = portData?.loopDetection?.state ?? "";
          }
          if (columnArray.includes("Role")) {
            obj["Role"] = portData?.loopDetection?.role ?? "";
          }

            data.push(obj);
          }
        }



      await this.createWorkSheetData(file, sheetName, columnArray, data, style);
      await this.createLegendSheetForInfraList(file, columnArray, style, id);
      file.write(fileName, (err: any, done: any) => {
        if (err) {
          this.error(
            `exportInfrasCsv: infraId: ${id} ${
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
