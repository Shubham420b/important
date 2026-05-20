import {HttpErrors, Request} from "@loopback/rest";
import {euCodes, isoCodes} from "../constants";
import {orderByProperty} from "../models";
import {EError} from "../utils/error";

export class Util {
  static orderDict: any = {
    networkId: "network_id",
    networkName: "network_name",
    description: "description",
    networkTypeId: "nets.network_type_id",
    venueCount: `"venueCount"`,
    infraCount: `"infraCount"`,
  };
  static orderDictForOrg: any = {
    networkId: "network_id",
    networkName: "network_name",
    description: "description",
    networkTypeId: "nets.network_type_id",
    venueCount: "venue_count",
    infraCount: "infra_count",
  };
  static orderDictProfile: any = {
    profileId: "profile_id",
    profileName: "profile_name",
    description: "description",
    infraCount: "infracount",
    venueCount: "venuecount",
    profileTypeId: "profile_type_id",
    organization: "display_name",
    venue: "name",
  };

  static codeList: any = {
    required: (val: any) =>
      `Missing ${val?.info?.missingProperty || "data"} in the request`,
    type: (val: any) =>
      `Invalid ${Util.extractString(val?.path)} received in the request`,
    enum: (val: any) =>
      `Invalid ${Util.extractString(val?.path)} received in the request`,
    uniqueItems: (val: any) =>
      `Invalid ${Util.extractString(val?.path)} received in the request`,
    pattern: (val: any) =>
      `Invalid ${Util.extractString(val?.path)} received in the request`,
    minimum: (val: any) =>
      `${Util.extractString(val?.path)} should be minimum ${val?.info?.limit}`,
    maximum: (val: any) =>
      `${Util.extractString(val?.path)} should be maximum ${val?.info?.limit}`,
    minLength: (val: any) =>
      `${Util.extractString(val?.path)} should be minimum ${val?.info?.limit
      } characters long`,
    maxLength: (val: any) =>
      `${Util.extractString(val?.path)} should be maximum ${val?.info?.limit
      } characters long`,
    maxItems: (val: any) =>
      `${Util.extractString(val?.path)} can contain a maximum of ${val?.info?.limit
      } items`,
    additionalProperties: (val: any) =>
      `Additional property not allowed '${val?.info?.additionalProperty}'`,
  };

  static emailVerify = {
    value:
      /^(([^<>()\[\]\\.,;:\s@"]+(\.[^<>()\[\]\\.,;:\s@"]+)*)|(".+"))@((\[[0-9]{1,3}\.[0-9]{1,3}\.[0-9]{1,3}\.[0-9]{1,3}\])|(([a-zA-Z\-0-9]+\.)+[a-zA-Z]{2,}))$/,
    message: "Invalid Email Format",
  };

  static throwError(statusCode: number, message: string) {
    const customError: CustomError = {
      statusCode: statusCode || 500,
      message:
        message ||
        "Sorry something went wrong. Please try again after sometime",
    };
    throw customError;
  }

  static throwCustomError(
    statusCode: number,
    message: string,
    errorCode: number
  ) {
    var error: customErrorBody = {
      statusCode: statusCode,
      message: message,
      code: errorCode,
    };

    throw error;
  }

  static getHierarchyFilter(
    where: object,
    fields: object,
    relation: string,
    cLevel: number
  ) {
    if (cLevel < 1) {
      return [];
    }

    if (cLevel == 1) {
      return [
        {
          relation: relation,
          scope: {
            where: where,
            fields: fields,
          },
        },
      ];
    } else {
      var array = Util.getHierarchyFilter(
        where,
        fields,
        relation,
        cLevel - 1
      ) as any;
      var subOject = {
        relation: relation,
        scope: {
          where: where,
          fields: fields,
          include: array,
        },
      };
      return [subOject] as any;
    }
  }

  static isNumeric(str: any) {
    if (typeof str != "string") return false;
    return !isNaN(str as any) && !isNaN(parseFloat(str));
  }
  static getTipError(err: any): customErrorBody {
    let errorValue = err?.error || err;
    var customError: customErrorBody = {
      statusCode: 500,
      message: ErrorMessage.SOMETHING_WENT_WRONG,
      code: ErrorCode.SOMETHING_WENT_WRONG + ErrorCode.TIP_PROV_URL_OFFSET,
    };
    if (EError.includes(Util.extractErrorCode(errorValue))) {
      customError = {
        statusCode: 503,
        message: ErrorMessage.TIP_PROV_URL_DOWN,
        code: ErrorCode.TIP_PROV_URL_DOWN + ErrorCode.TIP_PROV_URL_OFFSET,
      };
    } else if (Util.isHttpError(errorValue)) {
      const code: any =
        Util.extractStatusCodeWithAnyType(errorValue).toString();
      if (code.length && (code[0] === "4" || code[0] === "5")) {
        customError = {
          statusCode: Number(code) || 500,
          message: Util.buildErrorMessage(
            Util.extractErrorMessage(errorValue) ||
            ErrorMessage.SOMETHING_WENT_WRONG,
            Number(code) || 500
          ),
          code:
            (Util.extractErrorCode(errorValue) ||
              ErrorCode.SOMETHING_WENT_WRONG) + ErrorCode.TIP_PROV_URL_OFFSET,
        };
      } else if (EError.includes(code)) {
        customError = {
          statusCode: 503,
          message: ErrorMessage.TIP_PROV_URL_DOWN,
          code: ErrorCode.TIP_PROV_URL_DOWN + ErrorCode.TIP_PROV_URL_OFFSET,
        };
      }
    } else {
      customError = {
        statusCode: 503,
        message: ErrorMessage.TIP_PROV_URL_DOWN,
        code: ErrorCode.TIP_PROV_URL_DOWN + ErrorCode.TIP_PROV_URL_OFFSET,
      };
    }
    return customError;
  }
  static throwTipError(err: any) {
    throw Util.getTipError(err);
  }
  static getTipAuthError(err: any) {
    let errorValue = err?.error || err;
    var customError: customErrorBody = {
      statusCode: 500,
      message: ErrorMessage.SOMETHING_WENT_WRONG,
      code: ErrorCode.SOMETHING_WENT_WRONG,
    };
    if (EError.includes(Util.extractErrorCode(errorValue))) {
      customError = {
        statusCode: 503,
        message: ErrorMessage.TIP_AUTH_DOWN,
        code: ErrorCode.TIP_AUTH_DOWN,
      };
    } else if (Util.isHttpError(errorValue)) {
      const code: any =
        Util.extractStatusCodeWithAnyType(errorValue).toString();
      if (code.length && (code[0] === "4" || code[0] === "5")) {
        customError = {
          statusCode: Number(code) || 500,
          message: Util.buildErrorMessage(
            Util.extractErrorMessage(errorValue) ||
            ErrorMessage.SOMETHING_WENT_WRONG,
            Number(code) || 500
          ),
          code:
            Util.extractErrorCode(errorValue) || ErrorCode.SOMETHING_WENT_WRONG,
        };
      } else if (EError.includes(code)) {
        customError = {
          statusCode: 503,
          message: ErrorMessage.TIP_AUTH_DOWN,
          code: ErrorCode.TIP_AUTH_DOWN,
        };
      }
    } else {
      customError = {
        statusCode: 503,
        message: ErrorMessage.TIP_AUTH_DOWN,
        code: ErrorCode.TIP_AUTH_DOWN,
      };
    }
    return customError;
  }

  static throwAuth0Error(err: any) {
    throw Util.getAuth0Error(err);
  }
  static getAuth0Error(err: any) {
    let errorValue = err?.error || err;
    var customError: customErrorBody = {
      statusCode: 500,
      message: ErrorMessage.SOMETHING_WENT_WRONG,
      code: ErrorCode.SOMETHING_WENT_WRONG + ErrorCode.AUTH0_OFFSET,
    };
    if (EError.includes(Util.extractErrorCode(errorValue))) {
      customError = {
        statusCode: 503,
        message: ErrorMessage.AUTH0_DOWN,
        code: ErrorCode.AUTH0_DOWN + ErrorCode.AUTH0_OFFSET,
      };
    } else if (Util.isHttpError(errorValue)) {
      const code: any =
        Util.extractStatusCodeWithAnyType(errorValue).toString();
      if (code.length && (code[0] === "4" || code[0] === "5")) {
        customError = {
          statusCode: Number(code) || 500,
          message: Util.buildErrorMessage(
            Util.extractErrorMessage(errorValue) ||
            ErrorMessage.SOMETHING_WENT_WRONG,
            Number(code) || 500
          ),
          code:
            (Util.extractErrorCode(errorValue) ||
              ErrorCode.SOMETHING_WENT_WRONG) + ErrorCode.AUTH0_OFFSET,
        };
      } else if (EError.includes(code)) {
        customError = {
          statusCode: 503,
          message: ErrorMessage.AUTH0_DOWN,
          code: ErrorCode.AUTH0_DOWN + ErrorCode.AUTH0_OFFSET,
        };
      }
    } else {
      customError = {
        statusCode: 503,
        message: ErrorMessage.AUTH0_DOWN,
        code: ErrorCode.AUTH0_DOWN + ErrorCode.AUTH0_OFFSET,
      };
    }
    return customError;
  }
  static getOrgError(err: any) {
    let errorValue = err?.error || err;

    var customError: customErrorBody = {
      statusCode: 500,
      message: ErrorMessage.SOMETHING_WENT_WRONG,
      code: ErrorCode.SOMETHING_WENT_WRONG,
    };
    if (EError.includes(Util.extractErrorCode(errorValue))) {
      customError = {
        statusCode: 503,
        message: ErrorMessage.ORG_DOWN,
        code: ErrorCode.ORG_DOWN + ErrorCode.ORG_OFFSET,
      };
    } else if (Util.isHttpError(errorValue)) {
      const code: any =
        Util.extractStatusCodeWithAnyType(errorValue).toString();

      if (code.length && (code[0] === "4" || code[0] === "5")) {
        customError = {
          statusCode: Number(code) || 500,
          message:
            Util.extractErrorMessage(errorValue) ||
            ErrorMessage.SOMETHING_WENT_WRONG,
          code:
            Util.extractErrorCode(errorValue) || ErrorCode.SOMETHING_WENT_WRONG,
        };
      } else if (EError.includes(code)) {
        customError = {
          statusCode: 503,
          message: ErrorMessage.ORG_DOWN,
          code: ErrorCode.ORG_DOWN + ErrorCode.ORG_OFFSET,
        };
      }
    } else {
      customError = {
        statusCode: 503,
        message: ErrorMessage.ORG_DOWN,
        code: ErrorCode.ORG_DOWN + ErrorCode.ORG_OFFSET,
      };
    }
    return customError;
  }

  static getTelemetryError(err: any) {
    let errorValue = err?.error || err;

    var customError: customErrorBody = {
      statusCode: 500,
      message: ErrorMessage.SOMETHING_WENT_WRONG,
      code: ErrorCode.SOMETHING_WENT_WRONG,
    };
    if (EError.includes(Util.extractErrorCode(errorValue))) {
      customError = {
        statusCode: 503,
        message: ErrorMessage.TELEMETRY_DOWN,
        code: ErrorCode.TELEMETRY_DOWN + ErrorCode.TELEMETRY_OFFSET,
      };
    } else if (Util.isHttpError(errorValue)) {
      const code: any =
        Util.extractStatusCodeWithAnyType(errorValue).toString();

      if (code.length && (code[0] === "4" || code[0] === "5")) {
        customError = {
          statusCode: Number(code) || 500,
          message:
            Util.extractErrorMessage(errorValue) ||
            ErrorMessage.SOMETHING_WENT_WRONG,
          code:
            Util.extractErrorCode(errorValue) || ErrorCode.SOMETHING_WENT_WRONG,
        };
      } else if (EError.includes(code)) {
        customError = {
          statusCode: 503,
          message: ErrorMessage.TELEMETRY_DOWN,
          code: ErrorCode.TELEMETRY_DOWN + ErrorCode.TELEMETRY_OFFSET,
        };
      }
    } else {
      customError = {
        statusCode: 503,
        message: ErrorMessage.TELEMETRY_DOWN,
        code: ErrorCode.TELEMETRY_DOWN + ErrorCode.TELEMETRY_OFFSET,
      };
    }
    return customError;
  }

  static throwInternalError(err: any) {
    throw Util.getInternalError(err);
  }
  static formatDate(date: Date): string {
    if (!(date instanceof Date)) {
      throw new Error('Invalid "date" argument. You must pass a date instance');
    }

    return date.toISOString().replace('-', '/').replace('-', '/').replace('T', ' ').slice(0, -5)
  }
  static getInternalError(err: any) {
    let errorValue = err?.error || err;
    var customError: customErrorBody = {
      statusCode: Util.extractErrorCode(errorValue),
      message:
        Util.extractErrorMessage(errorValue) ||
        ErrorMessage.SOMETHING_WENT_WRONG,
      code: Util.extractErrorCode(errorValue) || ErrorCode.SOMETHING_WENT_WRONG,
    };
    const code: any = Util.extractStatusCodeWithAnyType(errorValue).toString();
    if (EError.includes(Util.extractErrorCode(errorValue))) {
      customError = {
        statusCode: 503,
        message: ErrorMessage.DB_DOWN,
        code: ErrorCode.DB_DOWN,
      };
    } else if (code.length && (code[0] === "4" || code[0] === "5")) {
      customError = {
        statusCode: Number(code) || 500,
        message: Util.buildErrorMessage(
          Util.extractErrorMessage(errorValue) ||
          ErrorMessage.SOMETHING_WENT_WRONG,
          Number(code) || 500
        ),
        code:
          Util.extractErrorCode(errorValue) || ErrorCode.SOMETHING_WENT_WRONG,
      };
    } else if (EError.includes(code)) {
      customError = {
        statusCode: 503,
        message: ErrorMessage.DB_DOWN,
        code: ErrorCode.DB_DOWN,
      };
    }
    return customError;
  }
  static decodeToken(token: any) {
    if (token == null) {
      return token;
    }

    var base64Url = token.split(".")[1];
    var base64 = base64Url.replace(/-/g, "+").replace(/_/g, "/");
    var jsonPayload = decodeURIComponent(
      Buffer.from(base64, "base64")
        .toString()
        .split("")
        .map(function (c) {
          return "%" + ("00" + c.charCodeAt(0).toString(16)).slice(-2);
        })
        .join("")
    );

    return JSON.parse(jsonPayload);
  }

  static accessToken(req: Request) {
    {
      if (
        req.headers.authorization &&
        req.headers.authorization.split(" ")[0] === "Bearer"
      ) {
        return req.headers.authorization.split(" ")[1] as string;
      } else if (req.query && req.query.access_token) {
        return req.query.access_token as string;
      }
      return '';
    }
  }
  static getAuthIdentityId(token: any) {
    if (!token) {
      return null;
    }
    const d = Util.decodeToken(token);
    if (!d) {
      return null;
    }
    if (d.hasOwnProperty("sub")) {
      return d["sub"];
    }
    return null;
  }
  static shrinkString(val: string): string {
    if (!val) {
      return "";
    }
    let newval = val.replace(/\s/g, "").toLocaleLowerCase();
    return (
      newval.replace(/[^a-zA-Z0-9 ]/g, "") +
      Util.getRandomInt(100, 999).toString()
    );
  }
  static getRandomInt(min: number, max: number) {
    min = Math.ceil(min);
    max = Math.floor(max);
    return Math.floor(Math.random() * (max - min) + min); //The maximum is exclusive and the minimum is inclusive
  }

  static getRandomString(length: number): string {
    const charSet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";

    let uniqueIdentifier = "";
    for (let i = 0; i < length; i++) {
      uniqueIdentifier += charSet.charAt(
        Math.floor(Math.random() * charSet.length)
      );
    }

    return uniqueIdentifier;
  }
  static _objectWithoutProperties(obj: any, keys: Array<string>) {
    var target: any = {};
    for (var i in obj) {
      if (keys.indexOf(i) >= 0) continue;
      if (!Object.prototype.hasOwnProperty.call(obj, i)) continue;
      target[i] = obj[i];
    }
    return target;
  }
  static _objectWithProperties(obj: any, keys: Array<string>) {
    var target: any = {};
    for (var i in obj) {
      if (keys.indexOf(i) < 0) continue;
      if (!Object.prototype.hasOwnProperty.call(obj, i)) continue;
      target[i] = obj[i];
    }
    return target;
  }
  static _objectWithoutUndefined(obj: any, keys: Array<string>) {
    var target: any = {};
    for (var i in obj) {
      if (keys.indexOf(i) < 0) continue;
      if (obj[i] != undefined) {
        target[i] = obj[i];
      }
    }
    return target;
  }

  static convertMultipleSpace(data: any) {
    if (data.addressLine) {
      data.addressLine = data.addressLine.replace(/\s\s+/g, " ");
    }
    return data;
  }
  static validatVenueName(name: string) {
    var regex = /^[a-zA-Z0-9,\-_#' ]{2,30}$/;
    return regex.test(name);
  }

  static currentBrowser(headers: any) {
    try {
      if (!headers) {
        return "Others";
      }
      var sec = headers["sec-ch-ua"];
      if (sec && typeof sec == "string") {
        if (sec.includes("Chrome")) {
          return "GoogleChrome";
        } else if (sec.includes("Edge")) {
          return "MicrosoftEdge";
        } else if (sec.includes("Opera")) {
          return "Opera";
        }
        return "Others";
      }
      return "Others";
    } catch (e) {
      return "Others";
    }
  }

  static currentOS(headers: any) {
    try {
      if (!headers) {
        return "unknown";
      }

      var sec = headers["sec-ch-ua-platform"];
      if (typeof sec == "string") {
        const cos = sec.slice(1, -1);
        if (!cos) {
          return "unknown";
        }
        return cos.split(" ").join("");
      }
      return "unknown";
    } catch (e) {
      return "unknown";
    }
  }
  static extractErrorMessage(err: any): any {
    if (typeof err == "string") {
      return err;
    }
    if (!err) {
      return ErrorMessage.SOMETHING_WENT_WRONG;
    }
    let errorValue = err?.error || err;
    if (
      errorValue.hasOwnProperty("response") &&
      errorValue?.response.hasOwnProperty("data")
    ) {
      return Util.extractErrorMessage(errorValue?.response?.data);
    }

    if (
      errorValue.hasOwnProperty("data")
    ) {
      return Util.extractErrorMessage(errorValue?.data);
    }

    if (errorValue.hasOwnProperty("message")) {
      return errorValue.message;
    }
    if (errorValue.hasOwnProperty("detail")) {
      return errorValue.detail;
    }
    if (errorValue.hasOwnProperty("ErrorDescription")) {
      let e = errorValue.ErrorDescription;
      if (typeof e == "string" && e.includes(":")) {
        const spitE = e.split(":");
        if (spitE.length > 1) {
          return spitE[1];
        }
      }
      return e;
    }
    return ErrorMessage.SOMETHING_WENT_WRONG;
  }

  static buildErrorMessage(message: any, statusCode: number) {
    if (typeof message == "string") {
      try {
        const m: any = JSON.parse(message);
        if (statusCode == 401 || statusCode == 403) {
          return ErrorMessage.NOT_AUTHORIZED;
        }
        return ErrorMessage.SOMETHING_WENT_WRONG;
      } catch (e) {
        return message;
      }
    } else {
      return ErrorMessage.SOMETHING_WENT_WRONG;
    }
  }
  static extractErrorCode(err: any): any {
    if (typeof err == "string") {
      return ErrorCode.SOMETHING_WENT_WRONG;
    }
    if (!err) {
      return ErrorCode.SOMETHING_WENT_WRONG;
    }
    let errorValue = err?.error || err;
    if (
      errorValue.hasOwnProperty("response") &&
      errorValue?.response.hasOwnProperty("data")
    ) {
      return Util.extractErrorCode(errorValue?.response?.data);
    }
    if (errorValue.hasOwnProperty("code")) {
      if (errorValue.code == "invalid_token") {
        return 401;
      }
      return errorValue.code;
    }
    if (errorValue.hasOwnProperty("errorCode")) {
      return errorValue.errorCode;
    }
    if (errorValue.hasOwnProperty("ErrorCode")) {
      return errorValue.ErrorCode;
    }
    return ErrorCode.SOMETHING_WENT_WRONG;
  }
  static extractStatusCode(err: any): any {
    if (!err || typeof err == "string") {
      return 500;
    }
    let errorValue = err?.error || err;
    return (
      Number(
        errorValue?.statusCode ||
        errorValue?.status ||
        errorValue?.response?.status ||
        errorValue?.response?.statusCode ||
        500
      ) || 500
    );
  }
  static extractStatusCodeWithAnyType(err: any): any {
    if (!err || typeof err == "string") {
      return 500;
    }
    let errorValue = err?.error || err;
    return (
      errorValue?.statusCode ||
      errorValue?.status ||
      errorValue?.response?.status ||
      errorValue?.response?.statusCode ||
      500
    );
  }
  static isHttpError(err: any) {
    if (typeof err == "string" || !err) {
      return false;
    }
    let errorValue = err?.error || err;
    return (
      HttpErrors.isHttpError(errorValue) ||
      (errorValue as HttpErrors.HttpError).statusCode ||
      (errorValue as HttpErrors.HttpError).status ||
      (errorValue?.response && errorValue?.response?.status) ||
      (errorValue?.response && errorValue?.response?.statusCode)
    );
  }

  static mapErrorMessage(err: any) {
    try {
      if (err?.statusCode == 422 || err?.status == 422) {
        const details = err?.details;
        if (
          !details ||
          !Array.isArray(details) ||
          (Array.isArray(details) && !details.length)
        ) {
          return err;
        }
        err.message = Util.codeList[err?.details[0]?.code]
          ? Util.codeList[err?.details[0]?.code](err?.details[0])
          : err?.message;
        return err;
      } else {
        return err;
      }
    } catch (e) {
      return e;
    }
  }
  static extractString(val: any, spit: string = "/") {
    if (!val || typeof val != "string") {
      return "data";
    }
    let valList = val.split(spit);
    if (Array.isArray(valList) && valList.length) {
      valList = valList
        .filter((item: any) => item)
        .filter((item: any) => !Util.isNumeric(item));
      if (valList.length) {
        return valList[valList.length - 1];
      }
    }
    return val;
  }
  static stringifyError(err: any) {
    try {
      if (!err || typeof err == "string") {
        return err;
      }
      const m = JSON.stringify(err);
      if (!m || m == "{}") {
        return err;
      }
      return m;
    } catch (e) {
      return err;
    }
  }

  static toLowerCase(value: any) {
    if (typeof value === "string") {
      return value.toLowerCase();
    }
    return value;
  }


  static toArray(data: string, isNumber: boolean = true, toLowerCase: boolean = false): any {
    if (!data || typeof data != 'string') {
      return []
    }
    const format = /[!@#$ %^&*()_+\-=\[\]{};':"\\/.<>\/?]/;
    if (isNumber && format.test(data)) {
      return []
    }

    data = toLowerCase ? data.toLowerCase() : data;
    var data_org: any = data.split(',');
    if (!data_org || !Array.isArray(data_org) || (Array.isArray(data_org) && !data_org.length)) {
      return [];
    } else {
      if (isNumber) {
        data_org = data_org.filter((item: any) => Util.isNumeric(item)).map((item: any) => Number(item))
      } else {
        data_org = data_org.map((item: any) => item.trim()).filter((item: any) => item)
      }
      return Array.from(new Set(data_org))
    }
  }

  static errorJson(error: any) {
    try {
      const customError: customErrorBody = {
        code: error.statusCode || error.status || 500,
        statusCode: error.statusCode || error.status || 500,
        message:
          error.hint ||
          error.statusText ||
          error.message ||
          "Sorry something went wrong. Please try again after sometime",
      };
      return customError;
    } catch (e) {
      const customError: customErrorBody = {
        code: 500,
        statusCode: 500,
        message: "Sorry something went wrong. Please try again after sometime",
      };
      return customError;
    }
  }

  static getInfrastructureOfOrganization(
    where: string,
    order: string,
    orderBy: string,
    fields: string[],
    limit: number,
    offset: number,
    infratypes: number[],
    searchableInfraType: number[],
    venueIds: number[],
    search?: string
  ): string {
    var str: string;
    const leftJoinInfraType: string =
      order == "inftype.infra_type"
        ? ` inner join public."InfraType" inftype on infra.infra_type_id = inftype.infra_type_id`
        : "";
    const requiredInfra: string = infratypes.length
      ? ` infra.infra_type_id in (${infratypes.join()}) and `
      : "";

    const requiredVenue: string = venueIds.length
      ? ` and venue_id in (${venueIds.join()}) `
      : "";
    if (search) {
      if (searchableInfraType.length) {
        str = `${requiredInfra} infra.venue_id > 0
                and infra.is_active=true
                and ( infra.mac_address ilike '%${search.replace(/:/g, "")}%'
                    or infra.infra_display_name ilike '%${search}%'
                    or venues.name ilike '%${search}%'
                    or infra.infra_type_id in (${searchableInfraType.join()})
                    or infra.status ilike '%${search}%' )`;
      } else {
        str = `${requiredInfra} infra.venue_id > 0
                and infra.is_active=true
                and ( infra.mac_address ilike '%${search.replace(/:/g, "")}%'
                    or infra.infra_display_name ilike '%${search}%'
                    or venues.name ilike '%${search}%'
                    or infra.status ilike '%${search}%' )`;
      }
    } else {
      str = `${requiredInfra} infra.venue_id > 0 and infra.is_active=true `;
    }
    const dbQuery: string = `
        SELECT
          ${fields.join()}
        FROM public."Infrastructure"
        infra
        INNER JOIN
        (SELECT venue_id, name, org_id FROM public."Venue" where ${where} ${requiredVenue} and is_active=true)
        venues
        ON
        venues.venue_id = infra.venue_id
        ${leftJoinInfraType}
        where
        ${str}
        order by ${order} ${orderBy}
        limit ${limit}
        offset ${offset};
      `;
    return dbQuery;
  }

  static getInfrastructureOfVenue(
    where: string,
    order: string,
    orderBy: string,
    fields: string[],
    limit: number,
    offset: number,
    infratypes: number[],
    searchableInfraType: number[],
    search?: string
  ): string {
    var str: string;
    const leftJoinInfraType: string =
      order == "inftype.infra_type"
        ? ` inner join public."InfraType" inftype on infra.infra_type_id = inftype.infra_type_id`
        : "";

    const requiredInfra: string = infratypes.length
      ? ` infra.infra_type_id in (${infratypes.join()}) and `
      : "";
    if (search) {
      if (searchableInfraType.length) {
        str = `${where} and ${requiredInfra} infra.is_active=true
                and ( infra.mac_address ilike '%${search}%'
                    or infra.infra_display_name ilike '%${search}%'
                    or infra.infra_type_id in (${searchableInfraType.join()})
                    or infra.status ilike '%${search}%' ) `;
      } else {
        str = `${where} and ${requiredInfra} infra.is_active=true
                and ( infra.mac_address ilike '%${search}%'
                    or infra.infra_display_name ilike '%${search}%'
                    or infra.status ilike '%${search}%' ) `;
      }
    } else {
      str = `${where} and ${requiredInfra} infra.is_active=true `;
    }
    const dbQuery: string = `
        SELECT
          ${fields.join()}
        FROM public."Infrastructure"
        infra
        ${leftJoinInfraType}
        where
        ${str}
        order by ${order} ${orderBy}
        limit ${limit}
        offset ${offset};
      `;
    return dbQuery;
  }

  static applyQuery(
    where: string,
    orderBy: string,
    order: string,
    fields: string[],
    limit: number,
    offset: number,
    search?: string
  ) {
    var str: string;

    if (search) {
      str = `and is_active=true and ( network_name ilike '%${search}%') `;
    } else {
      str = `and is_active=true `;
    }
    const dbQuery: string = `
    SELECT
      ${fields.join()}
    FROM public."Network"
    where ${where}
    ${str}
    order by ${orderBy} ${order}
    limit ${limit}
    offset ${offset};
  `;
    return dbQuery;
  }

  static applyQueryOnArray(tableName: string, where: string, fields: string[], limit: number = 0, offset: number = 0) {

    let dbQuery: string = `
      SELECT
        ${fields.join()}
      FROM public."${tableName}"
      collection
      where ${where}`
    if (limit != 0) {
      dbQuery = dbQuery + ` limit ${limit}`
    }
    if (offset != 0) {
      dbQuery = dbQuery + ` offset ${offset}`
    }

    return dbQuery;
  }


  static getTipGTWError(err: any) {
    let errorValue = err?.error || err;
    var customError: customErrorBody = {
      statusCode: 500,
      message: ErrorMessage.SOMETHING_WENT_WRONG,
      code: ErrorCode.SOMETHING_WENT_WRONG + ErrorCode.TIP_GTW_OFFSET,
    };
    if (EError.includes(Util.extractErrorCode(errorValue))) {
      customError = {
        statusCode: 503,
        message: ErrorMessage.TIP_GTW_DOWN,
        code: ErrorCode.TIP_GTW_DOWN + ErrorCode.TIP_GTW_OFFSET,
      };
    } else if (Util.isHttpError(errorValue)) {
      const code: any =
        Util.extractStatusCodeWithAnyType(errorValue).toString();
      if (code.length && (code[0] === "4" || code[0] === "5")) {
        customError = {
          statusCode: Number(code) || 500,
          message: Util.buildErrorMessage(
            Util.extractErrorMessage(errorValue) ||
            ErrorMessage.SOMETHING_WENT_WRONG,
            Number(code) || 500
          ),
          code:
            (Util.extractErrorCode(errorValue) ||
              ErrorCode.SOMETHING_WENT_WRONG) + ErrorCode.TIP_GTW_OFFSET,
        };
      } else if (EError.includes(code)) {
        customError = {
          statusCode: 503,
          message: ErrorMessage.TIP_GTW_DOWN,
          code: ErrorCode.TIP_GTW_DOWN + ErrorCode.TIP_GTW_OFFSET,
        };
      }
    } else {
      customError = {
        statusCode: 503,
        message: ErrorMessage.TIP_GTW_DOWN,
        code: ErrorCode.TIP_GTW_DOWN + ErrorCode.TIP_GTW_OFFSET,
      };
    }
    return customError;
  }

  static throwTipGTWError(err: any) {
    throw Util.getTipGTWError(err);
  }

  static getVenueError(err: any) {
    let errorValue = err?.error || err;

    var customError: customErrorBody = {
      statusCode: 500,
      message: ErrorMessage.SOMETHING_WENT_WRONG,
      code: ErrorCode.SOMETHING_WENT_WRONG,
    };
    if (EError.includes(Util.extractErrorCode(errorValue))) {
      customError = {
        statusCode: 503,
        message: ErrorMessage.VENUE_DOWN,
        code: ErrorCode.VENUE_DOWN + ErrorCode.VENUE_OFFSET,
      };
    } else if (Util.isHttpError(errorValue)) {
      const code: any =
        Util.extractStatusCodeWithAnyType(errorValue).toString();

      if (code.length && (code[0] === "4" || code[0] === "5")) {
        customError = {
          statusCode: Number(code) || 500,
          message:
            Util.extractErrorMessage(errorValue) ||
            ErrorMessage.SOMETHING_WENT_WRONG,
          code:
            Util.extractErrorCode(errorValue) || ErrorCode.SOMETHING_WENT_WRONG,
        };
      } else if (EError.includes(code)) {
        customError = {
          statusCode: 503,
          message: ErrorMessage.VENUE_DOWN,
          code: ErrorCode.VENUE_DOWN + ErrorCode.VENUE_OFFSET,
        };
      }
    } else {
      customError = {
        statusCode: 503,
        message: ErrorMessage.VENUE_DOWN,
        code: ErrorCode.VENUE_DOWN + ErrorCode.VENUE_OFFSET,
      };
    }
    return customError;
  }

  static throwOrgError(err: any) {
    throw Util.getOrgError(err);
  }

  static buildError(err: any, forWhat: string) {
    var e: any = {
      message: "",
      errorCode: 0,
    };
    let code = Util.extractErrorCode(err);
    let message = Util.extractErrorMessage(err);

    if (code != 0) {
      if (code == "23P01") {
        if (forWhat == "Infrastructure") {
          message = ErrorMessage.INFRASTRUCTURE_EXISTS;
          code = ErrorCode.INFRASTRUCTURE_EXISTS;
        }
      }
    }
    e.message = message;
    e.errorCode = code;
    return e;
  }

  static getOrder(order: string = "") {
    if (!order || !orderByProperty.schema.enum.includes(order)) {
      return Util.orderDict[orderByProperty.schema.default];
    }
    return Util.orderDict[order]
      ? Util.orderDict[order]
      : Util.orderDict[orderByProperty.schema.default];
  }

  static getProfilesOfOrg(
    orgId: number,
    orgIds: any,
    children: boolean,
    profileType: any,
    order: string,
    orderBy: string,
    limit: number,
    offset: number,
    search?: string
  ): string {
    var str: string = `p.is_active=true`;

    if (profileType.length) {
      str += ` and p.profile_type_id in (${profileType.join()})`;
    }

    if (search) {
      str += ` and ( p.profile_name ilike '%${search}%'
                or p.description ilike '%${search}%'
                or org.display_name ilike '%${search}%'
              ) `;
    }

    if (orgIds.length) {
      str += ` and p.org_id in (${orgIds.join(',')})`
    }

    var dbQuery: string = ``;

    if (children) {
      dbQuery = `
      with org as (
        select org_id, display_name from "Organization" where org_id in (
        SELECT unnest(array_append(children,${orgId})) FROM public."Organization"
                    WHERE org_id = ${orgId} AND is_active = true
        ) and is_active = true
      )
      SELECT DISTINCT
            p.profile_id,
            p.profile_name,
            p.description,
            p.profile_type_id,
            p.default_profile,
            p.profile_configuration,
            org.org_id,
            org.display_name,
            infracount(p.profile_id, org.org_id),
            venuecount(p.profile_id, org.org_id),
            venuenames(p.profile_id, org.org_id)
        FROM org
        JOIN public."Profile" p
          ON p.org_id = org.org_id`;
    } else {
      dbQuery = `SELECT
        p.profile_id,
        p.profile_name,
        p.description,
        p.profile_type_id,
        p.default_profile,
        p.profile_configuration,
        org.org_id,
        org.display_name,
        infracount(p.profile_id, org.org_id),
        venuecount(p.profile_id, org.org_id),
        venuenames(p.profile_id, org.org_id)
      FROM public."Profile"
      p
      inner join (select * from public."Organization" where org_id = ${orgId} and is_active=true) org on org.org_id = p.org_id`;
    }

    dbQuery += ` and
      ${str}
      order by ${orderBy} ${order}
      limit ${limit}
      offset ${offset};`

    return dbQuery;
  }

  static getProfilesOfVenue(
    orgId: number,
    venueId: number,
    venueIds: any,
    children: boolean,
    profileType: any,
    order: string,
    orderBy: string,
    limit: number,
    offset: number,
    search?: string
  ): string {
    var str: string = `p.is_active=true`;

    if (profileType.length) {
      str += ` and p.profile_type_id in (${profileType.join()})`;
    }

    if (search) {
      str += ` and ( p.profile_name ilike '%${search}%'
                or p.description ilike '%${search}%'
                or ven.name ilike '%${search}%'
              ) `;
    }

    if (venueIds.length) {
      str += ` and ven.venue_id in (${venueIds.join(',')})`
    }

    var dbQuery: string = ``;

    if (children) {
      dbQuery = `WITH ven AS (
            SELECT venue_id, parent_venue_id, children, name, ap_profile_id, rf_profile_id, switch_profile_id, org_id
            FROM public."Venue" v
            WHERE (v.venue_id = ${venueId} OR v.venue_id = ANY(
              SELECT unnest(children) FROM public."Venue" WHERE venue_id = ${venueId}
            ))
            AND v.is_active = true
            AND v.org_id = ${orgId}
        )
        SELECT DISTINCT
            p.profile_id,
            p.profile_name,
            p.description,
            p.profile_type_id,
            p.default_profile,
            p.profile_configuration,
            ven.org_id,
            infracount(p.profile_id, ven.org_id),
            venuecount(p.profile_id, ven.org_id),
            venuenames(p.profile_id, ven.org_id)
        FROM ven
        LEFT JOIN public."Infrastructure" infra
          ON infra.venue_id = ven.venue_id
          AND infra.is_active = true
        LEFT JOIN public."Profile" p
          ON p.profile_id in (ven.ap_profile_id,ven.rf_profile_id,ven.switch_profile_id) or
          p.profile_id in (infra.ap_profile_id, infra.rf_profile_id, infra.switch_profile_id)
        WHERE p.profile_id IS NOT NULL`;
    } else {
      dbQuery = `SELECT DISTINCT
        p.profile_id,
        p.profile_name,
        p.description,
        p.profile_type_id,
        p.default_profile,
        p.profile_configuration,
        org.org_id,
        org.display_name,
        infracount(p.profile_id, ${orgId}),
        venuecount(p.profile_id, ${orgId}),
        venuenames(p.profile_id, ${orgId})
      FROM public."Profile" p
      LEFT JOIN (select * from public."Venue" where venue_id = ${venueId} and is_active=true and org_id = ${orgId}) ven
        ON p.profile_id in (ven.rf_profile_id, ven.ap_profile_id, ven.switch_profile_id)
      LEFT JOIN public."Infrastructure" infra
        ON infra.venue_id = ven.venue_id
        AND infra.is_active = true
        AND p.profile_id in (infra.ap_profile_id, infra.rf_profile_id, infra.switch_profile_id)
      INNER JOIN (select * from public."Organization" where org_id = ${orgId}) org
        ON p.org_id = org.org_id`;
    }

    dbQuery += ` and
      ${str}
      order by ${orderBy} ${order}
      limit ${limit}
      offset ${offset};`

    return dbQuery;
  }

  static getProfilesCount(
    orgId: number,
    orgIds: any,
    venueIds: any,
    venueId: number,
    children: boolean,
    search?: string
  ): string {
    var dbQuery = ``;
    var _search = `p.is_active = true`;
    if (search) {
      var profileTypes = []
      if (search.includes("ap") && search.length <= 2) {
        profileTypes.push(1)
      }
      if (search.includes("rf") && search.length <= 2) {
        profileTypes.push(2)
      }
      if (search.includes("switch") && search.length <= 6) {
        profileTypes.push(3)
      }

      if (profileTypes.length > 0) {
        _search += ` and (p.profile_name ilike '%${search}%' or p.description ilike '%${search}%' or p.profile_type_id in (${profileTypes.join(',')}))`;
      }else{
        _search += ` and (p.profile_name ilike '%${search}%' or p.description ilike '%${search}%')`;
      }
    }

    if (orgIds.length) {
      _search += ` and p.org_id in (${orgIds.join(',')})`
    }

    if (venueIds.length) {
      _search += ` and ven.venue_id in (${venueIds.join(',')})`
    }

    if (venueId) {

      if (children) {
        dbQuery = `WITH ven as (
            select unnest(array_append(children, ${venueId})) as venue_id, ap_profile_id, rf_profile_id, switch_profile_id from "Venue" where is_active = true and org_id = ${orgId}
          )
          SELECT DISTINCT
              count(DISTINCT CASE WHEN p.profile_type_id = 1 THEN p.profile_id END) as "apProfileCount",
              count(DISTINCT CASE WHEN p.profile_type_id = 2 THEN p.profile_id END) as "rfProfileCount",
              count(DISTINCT CASE WHEN p.profile_type_id = 3 THEN p.profile_id END) as "switchProfileCount"
          FROM ven
          LEFT JOIN public."Infrastructure" infra
          ON infra.venue_id = ven.venue_id
          AND infra.is_active = true
          JOIN public."Profile" p
              ON p.org_id = ${orgId} and p.profile_id in (ven.ap_profile_id, ven.rf_profile_id, ven.switch_profile_id, infra.ap_profile_id, infra.rf_profile_id, infra.switch_profile_id) and ${_search}`;
      } else {
        dbQuery = `SELECT
          count(DISTINCT CASE WHEN p.profile_type_id = 1 THEN p.profile_id END) as "apProfileCount",
          count(DISTINCT CASE WHEN p.profile_type_id = 2 THEN p.profile_id END) as "rfProfileCount",
          count(DISTINCT CASE WHEN p.profile_type_id = 3 THEN p.profile_id END) as "switchProfileCount"
        FROM public."Venue" ven
        LEFT JOIN public."Infrastructure" infra
          ON infra.venue_id = ven.venue_id
          AND infra.is_active = true
        JOIN public."Profile" p
              ON p.org_id = ${orgId} and p.profile_id in (ven.ap_profile_id, ven.rf_profile_id, ven.switch_profile_id, infra.ap_profile_id, infra.rf_profile_id, infra.switch_profile_id)
        WHERE ven.venue_id = ${venueId} and ven.is_active = true and ${_search}`;
      }

    } else {

      if (children) {

        dbQuery = `WITH org as (
            select unnest(array_append(children, ${orgId})) as org_id from "Organization" where is_active = true and org_id = ${orgId}
          )
          SELECT DISTINCT
              COUNT(DISTINCT CASE WHEN p.profile_type_id = 1 THEN p.profile_id END) AS "apProfileCount",
              COUNT(DISTINCT CASE WHEN p.profile_type_id = 2 THEN p.profile_id END) AS "rfProfileCount",
              COUNT(DISTINCT CASE WHEN p.profile_type_id = 3 THEN p.profile_id END) AS "switchProfileCount"
          FROM public."Profile" p
          JOIN org
              ON p.org_id = org.org_id and ${_search}`

      } else {

        dbQuery = `with
          apcount as (select count(profile_id) as "apProfileCount" from public."Profile" p where p.is_active=true and p.profile_type_id = 1 and p.org_id = ${orgId} and ${_search}),
          rfcount as(select count(profile_id) as "rfProfileCount" from public."Profile" p where p.is_active=true and p.profile_type_id = 2  and p.org_id = ${orgId} and ${_search}),
          switchcount as (select count(profile_id) as "switchProfileCount" from public."Profile" p where p.is_active=true and p.profile_type_id = 3 and p.org_id = ${orgId} and ${_search})
            select * from rfcount,apcount,switchcount`;
      }

    }


    return dbQuery;
  }


  static buildParentPath(
    orgId: number,
  ): string {

    const dbQuery: string = `with recursive parent_info AS
      (select org_id, parent_org_id, 1 as depth
      from "Organization" where org_id = ${orgId} and is_active = true
      union all
      select
      org.org_id, org.parent_org_id, depth + 1 as depth
      from parent_info
      inner join "Organization" org on
      (parent_info.parent_org_id = org.org_id and org.is_active = true)
      ),
      sort_org as (
      select * from parent_info where parent_org_id is not null order by depth desc
      )
      select coalesce(array_agg(parent_org_id),'{}') as parent_path from sort_org`;
    return dbQuery;
  }

  static getInfraError(err: any) {
    let errorValue = err?.error || err;

    var customError: customErrorBody = {
      statusCode: 500,
      message: ErrorMessage.SOMETHING_WENT_WRONG,
      code: ErrorCode.SOMETHING_WENT_WRONG,
    };
    if (EError.includes(Util.extractErrorCode(errorValue))) {
      customError = {
        statusCode: 503,
        message: ErrorMessage.INFRA_DOWN,
        code: ErrorCode.INFRA_DOWN + ErrorCode.INFRA_OFFSET,
      };
    } else if (Util.isHttpError(errorValue)) {
      const code: any = Util.extractStatusCodeWithAnyType(errorValue).toString();

      if (code.length && (code[0] === "4" || code[0] === "5")) {
        customError = {
          statusCode: Number(code) || 500,
          message:
            Util.extractErrorMessage(errorValue) ||
            ErrorMessage.SOMETHING_WENT_WRONG,
          code:
            Util.extractErrorCode(errorValue) ||
            ErrorCode.SOMETHING_WENT_WRONG,
        };
      } else if (EError.includes(code)) {
        customError = {
          statusCode: 503,
          message: ErrorMessage.INFRA_DOWN,
          code: ErrorCode.INFRA_DOWN + ErrorCode.INFRA_OFFSET,
        };
      }
    } else {
      customError = {
        statusCode: 503,
        message: ErrorMessage.INFRA_DOWN,
        code: ErrorCode.INFRA_DOWN + ErrorCode.INFRA_OFFSET,
      };
    }
    return customError;
  }

  static async getISOCountryCode(address: string, infraTypeId: number): Promise<string> {

    let i = address.lastIndexOf(",");
    let country: string = address.substring(i + 1);
    country = country.trim();

    var iso: string;
    if (isoCodes[country]) {
      iso = isoCodes[country];
    } else {
      iso = "US";
    }

    const deviceTypes = await global.infraTypeCache.get(infraTypeId);

    if(deviceTypes && deviceTypes?.ports && deviceTypes?.ports?.apCapabilities && deviceTypes?.ports?.apCapabilities?.supportedCountries.includes("EU") && euCodes.includes(iso)){
      iso = "EU";
    }

    return iso;
  }


  static getVenueCount(networkId: number): string {
    const dbQuery: string = `
    select count(*) from public."Venue" where public."Venue".venue_id in (select venueId from public."AttachedNetwork" where networkId=${networkId}) and public."Venue".is_active=true
    `;
    return dbQuery;
  }

  static getInfrastructureCount(networkId: number): string {
    const dbQuery: string = `
    select count(*) from Public."Infrastructure" Inner join
    (select * from Public."Venue" Inner Join Public."AttachedNetwork" on ( Public."Venue".venue_id = Public."AttachedNetwork".venueId and Public."Venue".is_active=true and Public."AttachedNetwork".networkId = ${networkId})) network
    on public."Infrastructure".venue_id = network.venueId  and public."Infrastructure".is_active=true
    `;
    return dbQuery;
  }

  static extractKafkaPayload(kafkaMessageString: string) {
    try {
      if (!kafkaMessageString) {
        return {id: '', category: '', data: ''}
      }
      let kafkaMessage: KafkaMessage = JSON.parse(kafkaMessageString)
      if (!kafkaMessage.id) {
        return {id: '', category: '', data: ''}
      }
      if (!kafkaMessage.message || !kafkaMessage.message.category || !kafkaMessage.message.data) {
        return {id: kafkaMessage.id, category: '', data: ''}
      }
      return {id: kafkaMessage.id, category: kafkaMessage.message.category, data: JSON.stringify(kafkaMessage.message.data)}
    } catch (e) {
      return {id: '', category: '', data: ''}
    }
  }

  static converPermissionToJson(list: string[]): object {
    let obj: any = {}
    Object.values(PERMISSION).forEach(val => {
      let tag = val.TAG
      if (val.TAG != PERMISSION.LEVEL.TAG) {
        let sub = list.filter((x: any) => x.includes(':' + val.TAG)).sort((a, b) => (a > b ? -1 : 1))
        if (sub.length) {
          obj['manage' + tag.charAt(0).toUpperCase() + tag.slice(1)] = parseInt(sub[0].charAt(0));
        }
      }
    });
    return obj
  }

  static sessionId(req: Request): number {
    if (
      req.headers['session-id']
    ) {
      return parseInt(req.headers['session-id'] as string) || 0
    }
    return 0;
  }

  static getPermissionId(session_id: number = 0, orgs: {orgId: number}[] = []): number | void {
    try {
      if (!session_id) {
        return
      }
      if (orgs.some((it: {orgId: number}) => it.orgId == session_id)) {
        return session_id
      }
      const found = orgs.find((it: {orgId: number, children?: number[]}) => it.children?.includes(session_id))
      if (found) {
        return found.orgId
      }
      return

    } catch (e) {
      return
    }
  }

  static vfunForSession(this: any, sessionId: number): number | void {
    try {
      if (!sessionId) {
        return CONSTANT.HIERARCHY.INVALID
      }
      if (this.permissionId == sessionId) {
        return CONSTANT.HIERARCHY.VALIDATED
      }

      return this.isShastaAdmin ? CONSTANT.HIERARCHY.VALIDATED : CONSTANT.HIERARCHY.NEED_VALIDATION
    } catch (e) {
      return CONSTANT.HIERARCHY.INVALID
    }
  }

  static vfunForPermission(this: any, sessionId: number): number | void {
    try {
      if (!sessionId) {
        return
      }
      if (this.orgs.some((it: {orgId: number}) => it.orgId == sessionId)) {
        return sessionId
      }
      const found = this.orgs.find((it: {orgId: number, children?: number[]}) => it.children?.includes(sessionId))
      if (found) {
        return found.orgId
      }
      return
    } catch (e) {
      return
    }
  }

}
