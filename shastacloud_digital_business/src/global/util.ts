const crypto = require("crypto")
import {HttpErrors, Request} from "@loopback/rest";
import {EError} from '../utils/error';


export class Util {

  static formatDate(date: Date): string {
    if (!(date instanceof Date)) {
      throw new Error('Invalid "date" argument. You must pass a date instance')
    }
    return date.toISOString().replace('-', '/').replace('-', '/').replace('T', ' ').slice(0, -5)
  }

  static getHierarchyFilter(where: object, fields: object, relation: string, cLevel: number) {
    if (cLevel < 1) {
      return []
    }

    if (cLevel == 1) {

      return [{
        relation: relation,
        scope: {
          where: where,
          fields: fields,
        }
      }]

    } else {

      var array = Util.getHierarchyFilter(where, fields, relation, cLevel - 1) as any
      var subOject = {
        relation: relation,
        scope: {
          where: where,
          fields: fields,
          include: array
        }
      }
      return [subOject] as any
    }

  }

  static decodeToken(token: any) {

    if (token == null) {
      return token;
    }

    var base64Url = token.split('.')[1];
    var base64 = base64Url.replace(/-/g, '+').replace(/_/g, '/');
    var jsonPayload = decodeURIComponent(Buffer.from(base64, 'base64').toString().split('').map(function (c) {
      return '%' + ('00' + c.charCodeAt(0).toString(16)).slice(-2);
    }).join(''));

    return JSON.parse(jsonPayload);

  }

  static emailVerify = {
    value: /^(([^<>()\[\]\\.,;:\s@"]+(\.[^<>()\[\]\\.,;:\s@"]+)*)|(".+"))@((\[[0-9]{1,3}\.[0-9]{1,3}\.[0-9]{1,3}\.[0-9]{1,3}\])|(([a-zA-Z\-0-9]+\.)+[a-zA-Z]{2,}))$/,
    message: 'Invalid Email Format',
  }
  static EError: string[] = ['ETIMEDOUT', 'ENOTFOUND', 'ECONNREFUSED', 'ECONNRESET', 'ERR_CANCELED']
  static accessToken(req: Request) {
    {
      if (
        req.headers.authorization &&
        req.headers.authorization.split(' ')[0] === 'Bearer'
      ) {
        return req.headers.authorization.split(' ')[1] as string;
      } else if (req.query && req.query.access_token) {
        return req.query.access_token as string;
      }
      return '';
    }
  }

  static shrinkString(val: string): string {
    if (!val) {
      return '';
    }
    let newval = val.replace(/\s/g, "").toLocaleLowerCase();
    return newval.replace(/[^a-zA-Z0-9 ]/g, "") + Util.getRandomInt(100, 999).toString();
  }
  static getRandomInt(min: number, max: number) {
    min = Math.ceil(min);
    max = Math.floor(max);
    return Math.floor(Math.random() * (max - min) + min); //The maximum is exclusive and the minimum is inclusive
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
  static isValidPhone(phoneNumber: string) {
    console.log("Checking started Phone Number after REGEX : ");
    var re = new RegExp(/^(\+\d{1,3})?\(?\d{3}\)?\d{3}\d{4}$/)
    var found = re.test(phoneNumber);
    return found;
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

  static convertMultipleSpace(data: any) {
    if (data.addressLine) {
      data.addressLine = data.addressLine.replace(/\s\s+/g, ' ')
    }
    if (data.state) {
      data.state = data.state.replace(/\s\s+/g, ' ')
    }
    if (data.city) {
      data.city = data.city.replace(/\s\s+/g, ' ')
    }
    if (data.zipCode) {
      data.zipCode = data.zipCode.replace(/\s\s+/g, ' ')
    }
    return data
  }

  static getAuthIdentityId(token: any) {
    if (!token) {
      return null;
    }
    const d = Util.decodeToken(token);
    if (!d) {
      return null;
    }
    if (d.hasOwnProperty('sub')) {
      return d['sub'];
    }
    return null;
  }

  static throwError(statusCode: number, message: string) {
    const customError: CustomError = {
      statusCode: statusCode || 500,
      message:
        message || "Sorry something went wrong. Please try again after sometime",
    };
    throw customError;
  }

  static throwCustomError(statusCode: number, message: string, errorCode: number) {
    var error: customErrorBody = {
      statusCode: statusCode,
      message: message,
      code: errorCode
    }

    throw error
  }





  static isNumeric(str: any) {
    if (typeof str != "string") return false
    return !isNaN(str as any) &&
      !isNaN(parseFloat(str))
  }
  static throwFreshdeskError(err: any) {
    let errorValue = err?.error || err
    var customError: customErrorBody = {
      statusCode: 500,
      message: ErrorMessage.SOMETHING_WENT_WRONG,
      code: ErrorCode.SOMETHING_WENT_WRONG + ErrorCode.FRESH_DESK_OFFSET
    };
    if (EError.includes(Util.extractErrorCode(errorValue))) {
      customError = {
        statusCode: 503,
        message: ErrorMessage.FRESH_DESK_DOWN,
        code: ErrorCode.FRESH_DESK_DOWN + ErrorCode.FRESH_DESK_OFFSET
      }
    }
    else if (Util.isHttpError(errorValue)) {
      const code: any = Util.extractStatusCodeWithAnyType(errorValue).toString()
      if (code.length && (code[0] === '4' || code[0] === '5')) {
        customError = {
          statusCode: Number(code) || 500,
          message: Util.buildErrorMessage(Util.extractErrorMessage(errorValue) || ErrorMessage.SOMETHING_WENT_WRONG, Number(code) || 500),
          code: (Util.extractErrorCode(errorValue) || ErrorCode.SOMETHING_WENT_WRONG) + ErrorCode.FRESH_DESK_OFFSET
        };
      } else if (EError.includes(code)) {
        customError = {
          statusCode: 503,
          message: ErrorMessage.FRESH_DESK_DOWN,
          code: ErrorCode.TIP_PROV_DOWN + ErrorCode.FRESH_DESK_OFFSET
        }
      }
    } else {
      customError = {
        statusCode: 503,
        message: ErrorMessage.FRESH_DESK_DOWN,
        code: ErrorCode.TIP_PROV_DOWN + ErrorCode.FRESH_DESK_OFFSET
      }
    }
    throw customError
  }
  static getFreshdeskError(err: any) {
    let errorValue = err?.error || err
    var customError: customErrorBody = {
      statusCode: 500,
      message: ErrorMessage.SOMETHING_WENT_WRONG,
      code: ErrorCode.SOMETHING_WENT_WRONG + ErrorCode.FRESH_DESK_OFFSET
    };
    if (EError.includes(Util.extractErrorCode(errorValue))) {
      customError = {
        statusCode: 503,
        message: ErrorMessage.FRESH_DESK_DOWN,
        code: ErrorCode.FRESH_DESK_DOWN + ErrorCode.FRESH_DESK_OFFSET
      }
    }
    else if (Util.isHttpError(errorValue)) {
      const code: any = Util.extractStatusCodeWithAnyType(errorValue).toString()
      if (code.length && (code[0] === '4' || code[0] === '5')) {
        customError = {
          statusCode: Number(code) || 500,
          message: Util.buildErrorMessage(Util.extractErrorMessage(errorValue) || ErrorMessage.SOMETHING_WENT_WRONG, Number(code) || 500),
          code: (Util.extractErrorCode(errorValue) || ErrorCode.SOMETHING_WENT_WRONG) + ErrorCode.FRESH_DESK_OFFSET
        };
      } else if (EError.includes(code)) {
        customError = {
          statusCode: 503,
          message: ErrorMessage.FRESH_DESK_DOWN,
          code: ErrorCode.TIP_PROV_DOWN + ErrorCode.FRESH_DESK_OFFSET
        }
      }
    } else {
      customError = {
        statusCode: 503,
        message: ErrorMessage.FRESH_DESK_DOWN,
        code: ErrorCode.TIP_PROV_DOWN + ErrorCode.FRESH_DESK_OFFSET
      }
    }
    return customError
  }

  static throwAuth0Error(err: any) {
    throw Util.getAuth0Error(err)
  }
  static getAuth0Error(err: any) {
    let errorValue = err?.error || err
    var customError: customErrorBody = {
      statusCode: 500,
      message: ErrorMessage.SOMETHING_WENT_WRONG,
      code: ErrorCode.SOMETHING_WENT_WRONG + ErrorCode.AUTH0_OFFSET
    };
    if (EError.includes(Util.extractErrorCode(errorValue))) {
      customError = {
        statusCode: 503,
        message: ErrorMessage.AUTH0_DOWN,
        code: ErrorCode.AUTH0_DOWN + ErrorCode.AUTH0_OFFSET
      }
    }
    else if (Util.isHttpError(errorValue)) {
      const code: any = Util.extractStatusCodeWithAnyType(errorValue).toString()
      if (code.length && (code[0] === '4' || code[0] === '5')) {
        customError = {
          statusCode: Number(code) || 500,
          message: Util.buildErrorMessage(Util.extractErrorMessage(errorValue) || ErrorMessage.SOMETHING_WENT_WRONG, Number(code) || 500),
          code: (Util.extractErrorCode(errorValue) || ErrorCode.SOMETHING_WENT_WRONG) + ErrorCode.AUTH0_OFFSET
        };
      } else if (EError.includes(code)) {
        customError = {
          statusCode: 503,
          message: ErrorMessage.AUTH0_DOWN,
          code: ErrorCode.AUTH0_DOWN + ErrorCode.AUTH0_OFFSET
        }
      }
    } else {
      customError = {
        statusCode: 503,
        message: ErrorMessage.AUTH0_DOWN,
        code: ErrorCode.AUTH0_DOWN + ErrorCode.AUTH0_OFFSET
      }
    }
    return customError
  }
  static getOrgError(err: any) {
    let errorValue = err?.error || err

    var customError: customErrorBody = {
      statusCode: 500,
      message: ErrorMessage.SOMETHING_WENT_WRONG,
      code: ErrorCode.SOMETHING_WENT_WRONG
    };
    if (EError.includes(Util.extractErrorCode(errorValue))) {
      customError = {
        statusCode: 503,
        message: ErrorMessage.ORG_DOWN,
        code: ErrorCode.ORG_DOWN + ErrorCode.ORG_OFFSET
      }
    }
    else if (Util.isHttpError(errorValue)) {
      const code: any = Util.extractStatusCodeWithAnyType(errorValue).toString()

      if (code.length && (code[0] === '4' || code[0] === '5')) {
        customError = {
          statusCode: Number(code) || 500,
          message: Util.extractErrorMessage(errorValue) || ErrorMessage.SOMETHING_WENT_WRONG,
          code: (Util.extractErrorCode(errorValue) || ErrorCode.SOMETHING_WENT_WRONG)
        };
      } else if (EError.includes(code)) {
        customError = {
          statusCode: 503,
          message: ErrorMessage.ORG_DOWN,
          code: ErrorCode.ORG_DOWN + ErrorCode.ORG_OFFSET
        }
      }
    } else {
      customError = {
        statusCode: 503,
        message: ErrorMessage.ORG_DOWN,
        code: ErrorCode.ORG_DOWN + ErrorCode.ORG_OFFSET
      }
    }
    return customError
  }
  static getVenueError(err: any) {
    let errorValue = err?.error || err

    var customError: customErrorBody = {
      statusCode: 500,
      message: ErrorMessage.SOMETHING_WENT_WRONG,
      code: ErrorCode.SOMETHING_WENT_WRONG
    };
    if (Util.EError.includes(Util.extractErrorCode(errorValue))) {
      customError = {
        statusCode: 503,
        message: ErrorMessage.VENUE_DOWN,
        code: ErrorCode.VENUE_DOWN + ErrorCode.VENUE_OFFSET
      }
    }
    else if (Util.isHttpError(errorValue)) {
      const code: any = Util.extractStatusCodeWithAnyType(errorValue).toString()

      if (code.length && (code[0] === '4' || code[0] === '5')) {
        customError = {
          statusCode: Number(code) || 500,
          message: Util.extractErrorMessage(errorValue) || ErrorMessage.SOMETHING_WENT_WRONG,
          code: Util.extractErrorCode(errorValue) || ErrorCode.SOMETHING_WENT_WRONG
        };
      } else if (Util.EError.includes(code)) {
        customError = {
          statusCode: 503,
          message: ErrorMessage.VENUE_DOWN,
          code: ErrorCode.VENUE_DOWN + ErrorCode.VENUE_OFFSET
        }
      }
    } else {
      customError = {
        statusCode: 503,
        message: ErrorMessage.VENUE_DOWN,
        code: ErrorCode.VENUE_DOWN + ErrorCode.VENUE_OFFSET
      }
    }
    return customError
  }

  static throwInternalError(err: any) {
    throw Util.getInternalError(err)
  }
  static getInternalError(err: any) {
    let errorValue = err?.error || err
    var customError: customErrorBody = {
      statusCode: Util.extractErrorCode(errorValue),
      message: Util.extractErrorMessage(errorValue) || ErrorMessage.SOMETHING_WENT_WRONG,
      code: Util.extractErrorCode(errorValue) || ErrorCode.SOMETHING_WENT_WRONG
    };
    const code: any = Util.extractStatusCodeWithAnyType(errorValue).toString()
    if (EError.includes(Util.extractErrorCode(errorValue))) {
      customError = {
        statusCode: 503,
        message: ErrorMessage.DB_DOWN,
        code: ErrorCode.DB_DOWN
      }
    }
    else if (code.length && (code[0] === '4' || code[0] === '5')) {
      customError = {
        statusCode: Number(code) || 500,
        message: Util.buildErrorMessage(Util.extractErrorMessage(errorValue) || ErrorMessage.SOMETHING_WENT_WRONG, Number(code) || 500),
        code: Util.extractErrorCode(errorValue) || ErrorCode.SOMETHING_WENT_WRONG
      };
    } else if (EError.includes(code)) {
      customError = {
        statusCode: 503,
        message: ErrorMessage.DB_DOWN,
        code: ErrorCode.DB_DOWN
      }
    }
    return customError
  }

  static validatVenueName(name: string) {
    var regex = /^[a-zA-Z0-9,\-_#' ]{2,30}$/;
    return regex.test(name);
  }

  static getTipGTWError(err: any) {
    let errorValue = err?.error || err
    var customError: customErrorBody = {
      statusCode: 500,
      message: ErrorMessage.SOMETHING_WENT_WRONG,
      code: ErrorCode.SOMETHING_WENT_WRONG + ErrorCode.TIP_GTW_OFFSET
    };
    if (EError.includes(Util.extractErrorCode(errorValue))) {
      customError = {
        statusCode: 503,
        message: ErrorMessage.TIP_GTW_DOWN,
        code: ErrorCode.TIP_GTW_DOWN + ErrorCode.TIP_GTW_OFFSET
      }
    }
    else if (Util.isHttpError(errorValue)) {
      const code: any = Util.extractStatusCodeWithAnyType(errorValue).toString()
      if (code.length && (code[0] === '4' || code[0] === '5')) {
        customError = {
          statusCode: Number(code) || 500,
          message: Util.buildErrorMessage(Util.extractErrorMessage(errorValue) || ErrorMessage.SOMETHING_WENT_WRONG, Number(code) || 500),
          code: (Util.extractErrorCode(errorValue) || ErrorCode.SOMETHING_WENT_WRONG) + ErrorCode.TIP_GTW_OFFSET
        };
      } else if (EError.includes(code)) {
        customError = {
          statusCode: 503,
          message: ErrorMessage.TIP_GTW_DOWN,
          code: ErrorCode.TIP_GTW_DOWN + ErrorCode.TIP_GTW_OFFSET
        }
      }
    } else {
      customError = {
        statusCode: 503,
        message: ErrorMessage.TIP_GTW_DOWN,
        code: ErrorCode.TIP_GTW_DOWN + ErrorCode.TIP_GTW_OFFSET
      }
    }
    return customError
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
    if (typeof err == 'string') {
      return err
    }
    if (!err) {
      return ErrorMessage.SOMETHING_WENT_WRONG
    }
    let errorValue = err?.error || err
    if (errorValue.hasOwnProperty('response') && errorValue?.response.hasOwnProperty('data')) {
      if (errorValue?.response?.data == ' ') {
        return Util.extractErrorMessage(errorValue?.response?.statusText)
      }
      return Util.extractErrorMessage(errorValue?.response?.data)
    }
    if (errorValue.hasOwnProperty('message')) {
      return errorValue.message
    }
    if (errorValue.hasOwnProperty('detail')) {
      return errorValue.detail
    }
    if (errorValue.hasOwnProperty('ErrorDescription')) {
      let e = errorValue.ErrorDescription
      if (typeof e == 'string' && e.includes(":")) {
        const spitE = e.split(":");
        if (spitE.length > 1) {
          return spitE[1]
        }
      }
      return e
    }
    return ErrorMessage.SOMETHING_WENT_WRONG
  }


  static toArray(data: string, isNumber: boolean = true): any {
    if (!data || typeof data != 'string') {
      return []
    }
    const format = /[!@#$ %^&*()_+\-=\[\]{};':"\\/.<>\/?]/;
    if (isNumber && format.test(data)) {

      return []
    }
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


  static buildErrorMessage(message: any, statusCode: number) {
    if (typeof message == 'string') {
      try {
        const m: any = JSON.parse(message)
        console.log(m)
        if (statusCode == 401 || statusCode == 403) {
          return ErrorMessage.NOT_AUTHORIZED
        }
        return ErrorMessage.SOMETHING_WENT_WRONG
      } catch (e) {
        return message
      }
    } else {
      return ErrorMessage.SOMETHING_WENT_WRONG
    }
  }
  static extractErrorCode(err: any): any {
    if (typeof err == 'string') {
      return ErrorCode.SOMETHING_WENT_WRONG
    }
    if (!err) {
      return ErrorCode.SOMETHING_WENT_WRONG
    }
    let errorValue = err?.error || err
    if (errorValue.hasOwnProperty('response') && errorValue?.response.hasOwnProperty('data')) {
      return Util.extractErrorCode(errorValue?.response?.data)
    }
    if (errorValue.hasOwnProperty('code')) {
      if (errorValue.code == 'invalid_token') {
        return 401
      }
      return errorValue.code
    }
    if (errorValue.hasOwnProperty('errorCode')) {
      return errorValue.errorCode
    }
    if (errorValue.hasOwnProperty('ErrorCode')) {
      return errorValue.ErrorCode
    }
    return ErrorCode.SOMETHING_WENT_WRONG
  }
  static extractStatusCode(err: any): any {
    if (!err || typeof err == 'string') {
      return 500
    }
    let errorValue = err?.error || err
    return Number(errorValue?.statusCode || errorValue?.status || errorValue?.response?.status || errorValue?.response?.statusCode || 500) || 500
  }
  static extractStatusCodeWithAnyType(err: any): any {
    if (!err || typeof err == 'string') {
      return 500
    }
    let errorValue = err?.error || err
    return errorValue?.statusCode || errorValue?.status || errorValue?.response?.status || errorValue?.response?.statusCode || 500
  }
  static isHttpError(err: any) {

    if (typeof err == 'string' || !err) {
      return false
    }
    let errorValue = err?.error || err
    return HttpErrors.isHttpError(errorValue) ||
      (errorValue as HttpErrors.HttpError).statusCode ||
      (errorValue as HttpErrors.HttpError).status ||
      (errorValue?.response && errorValue?.response?.status) ||
      (errorValue?.response && errorValue?.response?.statusCode)

  }
  static codeList: any = {
    required: (val: any) => `Missing ${val?.info?.missingProperty || 'data'} in the request`,
    type: (val: any) => `Invalid ${Util.extractString(val?.path)} received in the request`,
    enum: (val: any) => `Invalid ${Util.extractString(val?.path)} received in the request`,
    format: (val: any) => `Invalid ${Util.extractString(val?.path)} received in the request`,
    uniqueItems: (val: any) => `Invalid ${Util.extractString(val?.path)} received in the request`,
    pattern: (val: any) => `Invalid ${Util.extractString(val?.path)} received in the request`,
    minimum: (val: any) => `${Util.extractString(val?.path)} should be minimum ${val?.info?.limit}`,
    maximum: (val: any) => `${Util.extractString(val?.path)} should be maximum ${val?.info?.limit}`,
    minLength: (val: any) => `${Util.extractString(val?.path)} should be minimum ${val?.info?.limit} characters long`,
    maxLength: (val: any) => `${Util.extractString(val?.path)} should be maximum ${val?.info?.limit} characters long`,
    additionalProperties: (val: any) => `Additional property not allowed '${val?.info?.additionalProperty}'`
  }
  static mapErrorMessage(err: any) {
    try {
      if (err?.statusCode == 422 || err?.status == 422) {
        const details = err?.details
        if (!details || !Array.isArray(details) || (Array.isArray(details) && !details.length)) {
          return err
        }
        err.message = Util.codeList[err?.details[0]?.code]
          ? Util.codeList[err?.details[0]?.code](err?.details[0])
          : err?.message
        return err
      } else {
        return err
      }
    } catch (e) {
      console.log(e)
      return e
    }
  }
  static extractString(val: any, spit: string = '/') {
    if (!val || typeof val != 'string') {
      return 'data'
    }
    let valList = val.split(spit)
    if (Array.isArray(valList) && valList.length) {
      valList = valList.filter((item: any) => item).filter((item: any) => !Util.isNumeric(item))
      if (valList.length) {
        return valList[valList.length - 1]
      }
    }
    return val
  }
  static stringifyError(err: any) {
    try {
      if (!err || typeof err == 'string') {
        return err
      }
      const m = JSON.stringify(err)
      if (!m || m == '{}') {
        return err
      }
      return m
    } catch (e) {
      return err
    }
  }

  static getTipAuthError(err: any) {
    let errorValue = err?.error || err
    var customError: customErrorBody = {
      statusCode: 500,
      message: ErrorMessage.SOMETHING_WENT_WRONG,
      code: ErrorCode.SOMETHING_WENT_WRONG
    };
    if (EError.includes(Util.extractErrorCode(errorValue))) {
      customError = {
        statusCode: 503,
        message: ErrorMessage.TIP_AUTH_DOWN,
        code: ErrorCode.TIP_AUTH_DOWN
      }
    }
    else if (Util.isHttpError(errorValue)) {
      const code: any = Util.extractStatusCodeWithAnyType(errorValue).toString()
      if (code.length && (code[0] === '4' || code[0] === '5')) {
        customError = {
          statusCode: Number(code) || 500,
          message: Util.buildErrorMessage(Util.extractErrorMessage(errorValue) || ErrorMessage.SOMETHING_WENT_WRONG, Number(code) || 500),
          code: (Util.extractErrorCode(errorValue) || ErrorCode.SOMETHING_WENT_WRONG)
        };
      } else if (EError.includes(code)) {
        customError = {
          statusCode: 503,
          message: ErrorMessage.TIP_AUTH_DOWN,
          code: ErrorCode.TIP_AUTH_DOWN
        }
      }
    } else {
      customError = {
        statusCode: 503,
        message: ErrorMessage.TIP_AUTH_DOWN,
        code: ErrorCode.TIP_AUTH_DOWN
      }
    }
    return customError
  }

  static getGithubError(err: any) {
    let errorValue = err?.error || err
    var customError: customErrorBody = {
      statusCode: 500,
      message: ErrorMessage.SOMETHING_WENT_WRONG,
      code: ErrorCode.SOMETHING_WENT_WRONG + ErrorCode.GITHUB_OFFSET
    };
    if (EError.includes(Util.extractErrorCode(errorValue))) {
      customError = {
        statusCode: 503,
        message: ErrorMessage.GITHUB_DOWN,
        code: ErrorCode.GITHUB_DOWN + ErrorCode.GITHUB_OFFSET
      }
    }
    else if (Util.isHttpError(errorValue)) {
      const code: any = Util.extractStatusCodeWithAnyType(errorValue).toString()
      if (code.length && (code[0] === '4' || code[0] === '5')) {
        customError = {
          statusCode: Number(code) || 500,
          message: Util.buildErrorMessage(Util.extractErrorMessage(errorValue) || ErrorMessage.SOMETHING_WENT_WRONG, Number(code) || 500),
          code: (Util.extractErrorCode(errorValue) || ErrorCode.SOMETHING_WENT_WRONG) + ErrorCode.GITHUB_OFFSET
        };
      } else if (EError.includes(code)) {
        customError = {
          statusCode: 503,
          message: ErrorMessage.GITHUB_DOWN,
          code: ErrorCode.GITHUB_DOWN + ErrorCode.GITHUB_OFFSET
        }
      }
    } else {
      customError = {
        statusCode: 503,
        message: ErrorMessage.GITHUB_DOWN,
        code: ErrorCode.GITHUB_DOWN + ErrorCode.GITHUB_OFFSET
      }
    }
    return customError
  }

  static extractKafkaPayload(kafkaMessageString: string) {
    try {
      if (!kafkaMessageString) {
        return {id: '', category: '', data: ''}
      }

      let kafkaMessage: KafkaMessage = JSON.parse(kafkaMessageString)
      if (!kafkaMessage.id) {
        console.log('id not found')
        return {id: '', category: '', data: ''}
      }

      if (!kafkaMessage.message || !kafkaMessage.message.category || !kafkaMessage.message.data) {
        console.log('no message found')
        return {id: kafkaMessage.id, category: '', data: ''}
      }

      return {id: kafkaMessage.id, category: kafkaMessage.message.category, data: JSON.stringify(kafkaMessage.message.data)}
    } catch (e) {
      console.log(e)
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
