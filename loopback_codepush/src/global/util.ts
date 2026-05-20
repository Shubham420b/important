import { HttpErrors, Request } from "@loopback/rest";
import { EError } from "../util/error";
const moment = require('moment')

export class Util {
    static throwError(statusCode: number, message: string) {
        const customError: CustomError = {
            statusCode: statusCode || 500,
            message:
                message || "Sorry something went wrong. Please try again after sometime",
        };
        throw customError;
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

    static throwCustomError(statusCode: number, message: string, errorCode: number) {
        var error: customErrorBody = {
            statusCode: statusCode,
            message: message,
            code: errorCode
        }

        throw error
    }

    static getHierarchyFilter(where: object, fields: object, relation: string, cLevel: number) {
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
            var array = Util.getHierarchyFilter(where, fields, relation, cLevel - 1) as any;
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
        if (typeof str != "string") return false
        return !isNaN(str as any) &&
            !isNaN(parseFloat(str))
    }
    static getTipError(err: any): customErrorBody {
        let errorValue = err?.error || err
        var customError: customErrorBody = {
            statusCode: 500,
            message: ErrorMessage.SOMETHING_WENT_WRONG,
            code: ErrorCode.SOMETHING_WENT_WRONG + ErrorCode.TIP_PROV_OFFSET
        };
        if (EError.includes(Util.extractErrorCode(errorValue))) {
            customError = {
                statusCode: 503,
                message: ErrorMessage.TIP_PROV_DOWN,
                code: ErrorCode.TIP_PROV_DOWN + ErrorCode.TIP_PROV_OFFSET
            }
        }
        else if (Util.isHttpError(errorValue)) {
            const code: any = Util.extractStatusCodeWithAnyType(errorValue).toString()
            if (code.length && (code[0] === '4' || code[0] === '5')) {
                customError = {
                    statusCode: Number(code) || 500,
                    message: Util.buildErrorMessage(Util.extractErrorMessage(errorValue) || ErrorMessage.SOMETHING_WENT_WRONG, Number(code) || 500),
                    code: (Util.extractErrorCode(errorValue) || ErrorCode.SOMETHING_WENT_WRONG) + ErrorCode.TIP_PROV_OFFSET
                };
            } else if (EError.includes(code)) {
                customError = {
                    statusCode: 503,
                    message: ErrorMessage.TIP_PROV_DOWN,
                    code: ErrorCode.TIP_PROV_DOWN + ErrorCode.TIP_PROV_OFFSET
                }
            }
        } else {
            customError = {
                statusCode: 503,
                message: ErrorMessage.TIP_PROV_DOWN,
                code: ErrorCode.TIP_PROV_DOWN + ErrorCode.TIP_PROV_OFFSET
            }
        }
        return customError
    }
    static throwTipError(err: any) {
        throw Util.getTipError(err)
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
    static throwInternalError(err: any) {
        throw Util.getInternalError(err)
    }
    static formatDate(date: Date): string {
        if (!(date instanceof Date)) {
            throw new Error('Invalid "date" argument. You must pass a date instance')
        }
        return date.toISOString().replace('-', '/').replace('-', '/').replace('T', ' ').slice(0, -5)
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
    static emailVerify = {
        value:
            /^(([^<>()\[\]\\.,;:\s@"]+(\.[^<>()\[\]\\.,;:\s@"]+)*)|(".+"))@((\[[0-9]{1,3}\.[0-9]{1,3}\.[0-9]{1,3}\.[0-9]{1,3}\])|(([a-zA-Z\-0-9]+\.)+[a-zA-Z]{2,}))$/,
        message: "Invalid Email Format",
    };
    static accessToken(req: Request): string {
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
            newval.replace(/[^a-zA-Z0-9 ]/g, "") + Util.getRandomInt(100, 999).toString()
        );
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

    static buildErrorMessage(message: any, statusCode: number) {
        if (typeof message == 'string') {
            try {
                const m: any = JSON.parse(message)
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
    static extractErrorMessage(err: any): any {
        if (typeof err == 'string') {
            return err
        }
        if (!err) {
            return ErrorMessage.SOMETHING_WENT_WRONG
        }
        let errorValue = err?.error || err
        if (errorValue.hasOwnProperty('response') && errorValue?.response.hasOwnProperty('data')) {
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
    static getVenueError(err: any) {
        let errorValue = err?.error || err

        var customError: customErrorBody = {
            statusCode: 500,
            message: ErrorMessage.SOMETHING_WENT_WRONG,
            code: ErrorCode.SOMETHING_WENT_WRONG
        };
        if (EError.includes(Util.extractErrorCode(errorValue))) {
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
            } else if (EError.includes(code)) {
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


    static getInfraError(err: any) {
        let errorValue = err?.error || err

        var customError: customErrorBody = {
            statusCode: 500,
            message: ErrorMessage.SOMETHING_WENT_WRONG,
            code: ErrorCode.SOMETHING_WENT_WRONG
        };
        if (EError.includes(Util.extractErrorCode(errorValue))) {
            customError = {
                statusCode: 503,
                message: ErrorMessage.INFRA_DOWN,
                code: ErrorCode.INFRA_DOWN + ErrorCode.INFRA_OFFSET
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
            } else if (EError.includes(code)) {
                customError = {
                    statusCode: 503,
                    message: ErrorMessage.INFRA_DOWN,
                    code: ErrorCode.INFRA_DOWN + ErrorCode.INFRA_OFFSET
                }
            }
        } else {
            customError = {
                statusCode: 503,
                message: ErrorMessage.INFRA_DOWN,
                code: ErrorCode.INFRA_DOWN + ErrorCode.INFRA_OFFSET
            }
        }
        return customError
    }
    static processDate(startDate: string, endDate: string, offset: number, fillGap: boolean = false, realTime: boolean = false) {
        if (realTime) {
            return { startDate: moment().utc().subtract(6, 'hours').format('YYYY-MM-DD HH:mm:ss'), endDate: moment().utc().format('YYYY-MM-DD HH:mm:ss'), diffDays: 0 }
        }
        let _startDate = moment.utc(startDate).add(offset, 'minutes')
        let _endDate = moment.utc(endDate).add(offset, 'minutes')
        if (_endDate < _startDate) {
            Util.throwCustomError(400, ErrorMessage.INVALID_DATE_PAIR, ErrorCode.INVALID_DATE_PAIR)
        }
        const now: any = moment().utc()
        // if (_endDate > now.add(1, 'days')) {
        //     Util.throwCustomError(400, ErrorMessage.INVALID_END_DATE, ErrorCode.INVALID_END_DATE)
        // }
        // if (_startDate > now.add(1, 'days')) {
        //     Util.throwCustomError(400, ErrorMessage.INVALID_START_DATE, ErrorCode.INVALID_START_DATE)
        // }
        // if (_startDate < now.subtract(30, 'days')) {
        //     Util.throwCustomError(400, ErrorMessage.START_DATE_LESS_THAN_MINIMUM, ErrorCode.START_DATE_LESS_THAN_MINIMUM)
        // }
        let diffDays = _endDate.diff(_startDate, 'days')
        _endDate = moment().utc()
        if (diffDays == 0) {
            if (fillGap) {
                // _endDate = moment().utc()
                // let seconds = _endDate.second()
                // let remainder = 30 - (_endDate.minute() % 30);
                // _endDate = moment(_endDate).subtract(remainder, "minutes").subtract(seconds, 'seconds')
                // _startDate = moment(_endDate).subtract(24, 'hours')
                //  seconds = _startDate.second()
                //  remainder = 30 - (_startDate.minute() % 30);
                // _startDate = moment(_startDate).add(remainder, "minutes").subtract(seconds, 'seconds')
                // _startDate = _startDate.format('YYYY-MM-DD HH:mm:ss')


                // Calculate End Date
                _endDate = moment().utc(); // Replace this with your input time
                const minutes = _endDate.minutes();

                if (minutes >= 30) _endDate.startOf('hours');
                else _endDate.startOf('hours').subtract(1, 'hours').add(30, 'minutes')

                // Calculate Start Date
                _startDate = moment(_endDate).subtract(24, 'hours')
                _startDate = _startDate.format('YYYY-MM-DD HH:mm:ss')
            } else {
                _endDate = moment().utc()
                _startDate = moment(_endDate).subtract(24, 'hours')
                _startDate = _startDate.format('YYYY-MM-DD HH:mm:ss')
            }
        }
        else {
            if (fillGap) {
                // _startDate = moment(_startDate).add(1, 'days')
                // _startDate = moment(_endDate).subtract(diffDays, 'days')

                _startDate = _startDate.format('YYYY-MM-DD') + ' 00:00:00'
                _endDate = moment(endDate).utc().format('YYYY-MM-DD') + ' 00:00:00'
                let __endDate = moment(_endDate).utc().add(offset, 'minutes').subtract(1, 'd').format('YYYY-MM-DD') + ' 00:00:00'
                if (moment(__endDate).diff(_endDate, 'days') < 0) {
                    return { startDate: _startDate, endDate: moment(_endDate).utc().add(offset, 'minutes').subtract(1, 's').format('YYYY-MM-DD') + ' 00:00:00', diffDays }
                }
                return { startDate: _startDate, endDate: __endDate, diffDays }
            }
            else {
                _startDate = moment(_endDate).subtract(diffDays + 1, 'days')
                _startDate = _startDate.format('YYYY-MM-DD HH:mm:ss')
            }
        }
        return { startDate: _startDate, endDate: _endDate.format('YYYY-MM-DD HH:mm:ss'), diffDays }
    }

    static processDateWithInputEndDate(

        startDate: string,

        endDate: string,

        offset: number,

        fillGap: boolean = false,

        realTime: boolean = false

    ) {

        const now = moment().utc()

        const nowWithOffset = moment(now.format('YYYY-MM-DD')).add(offset, 'minutes');

        // REALTIME MODE: Always return last 6 hours

        if (realTime) {

            return {

                startDate: moment(now).subtract(6, 'hours').format('YYYY-MM-DD HH:mm:ss'),

                endDate: now.format('YYYY-MM-DD HH:mm:ss'),

                diffDays: 0

            }

        }


        const inputEndDateWithOffset = moment.utc(endDate).add(offset, 'minutes')

        const isToday = inputEndDateWithOffset.isSame(nowWithOffset, 'day')

        // Normalize input dates: midnight in user's timezone → UTC

        const start = moment.utc(startDate).startOf('day').add(offset, 'minutes')

        const end = moment.utc(endDate).startOf('day').add(offset, 'minutes')

        // Validate range

        if (end.isBefore(start)) {

            Util.throwCustomError(

                400,

                ErrorMessage.INVALID_DATE_PAIR,

                ErrorCode.INVALID_DATE_PAIR

            )

        }

        const diffDays = end.diff(start, 'days')

        // SAME DAY REQUEST

        if (diffDays === 0) {

            // Today: last 24 hours

            if (isToday) {

                let endMoment = moment(now)

                if (fillGap) {

                    const minutes = endMoment.minutes()

                    if (minutes >= 30)

                        endMoment.startOf('hour')

                    else

                        endMoment.startOf('hour').subtract(1, 'hour').add(30, 'minutes')

                }

                const startMoment = moment(endMoment).subtract(24, 'hours')

                return {

                    startDate: startMoment.format('YYYY-MM-DD HH:mm:ss'),

                    endDate: endMoment.format('YYYY-MM-DD HH:mm:ss'),

                    diffDays

                }

            }

            // Past single day: full day in user's timezone

            return {

                startDate: start.format('YYYY-MM-DD HH:mm:ss'),

                endDate: start.clone().add(1, 'day').subtract(1, 'second').format('YYYY-MM-DD HH:mm:ss'),

                diffDays

            }

        }

        // MULTI DAY RANGE

        const startMoment = start.clone()

        let endMoment: moment.Moment

        if (fillGap) {

            // 🟡 FIX: End at 23:59:59 of the *endDate* day (not the day before)

            // Previously: end.clone().subtract(1, 'second') cut off the entire last day

            // Intent is "only completed intervals" — so include the full endDate day if past,

            // or up to last completed half-hour if today

            if (isToday) {

                endMoment = moment(now)

                const minutes = endMoment.minutes()

                if (minutes >= 30)

                    endMoment.startOf('hour')

                else

                    endMoment.startOf('hour').subtract(1, 'hour').add(30, 'minutes')

            } else {

                // End at 23:59:59 of endDate in user's timezone

                endMoment = end.clone().add(1, 'day').subtract(1, 'second')

            }

        } else {

            // Include current time if endDate is today, otherwise end of endDate in user's timezone

            endMoment = isToday ? moment(now) : end.clone().add(1, 'day').subtract(1, 'second')

        }

        return {

            startDate: startMoment.format('YYYY-MM-DD HH:mm:ss'),

            endDate: endMoment.format('YYYY-MM-DD HH:mm:ss'),

            diffDays

        }

    }


    static getDatesWithDaysGap(offset: number, days: number, utcWithTime: boolean = false) {
        const currentDate = utcWithTime ? moment.utc().startOf('day').add(offset, 'minutes') : moment.utc().subtract(offset, "minutes");
        const endDate = utcWithTime ? currentDate.subtract(1, 'seconds').format("YYYY-MM-DD HH:mm:ss") : currentDate.format("YYYY-MM-DD")
        const startDate = utcWithTime ? moment(currentDate).add(1, 'seconds').subtract(days, "days").format("YYYY-MM-DD HH:mm:ss") : moment(currentDate).subtract(days, "days").format("YYYY-MM-DD");

        return { startDate, endDate }
    }

    static processDatewithGraph(startDate: string, endDate: string, offset: number, fillGap: boolean = false) {

        let _startDate = moment.utc(startDate).add(offset, 'minutes')
        let _endDate = moment.utc(endDate).add(offset, 'minutes')
        if (_endDate < _startDate) {
            Util.throwCustomError(400, ErrorMessage.INVALID_DATE_PAIR, ErrorCode.INVALID_DATE_PAIR)
        }
        const now: any = moment().utc()
        // if (_endDate > now.add(1, 'days')) {
        //     Util.throwCustomError(400, ErrorMessage.INVALID_END_DATE, ErrorCode.INVALID_END_DATE)
        // }
        // if (_startDate > now.add(1, 'days')) {
        //     Util.throwCustomError(400, ErrorMessage.INVALID_START_DATE, ErrorCode.INVALID_START_DATE)
        // }
        // if (_startDate < now.subtract(30, 'days')) {
        //     Util.throwCustomError(400, ErrorMessage.START_DATE_LESS_THAN_MINIMUM, ErrorCode.START_DATE_LESS_THAN_MINIMUM)
        // }
        let diffDays = _endDate.diff(_startDate, 'days')
        _endDate = moment().utc()
        if (diffDays == 0) {
            if (fillGap) {
                _endDate = moment().utc(); // Replace this with your input time
                const minutes = _endDate.minutes();


                if (minutes < 10) {
                    _endDate.startOf('hours').subtract(1, 'hours')
                } else if (minutes < 40) {
                    _endDate.startOf('hours').subtract(30, 'minutes');
                } else {
                    _endDate.startOf('hours')
                }


                // if (minutes >= 30)  _endDate.startOf('hours');
                // else    _endDate.startOf('hours').subtract(1, 'hours').add(30, 'minutes')

                // Calculate Start Date
                _startDate = moment(_endDate).subtract(24, 'hours')
                _startDate = _startDate.format('YYYY-MM-DD HH:mm:ss')
            } else {
                _endDate = moment().utc()
                _startDate = moment(_endDate).subtract(24, 'hours')
                _startDate = _startDate.format('YYYY-MM-DD HH:mm:ss')
            }
        }
        else {
            if (fillGap) {
                return {
                    startDate: _startDate.subtract(1, 'd').format('YYYY-MM-DD HH:mm:ss'),
                    endDate: moment.utc(endDate).add(offset, 'minutes').subtract(1, 's').format('YYYY-MM-DD HH:mm:ss'), diffDays
                }
            }
            else {
                _startDate = moment(_endDate).subtract(diffDays + 1, 'days')
                _startDate = _startDate.format('YYYY-MM-DD HH:mm:ss')
            }
        }
        return { startDate: _startDate, endDate: _endDate.format('YYYY-MM-DD HH:mm:ss'), diffDays }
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
    static extractKafkaPayload(kafkaMessageString: string) {
        try {
            if (!kafkaMessageString) {
                return { id: '', category: '', data: '' }
            }
            let kafkaMessage: KafkaMessage = JSON.parse(kafkaMessageString)
            if (!kafkaMessage.id) {
                console.log('id not found')
                return { id: '', category: '', data: '' }
            }
            if (!kafkaMessage.message || !kafkaMessage.message.category || !kafkaMessage.message.data) {
                console.log('no message found')
                return { id: kafkaMessage.id, category: '', data: '' }
            }
            return { id: kafkaMessage.id, category: kafkaMessage.message.category, data: JSON.stringify(kafkaMessage.message.data) }
        } catch (e) {
            console.log(e)
            return { id: '', category: '', data: '' }
        }

    }

    static getPermissionId(session_id: number = 0, orgs: { orgId: number }[] = []): number | void {
        try {
            if (!session_id) {
                return
            }
            if (orgs.some((it: { orgId: number }) => it.orgId == session_id)) {
                return session_id
            }
            const found = orgs.find((it: { orgId: number, children?: number[] }) => it.children?.includes(session_id))
            if (found) {
                return found.orgId
            }
            return

        } catch (e) {
            return
        }
    }

    static sessionId(req: Request): number {
        if (
            req.headers['session-id']
        ) {
            return parseInt(req.headers['session-id'] as string) || 0
        }
        return 0;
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
            if (this.orgs.some((it: { orgId: number }) => it.orgId == sessionId)) {
                return sessionId
            }
            const found = this.orgs.find((it: { orgId: number, children?: number[] }) => it.children?.includes(sessionId))
            if (found) {
                return found.orgId
            }
            return
        } catch (e) {
            return
        }
    }


    static notificationDate(date: string, offset: number) {
        let res: any = {}
        const _date = new Date(date).toISOString().split('T')[0];
        let _startDate = moment(`${_date} 00:00:00`).add(offset, 'm').format('YYYY-MM-DD HH:mm:ss')
        let _endDate = moment(`${_date} 23:59:59`).add(offset, 'm').format('YYYY-MM-DD HH:mm:ss')
        res.startDate = _startDate
        res.endDate = _endDate
        return res
    }

    static add30minutesToLabel(objArray: any) {
        return objArray.map((ele: any) => {
            const originalLabel = moment(ele.label)
            const updatedLabel = originalLabel.add(30, 'minutes');
            ele.label = updatedLabel.toISOString();
            return ele;
        })
    }

    static add1hourToLabel(objArray: any) {
        return objArray.map((ele: any) => {
            const originalLabel = moment(ele.label)
            const updatedLabel = originalLabel.add(1, 'hour');
            ele.label = updatedLabel.toISOString();
            return ele;
        })
    }

    static add5minutesToLabel(objArray: any) {
        return objArray.map((ele: any) => {
            const originalLabel = moment(ele.label)
            const updatedLabel = originalLabel.add(5, 'minutes');
            ele.label = updatedLabel.toISOString();
            return ele;
        })
    }

    static createNotificationQuery(notificationRes: any, infraId: any): Promise<any> {
        return new Promise((resolve, reject) => {
            try {
                let id = infraId
                const timestamp = moment().utc().format('YYYY-MM-DD HH:mm:ss')
                const newObj =
                    notificationRes.map((ele: any) => {
                        let affectedEntities = ele.affected_entities[0]

                        // Marking deleted true for the infra deleted
                        let venues = affectedEntities.venues
                        venues.map((venue: any) => {
                            venue?.infrastructure?.map((infra: any) => {
                                infra['deleted'] = infra.infra_id == id ? true : false
                            })
                        })

                        let newAffectedVenues: any = []

                        // Marking venue deleted true if all infras are deleted
                        venues.map((venue: any) => {
                            let venueDeleteCheck = true
                            venue?.infrastructure?.map((infra: any) => {     // Check if infrastructure array has atleast 1 deleted false, then venue.deleted = false else true
                                if (infra.deleted == false)
                                    venueDeleteCheck = false
                            })

                            if (venue.hasOwnProperty('infrastructure')) {
                                venue['deleted'] = venueDeleteCheck     // If venue.infrastructure exists then venue.deleted = {venueDeleteCheck} else false
                            } else venue['deleted'] = false
                            if (venue.deleted == false) newAffectedVenues.push(venue.venue_id)

                        })

                        // Assigning the modified venues
                        //   ele['affected_venues'] = newAffectedVenues

                        // Assigning the modified infras
                        ele['affected_infras'] = ele.affected_infras.filter((ele: any) => ele != id)

                        return ele
                    })

                let newArray = newObj.map((ele: any) => {
                    let obj = {
                        "org_id": ele.org_id,
                        "id": ele.id,
                        "created_at": moment(ele.created_at).format('YYYY-MM-DD HH:mm:ss'),
                        "updated_at": timestamp,
                        "affected_entities": JSON.stringify(ele.affected_entities),
                        "affected_infras": ele.affected_infras
                    }
                    return obj
                })

                let resultString = newArray.map((ele: any) => `(${ele.id},'${ele.created_at}','${ele.updated_at}','${ele.affected_entities}', array[${ele.affected_infras}]::integer[])`).join(',');
                let notificationQuery = `        
              insert into alerts (id, created_at, updated_at, affected_entities, affected_infras) values ${resultString}
              on conflict (id, created_at) 
              do update set 
              id = case when alerts.id = EXCLUDED.id then EXCLUDED.id else alerts.id end,
              updated_at = case when alerts.id = EXCLUDED.id then EXCLUDED.updated_at else alerts.updated_at end,
              affected_entities = case when alerts.id = EXCLUDED.id then EXCLUDED.affected_entities else alerts.affected_entities end,
              affected_infras = case when alerts.id = EXCLUDED.id then EXCLUDED.affected_infras else alerts.affected_infras end,
              created_at = case when alerts.id = EXCLUDED.id then EXCLUDED.created_at else alerts.created_at end    
            `
                resolve(notificationQuery)
            } catch (e) {
                reject(e)
            }
        })
    }

    static buildSelectorFields = async (columnsSet: Set<string>, columnsSetDesc: Map<string, string>) => {
        return Array.from(columnsSet).map((it: string) => columnsSetDesc.get(it) || it);
    }

    static processDatePortStatisticsTrend(interval: number) {

        let endDateDiff = interval == 1440 ? 30 : 5
        const endDate = moment().utc().subtract(1, 'minutes').startOf('minutes')
        let startDate = endDate.clone().subtract(interval, 'minutes')
        if (interval != 5) startDate.add(endDateDiff, 'minutes')

        // console.log(`Debug | Start Date: ${startDate.format('YYYY-MM-DD HH:mm:ss')} | End Date: ${endDate.format('YYYY-MM-DD HH:mm:ss')}`)
        return { startDate: startDate.format('YYYY-MM-DD HH:mm:ss'), endDate: endDate.format('YYYY-MM-DD HH:mm:ss') }
    }

    static processDatePortStatisticsGraph(interval: number) {

        const _endDate = moment().utc()
        // EndDate: 6:41
        let startDate
        let minutes = _endDate.minutes()
        // Minutes: 41
        // console.log(`Time Debug | Minutes: ${minutes}`)

        let endDateDiff = interval == 1440 ? 30 : 5
        if (interval == 1440) endDateDiff = 30

        let modDiff = minutes % 5
        // console.log(`Time Debug | MOdDiff: ${modDiff}`)

        let endDate = _endDate.clone().subtract(modDiff, 'minutes').startOf('minute')
        // console.log(`Time Debug | endDate First: ${endDate}`)
        //EndDate: 6:40

        if (interval == 30) {
            startDate = endDate.clone().subtract(30, 'minutes')
            // console.log(`Time Debug | Start Date: ${startDate}`)
            // StartDate: 6:10
        }
        else if (interval == 60) {
            startDate = endDate.clone().subtract(60, 'minutes')
            // console.log(`Time Debug | Start Date: ${startDate}`)
        }
        else if (interval == 1440) {
            startDate = endDate.clone().subtract(1440, 'minutes')
            // console.log(`Time Debug | Start Date: ${startDate}`)
        }

        // console.log(`Time Debug | Start Date: ${startDate.format('YYYY-MM-DD HH:mm:ss')} | End Date: ${endDate.format('YYYY-MM-DD HH:mm:ss')}`)
        return { startDate: startDate.format('YYYY-MM-DD HH:mm:ss'), endDate: endDate.format('YYYY-MM-DD HH:mm:ss') }
    }

    static adjustTimeWithOffset(objArray: any, offset: number) {
        return objArray.map((ele: any) => {
            const originalLabel = moment(ele.label)
            const updatedLabel = originalLabel.add(offset, 'minutes');
            ele.label = updatedLabel.toISOString();
            return ele;
        })
    }

    static flushAlertsById(idsArray: any) {
        let deleteQuery = `
            delete from alerts
            where id in (${idsArray.map((it: any) => it.id).join(',')})
        `
        return deleteQuery
    }
}