import { inject } from '@loopback/core';
import { BodyParser, BodyParserMiddleware, getParserOptions, Request, RequestBody, RequestBodyParserOptions, Response, RestBindings, sanitizeJsonParse } from '@loopback/rest';
import {json} from 'body-parser';
import {is} from 'type-is';
/***
 * 
 * JsonBodyParser function to trim strings
 * @file bodyparserMiddleware.ts
 * @description Trim string type value.
 * @author Ajay Kumawat
 * @since 24 Jun 2022
 */

const getTrimmedData = (obj:any ) => {
  if (obj && typeof obj === "object") {
    Object.keys(obj).map(key => {
      if (typeof obj[key] === "object") {
        getTrimmedData(obj[key]);
      } else if (typeof obj[key] === "string") {
        obj[key] = obj[key].trim();
      }
    });
  }
  return obj;
};

export class JsonBodyParser implements BodyParser {
    name = 'json';
    private jsonParser: BodyParserMiddleware;
  
    constructor(
      @inject(RestBindings.REQUEST_BODY_PARSER_OPTIONS, {optional: true})
      options: RequestBodyParserOptions = {},
    ) {
      const jsonOptions = getParserOptions('json', options);
      const prohibitedKeys = [
        '__proto__',
        'constructor.prototype',
        ...(options.validation?.prohibitedKeys ?? []),
      ];
      jsonOptions.reviver = sanitizeJsonParse(
        jsonOptions.reviver,
        prohibitedKeys,
      );
      this.jsonParser = json(jsonOptions);
    }
  
    supports(mediaType: string) {
      return !!is(mediaType, '*/json', '*/*+json');
    }
  
    async parse(request: Request): Promise<RequestBody> {
      let body = await invokeBodyParserMiddleware(this.jsonParser, request);
      // https://github.com/expressjs/body-parser/blob/master/lib/types/json.js#L71-L76
      const contentLength = request.get('content-length');
      if (contentLength != null && +contentLength === 0) {
        body = undefined;
      }
      //console.log(body)
      
      body  = getTrimmedData(body)
      
      //console.log(body)
    //  body=null;
      return {value: body};
    }
  }
  function invokeBodyParserMiddleware(
    handle: BodyParserMiddleware,
    request: Request,
  ): Promise<any> {
    // A hack to fool TypeScript as we don't need `response`
    const response = {} as any as Response;
    return new Promise<void>((resolve, reject) => {
      handle(request, response, err => {
        if (err) {
          reject(err);
          return;
        }
        resolve(request.body);
      });
    });
  }