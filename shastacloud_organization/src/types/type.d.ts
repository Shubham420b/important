import {RequestHandler} from 'express-serve-static-core';
type MulterUploader = RequestHandler;
type UEMap = {getUEName: (mac:string) => string}