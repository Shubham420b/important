/***
 * 
 * Email template
 * @file forgot-password.ts
 * @description Email template for reset password
 * @author Ajay Kumawat
 * @since 10 May 2023
 */

import { dividerTemplate } from "./divider"
import { footerTemplate } from "./footer"
import { headerImageTemplate } from "./header-image"
import { styleTemplate } from "./style"

export function generateShastaQuoteEmailTemplate(data:any){
    const identityName:string = Util.titleCaseString(data.username || '')
    const quoteUrl:string = data.webHost + '/organization/' + data.orgId + '/marketplace/proposals/' + data.quoteId
    const quoteId: string | number = data.quoteId
    const unSubscribeURL:string = `${data.webHost}/unsubscribe?email=${Array.isArray(data.email) ? encodeURIComponent(data.email[0]) : encodeURIComponent(data.email) || ''}&token=${data.token || ''}`
    
    const stylewithHeader = styleTemplate()
    const headerImage = headerImageTemplate({ logo: `${data.imageString}-banner.png`, headerText: '' })
    const divider = dividerTemplate()
    const footer = footerTemplate({ unSubscribeURL, showEnvironment: process.env.NODE_ENV !== 'prod', environment: process.env.NODE_ENV || '' })

    return `<!DOCTYPE html PUBLIC "-//W3C//DTD XHTML 1.0 Strict//EN" "http://www.w3.org/TR/xhtml1/DTD/xhtml1-strict.dtd">
    <html xmlns="http://www.w3.org/1999/xhtml" xmlns:v="urn:schemas-microsoft-com:vml"
        xmlns:o="urn:schemas-microsoft-com:office:office">
    
    ${stylewithHeader}
    <body bgcolor="#ffffff" text="#3b3f44" link="#4D65A4" yahoo="fix" style="background-color: #ffffff;">
        <table cellspacing="0" cellpadding="0" border="0" role="presentation" class="nl2go-body-table" width="100%"
            style="background-color: #ffffff; width: 100%;">
    
            <tr>
                <td align="center" class="r3-c">
                    <table cellspacing="0" cellpadding="0" border="1" role="presentation" width="600" class="r4-o"
                        style="table-layout: fixed; width: 600px;">
                        <tr>
                            <td valign="top" class="r11-i" style="background-color: #ffffff;">
                                <table width="100%" cellspacing="0" cellpadding="0" border="0" role="presentation">
                                    ${headerImage}
    
                                    <tr>
                                        <td class="r12-c" align="center">
                                            <table cellspacing="0" cellpadding="0" border="0" role="presentation"
                                                width="100%" class="r9-o" style="table-layout: fixed; width: 100%;"><!-- -->
                                                <tr>
                                                    <td class="r17-i"
                                                        style="background-color: #ffffff; padding-bottom: 35px; padding-left: 20px; padding-right: 20px; padding-top: 25px;">
                                                        <table width="100%" cellspacing="0" cellpadding="0" border="0"
                                                            role="presentation">
                                                            <tr>
                                                                <th width="100%" valign="top" class="r6-c"
                                                                    style="font-weight: normal;">
                                                                    <table cellspacing="0" cellpadding="0" border="0"
                                                                        role="presentation" width="100%" class="r1-o"
                                                                        style="table-layout: fixed; width: 100%;"><!-- -->
                                                                        <tr>
                                                                            <td valign="top" class="r7-i">
                                                                                <table width="100%" cellspacing="0"
                                                                                    cellpadding="0" border="0"
                                                                                    role="presentation">
    
                                                                                    <tr>
                                                                                        <td class="r12-c" align="center">
                                                                                            <table cellspacing="0"
                                                                                                cellpadding="0" border="0"
                                                                                                role="presentation"
                                                                                                width="100%" class="r9-o"
                                                                                                style="table-layout: fixed; width: 100%; margin: 0;
                                                                                                font-family: arial,
                                                                                                helvetica, sans-serif; 
                                                                                                text-align: left; ">
                                                                                                <tr>
                                                                                                    <td class="r19-i nl2go-default-textstyle"
                                                                                                        align="center"
                                                                                                        style="color: #3b3f44;  font-family: arial,
                                                                                                        helvetica, sans-serif; font-size: 16px; font-weight: 300; line-height: 1.5; padding-left: 0px; padding-right: 0px; padding-top: 25px; text-align: left;">
                                                                                                        
                                                                                                        <p style="
                                                                                                                    margin: 0;
                                                                                                                    color: #000000;
                                                                                                                    font-family: arial,
                                                                                                                    helvetica, sans-serif;
                                                                                                                    text-align: left;
                                                                                                                ">
                                                                                                                ${identityName ? identityName+',' : ''}
                                                                                                        </p>
                                                                                                        <br />
                                                                                                       
                                                                                                        <p style="text-align: left;">A copy of your proposal is attached, and you can also view the proposal online.</p>
                                                                                                        <br>
                                                                                                        <p style="text-align: left;">You can view or modify the proposal online <a  style="
                                                                                                        cursor: pointer;
                                                                                                        display: inline;
                                                                                                        text-decoration: none;
                                                                                                        " href="${quoteUrl}">here</a>.</p>
                                                                                                        <br>
                                                                                                        <p style="text-align: left;">If you have any questions please contact us at <a  style="
                                                                                                        cursor: pointer;
                                                                                                        display: inline;
                                                                                                        text-decoration: underline;
                                                                                                        " href="mailto:${data.salesEmail}">${data.salesEmail}</a>
                                                                                                        </p>
    
                                                                                                    </td>
                                                                                                    
                                                                                                </tr>
                                                                                            <tr>
                                                                                                <td 
                                                                                                    style="padding-top: 0px; height: 1px;">
                                                                                                    <table width="100%"
                                                                                                        cellspacing="0"
                                                                                                        cellpadding="0"
                                                                                                        border="0"
                                                                                                        role="presentation">
                                                                                                        <tr>
                                                                                                        </tr>
                                                                                                    </table>
                                                                                                </td>
                                                                                            </tr>
                                                                                                
                                                                                          
                                                                        
                                                                                            <tr>
                                                                                                <td 
                                                                                                    style="padding-top: 0px; height: 1px;">
                                                                                                    <table width="100%"
                                                                                                        cellspacing="0"
                                                                                                        cellpadding="0"
                                                                                                        border="0"
                                                                                                        role="presentation">
                                                                                                        <tr>
                                                                                                        </tr>
                                                                                                    </table>
                                                                                                </td>
                                                                                            </tr>
                                                                                              
                                                                                                
                                                                                            </table>
                                                                                        </td>
                                                                                    </tr>
                                                                                </table>
                                                                            </td>
                                                                        </tr>
                                                                    </table>
                                                                </th>
                                                            </tr>
                                                        </table>
                                                    </td>
                                                </tr>
                                            </table>
                                        </td>
                                    </tr>
                                    ${divider}
                                    ${footer}
                                </table>
                            </td>
                        </tr>
                    </table>
                </td>
            </tr>
        </table>
    </body>
    
    </html>`
}

export function generateMspQuoteEmailTemplate(data:any){
    const identityName:string = Util.titleCaseString(data.username || '')
    const quoteUrl:string = data.webHost + '/organization/' + data.orgId + '/marketplace/proposals/' + data.quoteId
    const quoteId: string | number = data.quoteId
    const unSubscribeURL:string = `${data.webHost}/unsubscribe?email=${Array.isArray(data.email) ? encodeURIComponent(data.email[0]) : encodeURIComponent(data.email) || ''}&token=${data.token || ''}`
    
    const stylewithHeader = styleTemplate()
    const headerImage = headerImageTemplate({ logo: `${data.imageString}-banner.png`, headerText: '' })
    const divider = dividerTemplate()
    const footer = footerTemplate({ unSubscribeURL, showEnvironment: process.env.NODE_ENV !== 'prod', environment: process.env.NODE_ENV || '' })

    return `<!DOCTYPE html PUBLIC "-//W3C//DTD XHTML 1.0 Strict//EN" "http://www.w3.org/TR/xhtml1/DTD/xhtml1-strict.dtd">
    <html xmlns="http://www.w3.org/1999/xhtml" xmlns:v="urn:schemas-microsoft-com:vml"
        xmlns:o="urn:schemas-microsoft-com:office:office">
    
    ${stylewithHeader}
    <body bgcolor="#ffffff" text="#3b3f44" link="#4D65A4" yahoo="fix" style="background-color: #ffffff;">
        <table cellspacing="0" cellpadding="0" border="0" role="presentation" class="nl2go-body-table" width="100%"
            style="background-color: #ffffff; width: 100%;">
    
            <tr>
                <td align="center" class="r3-c">
                    <table cellspacing="0" cellpadding="0" border="1" role="presentation" width="600" class="r4-o"
                        style="table-layout: fixed; width: 600px;">
                        <tr>
                            <td valign="top" class="r11-i" style="background-color: #ffffff;">
                                <table width="100%" cellspacing="0" cellpadding="0" border="0" role="presentation">
                                    ${headerImage}
    
                                    <tr>
                                        <td class="r12-c" align="center">
                                            <table cellspacing="0" cellpadding="0" border="0" role="presentation"
                                                width="100%" class="r9-o" style="table-layout: fixed; width: 100%;"><!-- -->
                                                <tr>
                                                    <td class="r17-i"
                                                        style="background-color: #ffffff; padding-bottom: 35px; padding-left: 20px; padding-right: 20px; padding-top: 25px;">
                                                        <table width="100%" cellspacing="0" cellpadding="0" border="0"
                                                            role="presentation">
                                                            <tr>
                                                                <th width="100%" valign="top" class="r6-c"
                                                                    style="font-weight: normal;">
                                                                    <table cellspacing="0" cellpadding="0" border="0"
                                                                        role="presentation" width="100%" class="r1-o"
                                                                        style="table-layout: fixed; width: 100%;"><!-- -->
                                                                        <tr>
                                                                            <td valign="top" class="r7-i">
                                                                                <table width="100%" cellspacing="0"
                                                                                    cellpadding="0" border="0"
                                                                                    role="presentation">
    
                                                                                    <tr>
                                                                                        <td class="r12-c" align="center">
                                                                                            <table cellspacing="0"
                                                                                                cellpadding="0" border="0"
                                                                                                role="presentation"
                                                                                                width="100%" class="r9-o"
                                                                                                style="table-layout: fixed; width: 100%; margin: 0;
                                                                                                font-family: arial,
                                                                                                helvetica, sans-serif; 
                                                                                                text-align: left; ">
                                                                                                <tr>
                                                                                                    <td class="r19-i nl2go-default-textstyle"
                                                                                                        align="center"
                                                                                                        style="color: #3b3f44;  font-family: arial,
                                                                                                        helvetica, sans-serif; font-size: 16px; font-weight: 300; line-height: 1.5; padding-left: 0px; padding-right: 0px; padding-top: 25px; text-align: left;">
                                                                                                        
                                                                                                        <p style="
                                                                                                                    margin: 0;
                                                                                                                    color: #000000;
                                                                                                                    font-family: arial,
                                                                                                                    helvetica, sans-serif;
                                                                                                                    text-align: left;
                                                                                                                ">
                                                                                                                ${identityName ? identityName+',' : ''}
                                                                                                        </p>
                                                                                                        <br />
                                                                                                       
                                                                                                        <p style="text-align: left;">A copy of your proposal is attached, and you can also view the proposal online.</p>
                                                                                                        <br>
                                                                                                        <p style="text-align: left;">You can view or modify the proposal online <a  style="
                                                                                                        cursor: pointer;
                                                                                                        display: inline;
                                                                                                        text-decoration: none;
                                                                                                        " href="${quoteUrl}">here</a>.</p>
                                                                                                        <br>
                                                                                                        <p style="text-align: left;">If you have any questions please contact us at <a  style="
                                                                                                        cursor: pointer;
                                                                                                        display: inline;
                                                                                                        text-decoration: underline;
                                                                                                        " href="mailto:${data.salesEmail}">${data.salesEmail}</a>
                                                                                                        </p>
    
                                                                                                    </td>
                                                                                                    
                                                                                                </tr>
                                                                                            <tr>
                                                                                                <td 
                                                                                                    style="padding-top: 0px; height: 1px;">
                                                                                                    <table width="100%"
                                                                                                        cellspacing="0"
                                                                                                        cellpadding="0"
                                                                                                        border="0"
                                                                                                        role="presentation">
                                                                                                        <tr>
                                                                                                        </tr>
                                                                                                    </table>
                                                                                                </td>
                                                                                            </tr>
                                                                                                
                                                                                          
                                                                        
                                                                                            <tr>
                                                                                                <td 
                                                                                                    style="padding-top: 0px; height: 1px;">
                                                                                                    <table width="100%"
                                                                                                        cellspacing="0"
                                                                                                        cellpadding="0"
                                                                                                        border="0"
                                                                                                        role="presentation">
                                                                                                        <tr>
                                                                                                        </tr>
                                                                                                    </table>
                                                                                                </td>
                                                                                            </tr>
                                                                                              
                                                                                                
                                                                                            </table>
                                                                                        </td>
                                                                                    </tr>
                                                                                </table>
                                                                            </td>
                                                                        </tr>
                                                                    </table>
                                                                </th>
                                                            </tr>
                                                        </table>
                                                    </td>
                                                </tr>
                                            </table>
                                        </td>
                                    </tr>
                                    ${divider}
                                    ${footer}
                                </table>
                            </td>
                        </tr>
                    </table>
                </td>
            </tr>
        </table>
    </body>
    
    </html>`
}