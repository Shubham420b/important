/***
 * 
 * Email template
 * @file firmware-result.ts
 * @description Email template for firmware upgrade result
 * @author Sneha A
 * @since 24 Feb 2022
 */

import { dividerTemplate } from "./divider"
import { footerTemplate } from "./footer"
import { headerImageTemplate } from "./header-image"
import { styleTemplate } from "./style"

export function generateShastaUpgradeCompleteTemplate(data: any){

    const identityName: string = Util.titleCaseString(data.user || '')
    const orgName: string = Util.titleCaseString(data.orgName || '')
    const firmware: string = data.firmware || ''
    const infraUpdated: number = data.infraUpdated || 0
    const infraFailed: number = data.infraFailed || 0
    const infraOffline: number = data.infraOffline || 0
    const infraCanceled: number = data.infraCanceled || 0
    const venues: number = data.venues || 0
    const email: string = data.email || ''
    const completedAt: string = data.completedAt || ''
    const orgId: number = data.orgId || 0
    const scheduleId: number = data.scheduleId || 0
    const releaseNotes: string = data.releaseNotes || ''
    const reportURL: string = `${data.webHost}/organization/${orgId}/infra?search=scheduleId:${scheduleId}`
    const unSubscribeURL: string = `${data.webHost}/unsubscribe?email=${encodeURIComponent(email)}&token=${data.token || ''}`
    var type = 'Infrastructure';
    var adminNote = '';
    if(data.userName != null) {
        const adminName = Util.titleCaseString(data.userName);
        adminNote = `<p style="text-align: left;">
        <span style="font-weight: bold;">
          Note</span>
        : Admin <span style="font-weight: bold;">${adminName}</span> triggered Update Now
        </p>`
    }
    var failedInfras = `${infraFailed}`;
    if(infraFailed != 0 && infraFailed > 0) {
        failedInfras = `<a style="text-decoration:none" href = '${data.webHost}/organization/${orgId}/infra?search=scheduleId:${scheduleId}scheduleStatus: Failed'>${infraFailed}</a>`
    }
    const stylewithHeader = styleTemplate()
    const headerImage = headerImageTemplate({ logo: `${data.imageString}-banner.png`, headerText: 'Software Updated' })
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
                                                        style="background-color: #ffffff; padding-bottom: 20px; padding-left: 20px; padding-right: 20px; padding-top: 25px; text-align: left;">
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
                                                                                                text-align: left;">
                                                                                                <tr>
                                                                                                    <td class="r19-i nl2go-default-textstyle"
                                                                                                        align="center"
                                                                                                        style="color: #000000;  font-family: arial,
                                                                                                        helvetica, sans-serif; font-size: 16px; font-weight: 300; line-height: 1.5; padding-left: 0px; padding-right: 0px; padding-top: 0px; text-align: left;">
                                                                                                        
                                                                                                        <p style="
                                                                                                                    margin: 0;
                                                                                                                    color: #000000;
                                                                                                                    font-family: arial,
                                                                                                                    helvetica, sans-serif;
                                                                                                                    text-align: left;
                                                                                                                ">
                                                                                                            ${identityName},
                                                                                                        </p>

                                                                                                        <p style="text-align: left;">
                                                                                                        Your organization <span style="font-weight: bold;">${orgName}</span> has been updated
                                                                                                        </p>
                                                                                                        <br />

                                                                                                        <p style="text-align: left;">
                                                                                                        <span style="font-weight: bold;">Results:</span>
                                                                                                        </p>
                                                                                                        <p style="text-align: left;">
                                                                                                          Total Venues: ${venues}
                                                                                                        </p>
                                                                                                        <p style="text-align: left;">
                                                                                                          Total ${type} Updated: ${infraUpdated}
                                                                                                        </p>
                                                                                                        <p style="text-align: left;">
                                                                                                          Total ${type} Failed: ${failedInfras}
                                                                                                        </p>
                                                                                                        <p style="text-align: left;">
                                                                                                          Total ${type} Delayed: ${infraOffline}
                                                                                                        </p>
                                                                                                        ${infraCanceled > 0 ? `<p style="text-align: left;">
                                                                                                          Total ${type} Canceled: ${infraCanceled}
                                                                                                        </p>` : ''}
                                                                                                        <p style="text-align: left;">
                                                                                                          Completion Date: ${completedAt}
                                                                                                        </p>
                                                                                                        <p style="text-align:left; ">
                                                                                                        <a
                                                                                                          href="${reportURL}"
                                                                                                          target="_blank"
                                                                                                          class="align-left"
                                                                                                          style="text-align:left; text-decoration:none"
                                                                                                          >See Results</a>
                                                                                                        </p>
                                                                                                        ${adminNote}
                                                                                                    </td>
                                                                                                </tr>
                                                                                                <tr>
                                                                                                <td class="r19-i nl2go-default-textstyle"
                                                                                                    align="center"
                                                                                                    style="color: #000000;  font-family: arial,
                                                                                                    helvetica, sans-serif; font-size: 16px; font-weight: 300; line-height: 1.5; padding-left: 0px; padding-right: 0px; padding-top: 20px; text-align: left;">
                                                                                                                                                                                                        
                                                                                                    <h4 style="text-align: left">
                                                                                                    Release Notes:</h4>
                                                                                                  <p>${releaseNotes}</p> 
                                                                                                    </td>
                                                                                                    </tr>
                                                                                                <tr
                                                                                                class="nl2go-responsive-hide"
                                                                                              >
                                                                                                <td
                                                                                                  height="30"
                                                                                                  style="
                                                                                                    font-size: 15px;
                                                                                                    line-height: 15px;
                                                                                                  "
                                                                                                >
                                                                                                  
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

export function generateMspUpgradeCompleteTemplate(data: any){

    const identityName: string = Util.titleCaseString(data.user || '')
    const orgName: string = Util.titleCaseString(data.orgName || '')
    const firmware: string = data.firmware || ''
    const infraUpdated: number = data.infraUpdated || 0
    const infraFailed: number = data.infraFailed || 0
    const infraOffline: number = data.infraOffline || 0
    const infraCanceled: number = data.infraCanceled || 0
    const venues: number = data.venues || 0
    const email: string = data.email || ''
    const completedAt: string = data.completedAt || ''
    const orgId: number = data.orgId || 0
    const scheduleId: number = data.scheduleId || 0
    const releaseNotes: string = data.releaseNotes || ''
    const reportURL: string = `${data.webHost}/organization/${orgId}/infra?search=scheduleId:${scheduleId}`
    const unSubscribeURL: string = `${data.webHost}/unsubscribe?email=${encodeURIComponent(email)}&token=${data.token || ''}`
    var type = 'Infrastructure';
    var adminNote = '';
    if(data.userName != null) {
        const adminName = Util.titleCaseString(data.userName);
        adminNote = `<p style="text-align: left;">
        <span style="font-weight: bold;">
          Note</span>
        : Admin <span style="font-weight: bold;">${adminName}</span> triggered Update Now
        </p>`
    }
    var failedInfras = `${infraFailed}`;
    if(infraFailed != 0 && infraFailed > 0) {
        failedInfras = `<a style="text-decoration:none" href = '${data.webHost}/organization/${orgId}/infra?search=scheduleId:${scheduleId}scheduleStatus: Failed'>${infraFailed}</a>`
    }
    const stylewithHeader = styleTemplate()
    const headerImage = headerImageTemplate({ logo: `${data.imageString}-banner.png`, headerText: 'Software Updated' })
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
                                                        style="background-color: #ffffff; padding-bottom: 20px; padding-left: 20px; padding-right: 20px; padding-top: 25px; text-align: left;">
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
                                                                                                text-align: left;">
                                                                                                <tr>
                                                                                                    <td class="r19-i nl2go-default-textstyle"
                                                                                                        align="center"
                                                                                                        style="color: #000000;  font-family: arial,
                                                                                                        helvetica, sans-serif; font-size: 16px; font-weight: 300; line-height: 1.5; padding-left: 0px; padding-right: 0px; padding-top: 0px; text-align: left;">
                                                                                                        
                                                                                                        <p style="
                                                                                                                    margin: 0;
                                                                                                                    color: #000000;
                                                                                                                    font-family: arial,
                                                                                                                    helvetica, sans-serif;
                                                                                                                    text-align: left;
                                                                                                                ">
                                                                                                            ${identityName},
                                                                                                        </p>

                                                                                                        <p style="text-align: left;">
                                                                                                        Your organization <span style="font-weight: bold;">${orgName}</span> has been updated
                                                                                                        </p>
                                                                                                        <br />

                                                                                                        <p style="text-align: left;">
                                                                                                        <span style="font-weight: bold;">Results:</span>
                                                                                                        </p>
                                                                                                        <p style="text-align: left;">
                                                                                                          Total Venues: ${venues}
                                                                                                        </p>
                                                                                                        <p style="text-align: left;">
                                                                                                          Total ${type} Updated: ${infraUpdated}
                                                                                                        </p>
                                                                                                        <p style="text-align: left;">
                                                                                                          Total ${type} Failed: ${failedInfras}
                                                                                                        </p>
                                                                                                        <p style="text-align: left;">
                                                                                                          Total ${type} Delayed: ${infraOffline}
                                                                                                        </p>
                                                                                                        ${infraCanceled > 0 ? `<p style="text-align: left;">
                                                                                                          Total ${type} Canceled: ${infraCanceled}
                                                                                                        </p>` : ''}
                                                                                                        <p style="text-align: left;">
                                                                                                          Completion Date: ${completedAt}
                                                                                                        </p>
                                                                                                        <p style="text-align:left; ">
                                                                                                        <a
                                                                                                          href="${reportURL}"
                                                                                                          target="_blank"
                                                                                                          class="align-left"
                                                                                                          style="text-align:left; text-decoration:none"
                                                                                                          >See Results</a>
                                                                                                        </p>
                                                                                                        ${adminNote}
                                                                                                    </td>
                                                                                                </tr>
                                                                                                <tr>
                                                                                                <td class="r19-i nl2go-default-textstyle"
                                                                                                    align="center"
                                                                                                    style="color: #000000;  font-family: arial,
                                                                                                    helvetica, sans-serif; font-size: 16px; font-weight: 300; line-height: 1.5; padding-left: 0px; padding-right: 0px; padding-top: 20px; text-align: left;">
                                                                                                                                                                                                        
                                                                                                    <h4 style="text-align: left">
                                                                                                    Release Notes:</h4>
                                                                                                  <p>${releaseNotes}</p> 
                                                                                                    </td>
                                                                                                    </tr>
                                                                                                <tr
                                                                                                class="nl2go-responsive-hide"
                                                                                              >
                                                                                                <td
                                                                                                  height="30"
                                                                                                  style="
                                                                                                    font-size: 15px;
                                                                                                    line-height: 15px;
                                                                                                  "
                                                                                                >
                                                                                                  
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