import { dividerTemplate } from "./divider"
import { footerTemplate } from "./footer"
import { headerImageTemplate } from "./header-image"
import { styleTemplate } from "./style"

/***
 * 
 * Email template
 * @file webhook-failed.ts
 * @description Email template for webhook delivery failure
 * @author Sneha A
 * @since 20 May 2024
 */
export function generateShastaWebhookFailedTemplate(data: any) {
    const identityName: string = Util.titleCaseString(data.user || '')
    const email: string = data.email || ''
    const orgId: number = data.orgId || 0
    const timestamp: string = data.timestamp || ''
    const url: string = `<a href='' style="color: black; text-decoration:none">${data.webhookURL}</a>` || ''
    const failedCount: number = data.failedCount || 0
    const totalCount: number = data.totalCount || 0
    const statusCode: number = data.statusCode || 500
    const errorRes: any = `${JSON.stringify((() => {try { return JSON.parse(data?.errorRes) } catch(e: any){ return ''}} )())}` || { "error": { "statusCode": 500, "message": "Failed to process the webhook" } }
    const webhookURL: string = `${data.webHost}/organization/${orgId}/integrations/webhooks/`
    const unSubscribeURL: string = `${data.webHost}/unsubscribe?email=${encodeURIComponent(email)}&token=${data.token || ''}`

    const stylewithHeader = styleTemplate()
    const headerImage = headerImageTemplate({ logo: `${data.imageString}-banner.png`, headerText: 'Webhook Failures', fontSize: 20 })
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
                                                        style="background-color: #ffffff; padding-bottom: 20px; padding-left: 20px; padding-right: 20px; padding-top: 25px;">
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
                                                                                                text-align: left; font-size: 16px; color: black;">
                                                                                                <tr>
                                                                                                    <td class="r19-i nl2go-default-textstyle"
                                                                                                        align="center"
                                                                                                        style="color: black;  font-family: arial,
                                                                                                        helvetica, sans-serif; font-size: 16px; font-weight: 300; line-height: 1.5; padding-left: 0px; padding-right: 0px; padding-top: 0px; text-align: left;">
                                                                                                        
                                                                                                        <p style="
                                                                                                                    margin: 0;
                                                                                                                    color: #000000;
                                                                                                                    font-family: arial,
                                                                                                                    helvetica, sans-serif;
                                                                                                                    text-align: left;
                                                                                                                "><b>
                                                                                                                ${identityName},
                                                                                                        </b></p>
                                                                                                        <br />

                                                                                                        <p style="text-align: left;">
                                                                                                        Our system has detected that multiple Webhook API calls to the configured endpoint have failed.
                                                                                                        </p>
                                                                                                        <br />
                                                                                                        <p style="text-align: left;">
                                                                                                        <b>Date and Time:</b> ${timestamp}
                                                                                                        <p />
                                                                                                        <p style="text-align: left;">
                                                                                                        <b>Webhook URL:</b> ${url}
                                                                                                        </p>
                                                                                                        <p style="text-align: left;">
                                                                                                        <b>Failures within a 5 minute period:</b> <span style="color:red">${failedCount}</span>/${totalCount}
                                                                                                        </p>
                                                                                                        <p style="text-align: left;">
                                                                                                        <b>HTTP Status Code:</b> ${statusCode}
                                                                                                        </p>
                                                                                                        <p style="text-align: left;">
                                                                                                        <b>Error Response:</b> ${errorRes}
                                                                                                        </p>
                                                                                                    </td>
                                                                                                    
                                                                                                </tr>
                                                  
                                                                                                <tr><td>
                                                                                                <br />
                                                                                                <p style="text-align: left;">
                                                                                                        Please verify the Webhook settings to avoid any loss of communication.
                                                                                                        </p>
                                                                                                </td></tr>
                                                                                                <tr>
                                                                                                    <td class="r19-i nl2go-default-textstyle"
                                                                                                        
                                                                                                        style="color: black; font-family: arial,
                                                                                                        helvetica, sans-serif; font-size: 16px; font-weight: 300; line-height: 1.5; padding-left: 0px; padding-right: 0px; padding-top: 0px; text-align: left;"
                                                                                                        align="left"
                                                                                                        >
                                                                                                        <br />
                                                                                                        <h4 style="text-align: left;">
                                                                                                        Next Steps:</h4>
                                                                                                       
                                                                                                        <ol style="text-align: left;">
                                                                                                        <li>Review endpoint configuration from the <a style="text-decoration: underline;" href=${webhookURL}>${data.commonText} web portal</a>.</li>
                                                                                                        <li>Investigate your endpoint for any potential issue that might be causing the failure (Eg: Server maintenance, incorrect URL, or other issues within the Webhook endpoint).</li>
                                                                                                        </ol>
    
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

export function generateMspWebhookFailedTemplate(data: any) {
    const identityName: string = Util.titleCaseString(data.user || '')
    const email: string = data.email || ''
    const orgId: number = data.orgId || 0
    const timestamp: string = data.timestamp || ''
    const url: string = `<a href='' style="color: black; text-decoration:none">${data.webhookURL}</a>` || ''
    const failedCount: number = data.failedCount || 0
    const totalCount: number = data.totalCount || 0
    const statusCode: number = data.statusCode || 500
    const errorRes: any = `${JSON.stringify((() => {try { return JSON.parse(data?.errorRes) } catch(e: any){ return ''}} )())}` || { "error": { "statusCode": 500, "message": "Failed to process the webhook" } }
    const webhookURL: string = `${data.webHost}/organization/${orgId}/integrations/webhooks/`
    const unSubscribeURL: string = `${data.webHost}/unsubscribe?email=${encodeURIComponent(email)}&token=${data.token || ''}`

    const stylewithHeader = styleTemplate()
    const headerImage = headerImageTemplate({ logo: `${data.imageString}-banner.png`, headerText: 'Webhook Failures', fontSize: 20 })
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
                                                        style="background-color: #ffffff; padding-bottom: 20px; padding-left: 20px; padding-right: 20px; padding-top: 25px;">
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
                                                                                                text-align: left; font-size: 16px; color: black;">
                                                                                                <tr>
                                                                                                    <td class="r19-i nl2go-default-textstyle"
                                                                                                        align="center"
                                                                                                        style="color: black;  font-family: arial,
                                                                                                        helvetica, sans-serif; font-size: 16px; font-weight: 300; line-height: 1.5; padding-left: 0px; padding-right: 0px; padding-top: 0px; text-align: left;">
                                                                                                        
                                                                                                        <p style="
                                                                                                                    margin: 0;
                                                                                                                    color: #000000;
                                                                                                                    font-family: arial,
                                                                                                                    helvetica, sans-serif;
                                                                                                                    text-align: left;
                                                                                                                "><b>
                                                                                                                ${identityName},
                                                                                                        </b></p>
                                                                                                        <br />

                                                                                                        <p style="text-align: left;">
                                                                                                        Our system has detected that multiple Webhook API calls to the configured endpoint have failed.
                                                                                                        </p>
                                                                                                        <br />
                                                                                                        <p style="text-align: left;">
                                                                                                        <b>Date and Time:</b> ${timestamp}
                                                                                                        <p />
                                                                                                        <p style="text-align: left;">
                                                                                                        <b>Webhook URL:</b> ${url}
                                                                                                        </p>
                                                                                                        <p style="text-align: left;">
                                                                                                        <b>Failures within a 5 minute period:</b> <span style="color:red">${failedCount}</span>/${totalCount}
                                                                                                        </p>
                                                                                                        <p style="text-align: left;">
                                                                                                        <b>HTTP Status Code:</b> ${statusCode}
                                                                                                        </p>
                                                                                                        <p style="text-align: left;">
                                                                                                        <b>Error Response:</b> ${errorRes}
                                                                                                        </p>
                                                                                                    </td>
                                                                                                    
                                                                                                </tr>
                                                  
                                                                                                <tr><td>
                                                                                                <br />
                                                                                                <p style="text-align: left;">
                                                                                                        Please verify the Webhook settings to avoid any loss of communication.
                                                                                                        </p>
                                                                                                </td></tr>
                                                                                                <tr>
                                                                                                    <td class="r19-i nl2go-default-textstyle"
                                                                                                        
                                                                                                        style="color: black; font-family: arial,
                                                                                                        helvetica, sans-serif; font-size: 16px; font-weight: 300; line-height: 1.5; padding-left: 0px; padding-right: 0px; padding-top: 0px; text-align: left;"
                                                                                                        align="left"
                                                                                                        >
                                                                                                        <br />
                                                                                                        <h4 style="text-align: left;">
                                                                                                        Next Steps:</h4>
                                                                                                       
                                                                                                        <ol style="text-align: left;">
                                                                                                        <li>Review endpoint configuration from the <a style="text-decoration: underline;" href=${webhookURL}>${data.commonText} web portal</a>.</li>
                                                                                                        <li>Investigate your endpoint for any potential issue that might be causing the failure (Eg: Server maintenance, incorrect URL, or other issues within the Webhook endpoint).</li>
                                                                                                        </ol>
    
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