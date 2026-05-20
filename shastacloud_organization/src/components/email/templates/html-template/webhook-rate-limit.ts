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
export function generateShastaWebhookRateLimitTemplate(data: any) {
    const identityName: string = Util.titleCaseString(data.user || '')
    const email: string = data.email || ''
    const orgId: number = data.orgId || 0
    const timestamp: string = data.timestamp || ''
    const url: string = `<a href='' style="color: black; text-decoration:none">${data.webhookURL}</a>` || ''
    const rateLimitCount: number = data.rateLimitCount || 0
    const totalCount: number = data.totalCount || 0
    const unSubscribeURL: string = `${data.webHost}/unsubscribe?email=${encodeURIComponent(email)}&token=${data.token || ''}`

    const stylewithHeader = styleTemplate()
    const headerImage = headerImageTemplate({ logo: `${data.imageString}-banner.png`, headerText: 'Webhook Rate Limit Exceeded', fontSize: 20 })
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
                                                                                                        Our system has detected that the Webhook API calls are exceeding our rate limit.
                                                                                                        </p>
                                                                                                        <br />
                                                                                                        <p style="text-align: left;">
                                                                                                        <b>Date and Time:</b> ${timestamp}
                                                                                                        <p />
                                                                                                        <p style="text-align: left;">
                                                                                                        <b>Webhook URL:</b> ${url}
                                                                                                        </p>
                                                                                                        <p style="text-align: left;">
                                                                                                        <b>Webhooks not delivered within a 5 minute period:</b> <span style="color:red">${rateLimitCount}</span>/${totalCount}
                                                                                                        </p>
                                                                                                        <p style="text-align: left;">
                                                                                                        <b>Rate Limit Threshold:</b> 15K requests per 5 min
                                                                                                        </p>
                                                                                                    </td>
                                                                                                    
                                                                                                    <tr><td>
                                                                                                    <br />
                                                                                                    <p style="text-align: left; color: #000000;">
                                                                                                        Please reach out to <span style="font-weight: bold; color: #000000; mso-font-color: #000000; mso-bidi-font-weight: bold;">${data.supportEmail}</span> if you have any questions.
                                                                                                        </p>
                                                                                                    </td></tr>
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

export function generateMspWebhookRateLimitTemplate(data: any) {
    const identityName: string = Util.titleCaseString(data.user || '')
    const email: string = data.email || ''
    const orgId: number = data.orgId || 0
    const timestamp: string = data.timestamp || ''
    const url: string = `<a href='' style="color: black; text-decoration:none">${data.webhookURL}</a>` || ''
    const rateLimitCount: number = data.rateLimitCount || 0
    const totalCount: number = data.totalCount || 0
    const unSubscribeURL: string = `${data.webHost}/unsubscribe?email=${encodeURIComponent(email)}&token=${data.token || ''}`

    const stylewithHeader = styleTemplate()
    const headerImage = headerImageTemplate({ logo: `${data.imageString}-banner.png`, headerText: 'Webhook Rate Limit Exceeded', fontSize: 20 })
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
                                                                                                        Our system has detected that the Webhook API calls are exceeding our rate limit.
                                                                                                        </p>
                                                                                                        <br />
                                                                                                        <p style="text-align: left;">
                                                                                                        <b>Date and Time:</b> ${timestamp}
                                                                                                        <p />
                                                                                                        <p style="text-align: left;">
                                                                                                        <b>Webhook URL:</b> ${url}
                                                                                                        </p>
                                                                                                        <p style="text-align: left;">
                                                                                                        <b>Webhooks not delivered within a 5 minute period:</b> <span style="color:red">${rateLimitCount}</span>/${totalCount}
                                                                                                        </p>
                                                                                                        <p style="text-align: left;">
                                                                                                        <b>Rate Limit Threshold:</b> 15K requests per 5 min
                                                                                                        </p>
                                                                                                    </td>
                                                                                                    
                                                                                                    <tr><td>
                                                                                                    <br />
                                                                                                    <p style="text-align: left; color: #000000;">
                                                                                                        Please reach out to <span style="font-weight: bold; color: #000000; mso-font-color: #000000; mso-bidi-font-weight: bold;">${data.supportEmail}</span> if you have any questions.
                                                                                                        </p>
                                                                                                    </td></tr>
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
