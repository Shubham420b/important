import { dividerTemplate } from "./divider"
import { footerTemplate } from "./footer"
import { headerImageTemplate } from "./header-image"
import { styleTemplate } from "./style"

export function generateShastaReleaseEmailTemplate(data: any) {
    const identityName: string = Util.titleCaseString(data.userName || '')
    const orgName: string = Util.titleCaseString(data.orgName || '')
    const releaseName: string = Util.titleCaseString(data.releaseName || '')
    const orgId: string = data.orgId || 0
    const email: string = data.email || ''
    const loginURL: string = data.webHost || ''
    const releaseURL : string = `${data.webHost}/organization/${orgId}/updates/releases/${releaseName}/overview`
    const schedulerURL : string = `${data.webHost}/organization/${orgId}/updates/scheduling/add`
    const unSubscribeURL: string = `${data.webHost}/unsubscribe?email=${encodeURIComponent(email)}&token=${data.token || ''}`

    // None user data
    const stylewithHeader = styleTemplate()
    const headerImage = headerImageTemplate({ logo: `${data.imageString}-banner.png`, headerText: 'New Firmware Release Available' })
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
                                                                                        <td
                                                                                          class="r10-i nl2go-default-textstyle"
                                                                                          align="center"
                                                                                          style="
                                                                                            color: #3b3f44;
                                                                                            font-family: arial,
                                                                                              helvetica, sans-serif;
                                                                                            font-size: 16px;
                                                                                            line-height: 1.5;
                                                                                            padding-bottom: 1px;
                                                                                            padding-top: 0px;
                                                                                          "
                                                                                        >
                                                                                        <p style="
                                                                                                margin: 0;
                                                                                                color: #000000;
                                                                                                font-family: arial,
                                                                                                helvetica, sans-serif;
                                                                                                text-align: left;
                                                                                            ">
                                                                                            ${identityName},
                                                                                    </p>
                                                                                    <div style="line-height: 20px; font-size: 1px; mso-line-height-rule: exactly;">&nbsp;</div>
                                                                                    <p style="text-align: left;">
                                                                                    A new firmware release <span style="font-weight: bold; color: #000000;">${releaseName}</span> is now available under your MSP account. 
                                                                                    You can view the release details by using this <a href="${releaseURL}" target="__blank">link</a>.
                                                                                    </p>
                                                                                    <div style="line-height: 10px; font-size: 1px; mso-line-height-rule: exactly;">&nbsp;</div>
                                                                                    <p style="text-align: left;">
                                                                                    Organization: <span style="font-weight: bold; color: #000000;">${orgName}</span>
                                                                                    </p>
                                                                                    <div style="line-height: 10px; font-size: 1px; mso-line-height-rule: exactly;">&nbsp;</div>
                                                                                    <p style="text-align: left;">
                                                                                    You can now schedule the rollout using the firmware scheduler here <a href="${schedulerURL}" target="__blank">link</a>
                                                                                    </p>
                                                                                        </td>
                                                                                      </tr>
                                                                                     <tr>
                                                                                                <td 
                                                                                                    style="padding-top: 0px; height: 2px;">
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
                                                                                                    style="padding-top: 0px; height: 2px;">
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

export function generateMspReleaseEmailTemplate(data: any) {
    const identityName: string = Util.titleCaseString(data.userName || '')
    const orgName: string = Util.titleCaseString(data.orgName || '')
    const releaseName: string = Util.titleCaseString(data.releaseName || '')
    const orgId: string = data.orgId || 0
    const email: string = data.email || ''
    const loginURL: string = data.webHost || ''
    const releaseURL : string = `${data.webHost}/organization/${orgId}/updates/releases/${releaseName}/overview`
    const schedulerURL : string = `${data.webHost}/organization/${orgId}/updates/scheduling/add`
    const unSubscribeURL: string = `${data.webHost}/unsubscribe?email=${encodeURIComponent(email)}&token=${data.token || ''}`

    // None user data
    const stylewithHeader = styleTemplate()
    const headerImage = headerImageTemplate({ logo: `${data.imageString}-banner.png`, headerText: 'New Firmware Release Available' })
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
                                                                                        <td
                                                                                          class="r10-i nl2go-default-textstyle"
                                                                                          align="center"
                                                                                          style="
                                                                                            color: #3b3f44;
                                                                                            font-family: arial,
                                                                                              helvetica, sans-serif;
                                                                                            font-size: 16px;
                                                                                            line-height: 1.5;
                                                                                            padding-bottom: 1px;
                                                                                            padding-top: 0px;
                                                                                          "
                                                                                        >
                                                                                        <p style="
                                                                                                margin: 0;
                                                                                                color: #000000;
                                                                                                font-family: arial,
                                                                                                helvetica, sans-serif;
                                                                                                text-align: left;
                                                                                            ">
                                                                                            ${identityName},
                                                                                      </p>
                                                                                    <div style="line-height: 20px; font-size: 1px; mso-line-height-rule: exactly;">&nbsp;</div>
                                                                                    <p style="text-align: left;">
                                                                                    A new firmware release <span style="font-weight: bold; color: #000000;">${releaseName}</span> is now available under your MSP account. 
                                                                                    You can view the release details by using this <a href="${releaseURL}" target="__blank">link</a>.
                                                                                    </p>
                                                                                    <div style="line-height: 10px; font-size: 1px; mso-line-height-rule: exactly;">&nbsp;</div>
                                                                                    <p style="text-align: left;">
                                                                                    Organization: <span style="font-weight: bold; color: #000000;">${orgName}</span>
                                                                                    </p>
                                                                                    <div style="line-height: 10px; font-size: 1px; mso-line-height-rule: exactly;">&nbsp;</div>
                                                                                    <p style="text-align: left;">
                                                                                    You can now schedule the rollout using the firmware scheduler here <a href="${schedulerURL}" target="__blank">link</a>
                                                                                    </p>
                                                                                        </td>
                                                                                      </tr>

                                                                                     <tr>
                                                                                                <td 
                                                                                                    style="padding-top: 0px; height: 2px;">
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
                                                                                                    style="padding-top: 0px; height: 2px;">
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

