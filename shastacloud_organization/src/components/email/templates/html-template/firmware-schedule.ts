import { dividerTemplate } from "./divider"
import { footerTemplate } from "./footer"
import { headerImageTemplate } from "./header-image"
import { styleTemplate } from "./style"

/***
 * 
 * Email template
 * @file firmware-schedule.ts
 * @description Email template for firmware upgrade schedule
 * @author Sneha A
 * @since 24 Feb 2022
 */
export function generateShastaUpgradeTemplate(data: any){
    const identityName: string = Util.titleCaseString(data.user || '')
    const orgName: string = Util.titleCaseString(data.orgName || '')
    const firmware: string = data.firmware || ''
    const totalInfras: number = data.totalInfras || 0
    const totalVenues: number = data.totalVenues || 0
    const email: string = data.email || ''
    const orgId: number = data.orgId || 0
    const scheduleId: number = data.scheduleId || 0
    const releaseNotes: string = data.releaseNotes || ''
    const scheduleURL: string = `${data.webHost}/organization/${orgId}/infra?search=scheduleId:${scheduleId}`
    const venueURL: string = `${data.webHost}/organization/${orgId}/venues?search=scheduleId:${scheduleId}`
    const unSubscribeURL: string = `${data.webHost}/unsubscribe?email=${encodeURIComponent(email)}&token=${data.token || ''}`
    var note = `<a style="text-decoration:underline" href=${scheduleURL}>${totalInfras} infrastructure</a> within <a style="text-decoration:underline" href=${venueURL}>${totalVenues} Venues</a> will be affected.`
    if(data.totalVenues == 1 && data.totalInfras == 0) {
        note = `No infrastructure are associated to the venue(s). Any infrastructure added before the update window would be included in this update schedule.`
    }

    let venues = data.venues;
    var tr = ""
    
    venues.forEach((venue: any) => {
        var APcount;
        if(venue.infras == 0) {
           APcount = 'No infrastructure exist'
        } else {
            APcount = venue.infras
        }
        let eachRow = 
        `<tr> 
            <td>${venue.venueName}</td>
            <td>${APcount}</td>
            <td>${venue.scheduleDate}</td>
        </tr>`
        tr = tr + eachRow
        }
    );
    const stylewithHeader = styleTemplate()
    const headerImage = headerImageTemplate({ logo: `${data.imageString}-banner.png`, headerText: 'Software Update Scheduled' })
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
                                                                                                text-align: left; ">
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
                                                                                                        <br />

                                                                                                        <p style="text-align: left;">
                                                                                                        Firmware release ${firmware}
                                                                                                        is now available!
                                                                                                        Release notes listed below.
                                                                                                        </p>
                                                                                                        <br />
                                                                                                        <p class="default-heading4"
                                                                                                            style="
                                                                                                                    margin: 0;
                                                                                                                    color: #000000;
                                                                                                                    font-family: arial,
                                                                                                                        helvetica, sans-serif;
                                                                                                                    font-size: 16px;
                                                                                                                    text-align: left;
                                                                                                                    "><span style="font-weight: bold;">
                                                                                                            Planned Update
                                                                                                            Schedule:</span>
                                                                                                        </p>
                                                                                                        <br />
                                                                                                        <p style="text-align: left;">
                                                                                                        Organization: ${orgName}
                                                                                                        <p />
                                                                                                        <p style="text-align: left;">
                                                                                                            Impact:
                                                                                                            ${note}
                                                                                                        </p>

                                                                                                        <p style="text-align: left;">
                                                                                                            When:
                                                                                                        Update is scheduled for each venue as follows:
                                                                                                        </p>
                                                                                                        <br />
                                                                                                       
                                                                                                        <table
                                                                                                        cellspacing="2"
                                                                                                        text-align="center"
                                                                                                        cellpadding="4px"
                                                                                                        border="1"
                                                                                                        role="presentation"
                                                                                                        width="100%"
                                                                                                        class="r12-o"
                                                                                                        style="
                                                                                                          table-layout: fixed;
                                                                                                          width: 100%;
                                                                                                          border-collapse: collapse;
                                                                                                          text-align: center;
                                                                                                        margin: 0;
                                                                                                        font-family: arial,
                                                                                                        helvetica, sans-serif;    
                                                                                                        "
                                                                                                      >
                                                                                                        <thead>
                                                                                                          <tr>
                                                                                                            <th
                                                                                                              style="
                                                                                                                text-align: center;
                                                                                                              "
                                                                                                            >
                                                                                                              Venue Name
                                                                                                            </th>
                                                                                                            <th
                                                                                                              style="
                                                                                                                text-align: center;
                                                                                                              "
                                                                                                            >
                                                                                                              Total infrastructure to be updated
                                                                                                            </th>
                                                                                                            <th
                                                                                                              style="
                                                                                                                text-align: center;
                                                                                                              "
                                                                                                            >
                                                                                                              Date of Schedule
                                                                                                            </th>
                                                                                                          </tr>
                                                                                                        </thead>
                                                                                                        <tbody>
                                                                                                        <tr> 
                                                                                                            ${tr}
                                                                                                        </tbody>
                                                                                                      </table>
    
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
                                                                                              <tr>
                                                                                              <td 
                                                                                                  style="padding-top: 10px; height: 1px;">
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
                                                                                            
                                                                                            <td align="center">
                                                                                                <div>
                                                                                                    <!--[if mso]>
                                                                                                        <v:roundrect xmlns:v="urn:schemas-microsoft-com:vml" xmlns:w="urn:schemas-microsoft-com:office:word" href="${scheduleURL}" target="__blank" style="height:36px; v-text-anchor:middle; width:300px; line-height:1.5; cursor: pointer; margin: 0; padding-left: 4px; padding-right: 4px; padding-top: 7px; padding-bottom: 7px; font-weight: 400;" arcsize="50%" strokecolor="#EB7035" fillcolor="#000000">
                                                                                                          <w:anchorlock/>
                                                                                                            <center style="color:#ffffff; font-family:arial,helvetica,sans-serif; font-size:16px;">&nbsp;&nbsp;&nbsp;&nbsp;    Manage Firmware Update &nbsp;&nbsp;&nbsp;&nbsp;</center>
                                                                                                        </v:roundrect>
                                                                                                    <![endif]-->
                                                                                                    <a href="${scheduleURL}" target="__blank"  style="background: #000000; border-radius:50px; color:#ffffff; display:inline-block; font-family:arial,helvetica,sans-serif; font-size:16px; line-height:1.5; text-align:center; text-decoration:none; width:250px; -webkit-text-size-adjust:none; mso-hide:all; cursor: pointer; margin: 0; padding-left: 4px; padding-right: 4px; padding-top: 7px; padding-bottom: 7px; font-weight: 400;">&nbsp;&nbsp;&nbsp;&nbsp;    Manage Firmware Update &nbsp;&nbsp;&nbsp;&nbsp;</a>
                                                                                                </div>
                                                                                            </td>
                                                                                                 
                                                                                          </tr>
                                                                      
                                                                                          <tr>
                                                                                              <td 
                                                                                                  style="padding-top: 10px; height: 1px;">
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
                                                                                                    <td class="r19-i nl2go-default-textstyle"
                                                                                                        
                                                                                                        style="color: #3b3f44; font-family: arial,
                                                                                                        helvetica, sans-serif; font-size: 16px; font-weight: 300; line-height: 1.5; padding-left: 0px; padding-right: 0px; padding-top: 20px; text-align: left;"
                                                                                                        align="left"
                                                                                                        >
                                                                                                        <h4 style="text-align: left">
                                                                                                        Impact:</h4> 
                                                                                                        <p>
                                                                                                            As the update is applied to your infrastructure, a reboot is performed
                                                                                                            resulting in an operational impact of 5 minutes.   
                                                                                                        </p>

                                                                                                        <h4 style="text-align: left; border-top: 20px solid #ffffff">
                                                                                                        Release Notes:</h4>
                                                                                                       
                                                                                                        ${releaseNotes} 
    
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

export function generateMspUpgradeTemplate(data: any){
    const identityName: string = Util.titleCaseString(data.user || '')
    const orgName: string = Util.titleCaseString(data.orgName || '')
    const firmware: string = data.firmware || ''
    const totalInfras: number = data.totalInfras || 0
    const totalVenues: number = data.totalVenues || 0
    const email: string = data.email || ''
    const orgId: number = data.orgId || 0
    const scheduleId: number = data.scheduleId || 0
    const releaseNotes: string = data.releaseNotes || ''
    const scheduleURL: string = `${data.webHost}/organization/${orgId}/infra?search=scheduleId:${scheduleId}`
    const venueURL: string = `${data.webHost}/organization/${orgId}/venues?search=scheduleId:${scheduleId}`
    const unSubscribeURL: string = `${data.webHost}/unsubscribe?email=${encodeURIComponent(email)}&token=${data.token || ''}`
    var note = `<a style="text-decoration:underline" href=${scheduleURL}>${totalInfras} infrastructure</a> within <a style="text-decoration:underline" href=${venueURL}>${totalVenues} Venues</a> will be affected.`
    if(data.totalVenues == 1 && data.totalInfras == 0) {
        note = `No infrastructure are associated to the venue(s). Any infrastructure added before the update window would be included in this update schedule.`
    }

    let venues = data.venues;
    var tr = ""
    
    venues.forEach((venue: any) => {
        var APcount;
        if(venue.infras == 0) {
           APcount = 'No infrastructure exist'
        } else {
            APcount = venue.infras
        }
        let eachRow = 
        `<tr> 
            <td>${venue.venueName}</td>
            <td>${APcount}</td>
            <td>${venue.scheduleDate}</td>
        </tr>`
        tr = tr + eachRow
        }
    );
    const stylewithHeader = styleTemplate()
    const headerImage = headerImageTemplate({ logo: `${data.imageString}-banner.png`, headerText: 'Software Update Scheduled' })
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
                                                                                                text-align: left; ">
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
                                                                                                        <br />

                                                                                                        <p style="text-align: left;">
                                                                                                        Firmware release ${firmware}
                                                                                                        is now available!
                                                                                                        Release notes listed below.
                                                                                                        </p>
                                                                                                        <br />
                                                                                                        <p class="default-heading4"
                                                                                                            style="
                                                                                                                    margin: 0;
                                                                                                                    color: #000000;
                                                                                                                    font-family: arial,
                                                                                                                        helvetica, sans-serif;
                                                                                                                    font-size: 16px;
                                                                                                                    text-align: left;
                                                                                                                    "><span style="font-weight: bold;">
                                                                                                            Planned Update
                                                                                                            Schedule:</span>
                                                                                                        </p>
                                                                                                        <br />
                                                                                                        <p style="text-align: left;">
                                                                                                        Organization: ${orgName}
                                                                                                        <p />
                                                                                                        <p style="text-align: left;">
                                                                                                            Impact:
                                                                                                            ${note}
                                                                                                        </p>

                                                                                                        <p style="text-align: left;">
                                                                                                            When:
                                                                                                        Update is scheduled for each venue as follows:
                                                                                                        </p>
                                                                                                        <br />
                                                                                                       
                                                                                                        <table
                                                                                                        cellspacing="2"
                                                                                                        text-align="center"
                                                                                                        cellpadding="4px"
                                                                                                        border="1"
                                                                                                        role="presentation"
                                                                                                        width="100%"
                                                                                                        class="r12-o"
                                                                                                        style="
                                                                                                          table-layout: fixed;
                                                                                                          width: 100%;
                                                                                                          border-collapse: collapse;
                                                                                                          text-align: center;
                                                                                                        margin: 0;
                                                                                                        font-family: arial,
                                                                                                        helvetica, sans-serif;    
                                                                                                        "
                                                                                                      >
                                                                                                        <thead>
                                                                                                          <tr>
                                                                                                            <th
                                                                                                              style="
                                                                                                                text-align: center;
                                                                                                              "
                                                                                                            >
                                                                                                              Venue Name
                                                                                                            </th>
                                                                                                            <th
                                                                                                              style="
                                                                                                                text-align: center;
                                                                                                              "
                                                                                                            >
                                                                                                              Total infrastructure to be updated
                                                                                                            </th>
                                                                                                            <th
                                                                                                              style="
                                                                                                                text-align: center;
                                                                                                              "
                                                                                                            >
                                                                                                              Date of Schedule
                                                                                                            </th>
                                                                                                          </tr>
                                                                                                        </thead>
                                                                                                        <tbody>
                                                                                                        <tr> 
                                                                                                            ${tr}
                                                                                                        </tbody>
                                                                                                      </table>
    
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
                                                                                              <tr>
                                                                                              <td 
                                                                                                  style="padding-top: 10px; height: 1px;">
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
                                                                                            
                                                                                            <td align="center">
                                                                                                <div>
                                                                                                    <!--[if mso]>
                                                                                                        <v:roundrect xmlns:v="urn:schemas-microsoft-com:vml" xmlns:w="urn:schemas-microsoft-com:office:word" href="${scheduleURL}" target="__blank" style="height:36px; v-text-anchor:middle; width:300px; line-height:1.5; cursor: pointer; margin: 0; padding-left: 4px; padding-right: 4px; padding-top: 7px; padding-bottom: 7px; font-weight: 400;" arcsize="50%" strokecolor="#EB7035" fillcolor="#000000">
                                                                                                          <w:anchorlock/>
                                                                                                            <center style="color:#ffffff; font-family:arial,helvetica,sans-serif; font-size:16px;">&nbsp;&nbsp;&nbsp;&nbsp;    Manage Firmware Update &nbsp;&nbsp;&nbsp;&nbsp;</center>
                                                                                                        </v:roundrect>
                                                                                                    <![endif]-->
                                                                                                    <a href="${scheduleURL}" target="__blank"  style="background: #000000; border-radius:50px; color:#ffffff; display:inline-block; font-family:arial,helvetica,sans-serif; font-size:16px; line-height:1.5; text-align:center; text-decoration:none; width:250px; -webkit-text-size-adjust:none; mso-hide:all; cursor: pointer; margin: 0; padding-left: 4px; padding-right: 4px; padding-top: 7px; padding-bottom: 7px; font-weight: 400;">&nbsp;&nbsp;&nbsp;&nbsp;    Manage Firmware Update &nbsp;&nbsp;&nbsp;&nbsp;</a>
                                                                                                </div>
                                                                                            </td>
                                                                                                 
                                                                                          </tr>
                                                                      
                                                                                          <tr>
                                                                                              <td 
                                                                                                  style="padding-top: 10px; height: 1px;">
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
                                                                                                    <td class="r19-i nl2go-default-textstyle"
                                                                                                        
                                                                                                        style="color: #3b3f44; font-family: arial,
                                                                                                        helvetica, sans-serif; font-size: 16px; font-weight: 300; line-height: 1.5; padding-left: 0px; padding-right: 0px; padding-top: 20px; text-align: left;"
                                                                                                        align="left"
                                                                                                        >
                                                                                                        <h4 style="text-align: left">
                                                                                                        Impact:</h4> 
                                                                                                        <p>
                                                                                                            As the update is applied to your infrastructure, a reboot is performed
                                                                                                            resulting in an operational impact of 5 minutes.   
                                                                                                        </p>

                                                                                                        <h4 style="text-align: left; border-top: 20px solid #ffffff">
                                                                                                        Release Notes:</h4>
                                                                                                       
                                                                                                        ${releaseNotes} 
    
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