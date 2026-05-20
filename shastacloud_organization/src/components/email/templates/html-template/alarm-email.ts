import { humanReadableTimeDiff } from "../../utils"
import { dividerTemplate } from "./divider"
import { footerTemplate } from "./footer"
import { headerImageTemplate } from "./header-image"
import { styleTemplate } from "./style"

/***
 * 
 * Email template
 * @file alarm-email.ts
 * @description Email template for ap alarm
 * @author Sneha A
 * @since 24 Feb 2022
 */
export function generateShastaAlarmTemplate(data: any){
    let identityName: string = Util.titleCaseString(data?.user || '')
    identityName = identityName ? identityName+',' : '';
    const email: string = data.email || ''
    const orgId: number = data.orgId || 0
    const venueId: number = data.venueId || 0
    const venueName: string = data.venueName || ''
    const {status, description, timeColumn,
        borderColor,strokeColor, fillcolor} = data.status == 'Online' ? 
        {
        description: `The following infrastructure${data?.infras?.length > 1 ? ' are':' is'} back online.`,
        status: data.status,
        timeColumn: 'Connected',
        borderColor: '#2AAA8A',
        strokeColor: '#2fb64f',
        fillcolor: '#E5F5EF',
    } :{
        description: `${data.commonText} Cloud has lost connection to the following infrastructure. This could indicate a device issue or loss of connectivity between the device and the Cloud.`,
        status: data.status,
        timeColumn: 'Last Seen',
        borderColor: '#ea5455',
        strokeColor: '#e43b21',
        fillcolor: '#FFE5E5',
    }
    const unSubscribeURL: string = `${data.webHost}/unsubscribe?email=${encodeURIComponent(email)}&token=${data.token || ''}`

    let infras = data.infras;
    
    const infraArr = new Uint32Array(data.infras.length);
    const tableRows = new Array<string>(data.infras.length);

    infras.forEach((infra: any, index: number) => {
        infraArr[index] = infra.infraItemId;
        var serial = infra.macAddress;
        var substr = serial.substr(serial.length - 4);
        //serial = serial.replace(substr, '<strong>' + substr + '</strong>');
        serial = `<div> <span>${serial.substr(0,serial.length - 4)}</span><span style="font-weight:700;">${substr}</span> </div>`;
        var venueType = 'site';
        if(data.venueType == 2) { venueType = 'building'}
        else if(data.venueType == 3) { venueType = 'floor'}
        else if(data.venueType == 4) { venueType = 'unit'}
        
        var infraType = 'accesspoint';
        if(infra.infraCategory == 2) { infraType = 'switch'}
        
        var venueIcon = `<div style="vertical-align: middle; font-family:arial, helvetica, sans-serif;">
        <img width="11" height="11" style="display:inline-block; vertical-align: middle;" src="https://${process.env.PUBLIC_BUCKET}.s3.${process.env.REGION}.amazonaws.com/email-templates/${venueType}.png" alt=""><span style="line-height: 1.5;
        mso-line-height-rule: exactly;"> &nbsp;${venueName}</span></div>`
        
        var infraValue = `<div><a
        href="${data.webHost}/organization/${orgId}/infra/${infra.infraItemId}"
        target="_blank"
        class="align-left"
        style="text-align:left; text-decoration:none"
        >${infra.displayName}</a></div>
        <div style="font-family:arial, helvetica, sans-serif; font-size: 11px;">
        <img width="11" height="11" style="vertical-align: middle; display:inline-block;"
        src="https://${process.env.PUBLIC_BUCKET}.s3.${process.env.REGION}.amazonaws.com/email-templates/${infraType}.png" alt=""><span style="line-height: 1.5;
        mso-line-height-rule: exactly;"> &nbsp;${infra.type} &bull; ${infra.infraType}</span></div>`
        
        let eachRow =
            `<tr> 
            <td>
            <div>
            <!--[if mso]>
              <v:roundrect xmlns:v="urn:schemas-microsoft-com:vml" xmlns:w="urn:schemas-microsoft-com:office:word" style="height:25px; v-text-anchor:middle; width:80px; margin: 4px 2px; border-radius: 5px; border-style: solid; border-color: ${borderColor}; pointer-events: none; cursor: not-allowed;" arcsize="10%" stroke="${strokeColor}" fillcolor="${fillcolor}">
                <w:anchorlock/>
                <center style="color:black; font-family:arial, helvetica, sans-serif; font-size:11px;">
                  ${status}
                </center>
              </v:roundrect>
              <![endif]-->
              <![if !mso]>
              <p class = "pill" style = "background-color: ${fillcolor};
            border-style: solid;
            border-width: 1.5px;
            border-color: ${borderColor};
            color: black;
            text-decoration: none;
            width: 50px;
            margin: auto;
            border-radius: 5px;
            text-align: center">${status}</p>
              <![endif]>
            </div>
            </td>
            <td>${humanReadableTimeDiff(infra.lastStatusAt)}</td>
            <td style = "padding: 10px;
            text-align: left;">${infraValue}</td>
            <td>${serial}</td>
            <td style="vertical-align: middle">${venueIcon}</td>
        </tr>`
        tableRows[index] = eachRow
    }
    );

    const infraURL: string = `${data.webHost}/organization/${orgId}/infra?quickFilter=All&search=venues:${venueId}infras:${infraArr.join(',')}`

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
                    <table cellspacing="0" cellpadding="0" border="1" role="presentation" width="680" class="r4-o"
                        style="table-layout: fixed; width: 680px;">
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
                                                                                                        helvetica, sans-serif; font-size: 14px; font-weight: 300; line-height: 1.5; padding-left: 0px; padding-right: 0px; padding-top: 0px; text-align: left;">
                                                                                                        
                                                                                                      
                                                                                                        <br />

                                                                                                        <p style="
                                                                                                                    margin: 0 0 10 0;
                                                                                                                    color: #000000;
                                                                                                                    font-family: arial,
                                                                                                                    helvetica, sans-serif;
                                                                                                                    text-align: left;
                                                                                                                    padding-bottom: 7px;
                                                                                                                ">
                                                                                                                ${identityName}
                                                                                                        </p>

                                                                                                        <p style="text-align: left; margin-bottom: 15; padding-bottom: 10px;">
                                                                                                        ${description}
                                                                                                        <br />
                                                                                                       
                                                                                                        <div style = "border-radius: 5px; overflow: hidden;">
                                                                                                        <table
                                                                                                        cellspacing="2"
                                                                                                        text-align="center"
                                                                                                        cellpadding="4px"
                                                                                                        border="2"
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
                                                                                                        border-radius: 20px;
                                                                                                        border-color: #E5E4E2;
                                                                                                        "
                                                                                                      >
                                                                                                        <thead>
                                                                                                          <tr>
                                                                                                            <th bgcolor = "#E5E4E2" width = 21%
                                                                                                              style="
                                                                                                                text-align: center; font-size: 13.28px;
                                                                                                              "
                                                                                                            ><h5 style = "font-size: 11px;margin:0; font-weight: 700;">
                                                                                                               Status
                                                                                                            </h5></th>
                                                                                                            <th bgcolor = "#E5E4E2" width = 18%
                                                                                                              style="
                                                                                                                text-align: center; font-size: 13.28px;
                                                                                                              "
                                                                                                            ><h5 style = "font-size: 11px;margin:0; font-weight: 700;">
                                                                                                               ${timeColumn}
                                                                                                            </h5></th>
                                                                                                            <th bgcolor = "#E5E4E2" width = 23%
                                                                                                              style="
                                                                                                                text-align: center; font-size: 13.28px;
                                                                                                              "
                                                                                                            ><h5 style = "font-size: 11px;margin:0; font-weight: 700;">
                                                                                                              AP Name
                                                                                                            </h5></th>
                                                                                                            <th bgcolor = "#E5E4E2" width = 18%
                                                                                                              style="
                                                                                                                text-align: center; font-size: 13.28px;
                                                                                                              "
                                                                                                            ><h5 style = "font-size: 11px; margin:0; font-weight: 700;">
                                                                                                              Mac Address
                                                                                                            </h5></th>
                                                                                                            <th bgcolor = "#E5E4E2" width = 20%
                                                                                                              style="
                                                                                                                text-align: center; font-size: 13.28px;
                                                                                                              "
                                                                                                            ><h5 style = "font-size: 11px; margin:0; font-weight: 700;">
                                                                                                              Venue
                                                                                                            </h5></th>
                                                                                                          </tr>
                                                                                                        </thead>
                                                                                                        <tbody style = "font-size: 11px;">
                                                                                                            ${tableRows.join('')}
                                                                                                        </tbody>
                                                                                                      </table>
                                                                                                      </div>
                                                                                                    </td>
                                                                                                    
                                                                                                </tr>
                                                                                                <tr
                                                                                                class="nl2go-responsive-hide"
                                                                                              >
                                                                                              <td
                                                                                              height="10"
                                                                                              style="
                                                                                                font-size: 15px;
                                                                                                line-height: 10px;
                                                                                              "
                                                                                            >
                                                                                              
                                                                                            </td>
                                                                                          </tr>
                                                                                          <tr>
                                                                                          <td 
                                                                                              style="padding-top: 0px; height: 0px;">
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
                                                                                        
                                                                                        <td>
                                                                                            <div>
                                                                                            <p style="
                                                                                            margin: 0;
                                                                                            color: #000000;
                                                                                            font-family: arial,
                                                                                            helvetica, sans-serif;
                                                                                            text-align: left;
                                                                                            font-size: 13px;
                                                                                        "><a
                                                                                        href="${infraURL}"
                                                                                        target="_blank"
                                                                                        class="align-left"
                                                                                        style="text-align:left; text-decoration:none; font-size: 13px;"
                                                                                        >
                                                                                        Click to view the infrastructure on ${data.commonText} Cloud</a>
                                                                                </p>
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

export function generateMspAlarmTemplate(data: any){
  let identityName: string = Util.titleCaseString(data?.user || '')
  identityName = identityName ? identityName+',' : '';
  const email: string = data.email || ''
  const orgId: number = data.orgId || 0
  const venueId: number = data.venueId || 0
  const venueName: string = data.venueName || ''
  const {status, description, timeColumn,
      borderColor,strokeColor, fillcolor} = data.status == 'Online' ? 
      {
      description: `The following infrastructure${data?.infras?.length > 1 ? ' are':' is'} back online.`,
      status: data.status,
      timeColumn: 'Connected',
      borderColor: '#2AAA8A',
      strokeColor: '#2fb64f',
      fillcolor: '#E5F5EF',
  } :{
      description: `${data.commonText} Cloud has lost connection to the following infrastructure. This could indicate a device issue or loss of connectivity between the device and the Cloud.`,
      status: data.status,
      timeColumn: 'Last Seen',
      borderColor: '#ea5455',
      strokeColor: '#e43b21',
      fillcolor: '#FFE5E5',
  }
  const unSubscribeURL: string = `${data.webHost}/unsubscribe?email=${encodeURIComponent(email)}&token=${data.token || ''}`

  let infras = data.infras;
  
  const infraArr = new Uint32Array(data.infras.length);
  const tableRows = new Array<string>(data.infras.length);

  infras.forEach((infra: any, index: number) => {
      infraArr[index] = infra.infraItemId;
      var serial = infra.macAddress;
      var substr = serial.substr(serial.length - 4);
      //serial = serial.replace(substr, '<strong>' + substr + '</strong>');
      serial = `<div> <span>${serial.substr(0,serial.length - 4)}</span><span style="font-weight:700;">${substr}</span> </div>`;
      var venueType = 'site';
      if(data.venueType == 2) { venueType = 'building'}
      else if(data.venueType == 3) { venueType = 'floor'}
      else if(data.venueType == 4) { venueType = 'unit'}
      
      var infraType = 'accesspoint';
      if(infra.infraCategory == 2) { infraType = 'switch'}
      
      var venueIcon = `<div style="vertical-align: middle; font-family:arial, helvetica, sans-serif;">
      <img width="11" height="11" style="display:inline-block; vertical-align: middle;" src="https://${process.env.PUBLIC_BUCKET}.s3.${process.env.REGION}.amazonaws.com/email-templates/${venueType}.png" alt=""><span style="line-height: 1.5;
      mso-line-height-rule: exactly;"> &nbsp;${venueName}</span></div>`
      
      var infraValue = `<div><a
      href="${data.webHost}/organization/${orgId}/infra/${infra.infraItemId}"
      target="_blank"
      class="align-left"
      style="text-align:left; text-decoration:none"
      >${infra.displayName}</a></div>
      <div style="font-family:arial, helvetica, sans-serif; font-size: 11px;">
      <img width="11" height="11" style="vertical-align: middle; display:inline-block;"
      src="https://${process.env.PUBLIC_BUCKET}.s3.${process.env.REGION}.amazonaws.com/email-templates/${infraType}.png" alt=""><span style="line-height: 1.5;
      mso-line-height-rule: exactly;"> &nbsp;${infra.type} &bull; ${infra.infraType}</span></div>`
      
      let eachRow =
          `<tr> 
          <td>
          <div>
          <!--[if mso]>
            <v:roundrect xmlns:v="urn:schemas-microsoft-com:vml" xmlns:w="urn:schemas-microsoft-com:office:word" style="height:25px; v-text-anchor:middle; width:80px; margin: 4px 2px; border-radius: 5px; border-style: solid; border-color: ${borderColor}; pointer-events: none; cursor: not-allowed;" arcsize="10%" stroke="${strokeColor}" fillcolor="${fillcolor}">
              <w:anchorlock/>
              <center style="color:black; font-family:arial, helvetica, sans-serif; font-size:11px;">
                ${status}
              </center>
            </v:roundrect>
            <![endif]-->
            <![if !mso]>
            <p class = "pill" style = "background-color: ${fillcolor};
          border-style: solid;
          border-width: 1.5px;
          border-color: ${borderColor};
          color: black;
          text-decoration: none;
          width: 50px;
          margin: auto;
          border-radius: 5px;
          text-align: center">${status}</p>
            <![endif]>
          </div>
          </td>
          <td>${humanReadableTimeDiff(infra.lastStatusAt)}</td>
          <td style = "padding: 10px;
          text-align: left;">${infraValue}</td>
          <td>${serial}</td>
          <td style="vertical-align: middle">${venueIcon}</td>
      </tr>`
      tableRows[index] = eachRow
  }
  );

  const infraURL: string = `${data.webHost}/organization/${orgId}/infra?quickFilter=All&search=venues:${venueId}infras:${infraArr.join(',')}`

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
                  <table cellspacing="0" cellpadding="0" border="1" role="presentation" width="680" class="r4-o"
                      style="table-layout: fixed; width: 680px;">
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
                                                                                                      helvetica, sans-serif; font-size: 14px; font-weight: 300; line-height: 1.5; padding-left: 0px; padding-right: 0px; padding-top: 0px; text-align: left;">
                                                                                                      
                                                                                                    
                                                                                                      <br />

                                                                                                      <p style="
                                                                                                                  margin: 0 0 10 0;
                                                                                                                  color: #000000;
                                                                                                                  font-family: arial,
                                                                                                                  helvetica, sans-serif;
                                                                                                                  text-align: left;
                                                                                                                  padding-bottom: 7px;
                                                                                                              ">
                                                                                                              ${identityName}
                                                                                                      </p>

                                                                                                      <p style="text-align: left; margin-bottom: 15; padding-bottom: 10px;">
                                                                                                      ${description}
                                                                                                      <br />
                                                                                                     
                                                                                                      <div style = "border-radius: 5px; overflow: hidden;">
                                                                                                      <table
                                                                                                      cellspacing="2"
                                                                                                      text-align="center"
                                                                                                      cellpadding="4px"
                                                                                                      border="2"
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
                                                                                                      border-radius: 20px;
                                                                                                      border-color: #E5E4E2;
                                                                                                      "
                                                                                                    >
                                                                                                      <thead>
                                                                                                        <tr>
                                                                                                          <th bgcolor = "#E5E4E2" width = 21%
                                                                                                            style="
                                                                                                              text-align: center; font-size: 13.28px;
                                                                                                            "
                                                                                                          ><h5 style = "font-size: 11px;margin:0; font-weight: 700;">
                                                                                                             Status
                                                                                                          </h5></th>
                                                                                                          <th bgcolor = "#E5E4E2" width = 18%
                                                                                                            style="
                                                                                                              text-align: center; font-size: 13.28px;
                                                                                                            "
                                                                                                          ><h5 style = "font-size: 11px;margin:0; font-weight: 700;">
                                                                                                             ${timeColumn}
                                                                                                          </h5></th>
                                                                                                          <th bgcolor = "#E5E4E2" width = 23%
                                                                                                            style="
                                                                                                              text-align: center; font-size: 13.28px;
                                                                                                            "
                                                                                                          ><h5 style = "font-size: 11px;margin:0; font-weight: 700;">
                                                                                                            AP Name
                                                                                                          </h5></th>
                                                                                                          <th bgcolor = "#E5E4E2" width = 18%
                                                                                                            style="
                                                                                                              text-align: center; font-size: 13.28px;
                                                                                                            "
                                                                                                          ><h5 style = "font-size: 11px; margin:0; font-weight: 700;">
                                                                                                            Mac Address
                                                                                                          </h5></th>
                                                                                                          <th bgcolor = "#E5E4E2" width = 20%
                                                                                                            style="
                                                                                                              text-align: center; font-size: 13.28px;
                                                                                                            "
                                                                                                          ><h5 style = "font-size: 11px; margin:0; font-weight: 700;">
                                                                                                            Venue
                                                                                                          </h5></th>
                                                                                                        </tr>
                                                                                                      </thead>
                                                                                                      <tbody style = "font-size: 11px;">
                                                                                                          ${tableRows.join('')}
                                                                                                      </tbody>
                                                                                                    </table>
                                                                                                    </div>
                                                                                                  </td>
                                                                                                  
                                                                                              </tr>
                                                                                              <tr
                                                                                              class="nl2go-responsive-hide"
                                                                                            >
                                                                                            <td
                                                                                            height="10"
                                                                                            style="
                                                                                              font-size: 15px;
                                                                                              line-height: 10px;
                                                                                            "
                                                                                          >
                                                                                            
                                                                                          </td>
                                                                                        </tr>
                                                                                        <tr>
                                                                                        <td 
                                                                                            style="padding-top: 0px; height: 0px;">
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
                                                                                      
                                                                                      <td>
                                                                                          <div>
                                                                                          <p style="
                                                                                          margin: 0;
                                                                                          color: #000000;
                                                                                          font-family: arial,
                                                                                          helvetica, sans-serif;
                                                                                          text-align: left;
                                                                                          font-size: 13px;
                                                                                      "><a
                                                                                      href="${infraURL}"
                                                                                      target="_blank"
                                                                                      class="align-left"
                                                                                      style="text-align:left; text-decoration:none; font-size: 13px;"
                                                                                      >
                                                                                      Click to view the infrastructure on ${data.commonText} Cloud</a>
                                                                              </p>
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
