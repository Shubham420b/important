/***
 * 
 * Email template
 * @file identity-invitation.ts
 * @description Email template for invitation for new identity
 * @author Ajay Kumawat
 * @since 24 Feb 2022
 */

import { dividerTemplate } from "./divider"
import { footerTemplate } from "./footer"
import { headerImageTemplate } from "./header-image"
import { styleTemplate } from "./style"

export function generateShastaNewUserEmailTemplate(data:any){
    const identityName:string = Util.titleCaseString(data.username || '')
    const orgName:string = Util.titleCaseString(data.org_name || '')
    const role:string = Util.titleCaseString(data.user_role || '')
    const email:string = data.email || ''
    const password:string = data.password || ''
    const loginURL:string = data.webHost || ''
    const unSubscribeURL:string = `${data.webHost}/unsubscribe?email=${encodeURIComponent(email)}&token=${data.token || ''}`
    
    // None user data
    const stylewithHeader = styleTemplate()
    const headerImage = headerImageTemplate({ logo: `${data.imageString}-banner.png`, headerText: 'Identity Invited'})
    const divider = dividerTemplate()
    const footer = footerTemplate({unSubscribeURL, showEnvironment: process.env.NODE_ENV !== 'prod', environment:process.env.NODE_ENV || ''})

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
                                                        style="background-color: #ffffff; padding-bottom: 10px; padding-left: 20px; padding-right: 20px; padding-top: 25px; text-align: left;">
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
                                                                                    <p style="text-align: left;">
                                                                                    You have been invited
                                                                                          to join the <span style="font-weight: bold;">${orgName}</span> organization and you are assigned the role of ${role}
                                                                                    </p>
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
    
                                    <tr>
                                        <td class="r12-c" align="center">
                                            <table cellspacing="0" cellpadding="0" border="0" role="presentation"
                                                width="100%" class="r9-o" style="table-layout: fixed; width: 100%;"><!-- -->
                                                <tr>
                                                    <td class="r17-i"
                                                        style="background-color: #ffffff; padding-bottom: 10px; padding-left: 20px; padding-right: 20px; padding-top: 7px; text-align: left;">
                                                        <table width="100%" cellspacing="0" cellpadding="0" border="0"
                                                            role="presentation">
                                                            <tr>
                                                            <td
                                                              class="r10-i nl2go-default-textstyle"
                                                              align="left"
                                                              style="
                                                                color: #000000;
                                                                font-family: arial,
                                                                helvetica, sans-serif;
                                                                font-size: 16px;
                                                                line-height: 1.5;
                                                              "
                                                            >
                                                              <span>Username:</span>
                                                              <span style="font-weight: bold;">${email}</span>
                                                            </td>
                                                          </tr>
                                                          <tr>
                                                            <td
                                                              class="r10-i nl2go-default-textstyle"
                                                              align="left"
                                                              style="
                                                                color: #000000;
                                                                font-family: arial,
                                                                helvetica, sans-serif;
                                                                font-size: 16px;
                                                                line-height: 1.5;
                                                              "
                                                            >
                                                              <span>Password:</span>
                                                              <span style="font-weight: bold;">
                                                                ${password}</span>
                                                            </td>
                                                          </tr>
                                                          
                                                            <tr>
                                                                <th width="100%" valign="top" class="r6-c"
                                                                    style="font-weight: normal;">
                                                                    <table cellspacing="0" cellpadding="0" border="0"
                                                                        role="presentation" width="100%" class="r1-o"
                                                                        style="table-layout: fixed; width: 100%;"><!-- -->
                                                                
                                                                        
                                                                    <tr>
                                                                      
                                                                    <td style = "padding-top: 20px;" align="center">
                                                                    <div>
                                                                     <!--[if mso]>
                                                                       <v:roundrect xmlns:v="urn:schemas-microsoft-com:vml" xmlns:w="urn:schemas-microsoft-com:office:word" href="${loginURL}" target="__blank" style="height:36px; v-text-anchor:middle; width:300px; line-height:1.5; cursor: pointer; margin: 0; padding-left: 4px; padding-right: 4px; padding-top: 7px; padding-bottom: 7px; font-weight: 400;" arcsize="50%" strokecolor="#EB7035" fillcolor="#000000">
                                                                         <w:anchorlock/>
                                                                           <center style="color:#ffffff; font-family:arial,helvetica,sans-serif; font-size:16px;">&nbsp;&nbsp;&nbsp;&nbsp;    Click here to Register &nbsp;&nbsp;&nbsp;&nbsp;</center>
                                                                       </v:roundrect>
                                                                     <![endif]-->
                                                                     <a href="${loginURL}" target="__blank"  style="background: #000000; border-radius:50px; color:#ffffff; display:inline-block; font-family:arial,helvetica,sans-serif; font-size:16px; line-height:1.5; text-align:center; text-decoration:none; width:250px; -webkit-text-size-adjust:none; mso-hide:all; cursor: pointer; margin: 0; padding-left: 4px; padding-right: 4px; padding-top: 7px; padding-bottom: 7px; font-weight: 400;">&nbsp;&nbsp;&nbsp;&nbsp;   Click here to Register &nbsp;&nbsp;&nbsp;&nbsp;</a>
                                                                    </div>
                                                                 </td>
                                                                          
                                                                    </tr>
                                                
                                                                    <tr>
                                                                        <td 
                                                                            style="padding-top: 15px; height: 1px;">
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
                                                                        <tr
                                                                        class="nl2go-responsive-hide"
                                                                      >
                                                                        <td
                                                                          height="15"
                                                                          style="
                                                                            font-size: 15px;
                                                                            line-height: 15px;
                                                                          "
                                                                        >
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

export function generateMspNewUserEmailTemplate(data:any){
  const identityName:string = Util.titleCaseString(data.username || '')
  const orgName:string = Util.titleCaseString(data.org_name || '')
  const role:string = Util.titleCaseString(data.user_role || '')
  const email:string = data.email || ''
  const password:string = data.password || ''
  const loginURL:string = data.webHost || ''
  const unSubscribeURL:string = `${data.webHost}/unsubscribe?email=${encodeURIComponent(email)}&token=${data.token || ''}`
  
  // None user data
  const stylewithHeader = styleTemplate()
  const headerImage = headerImageTemplate({ logo: `${data.imageString}-banner.png`, headerText: 'Identity Invited'})
  const divider = dividerTemplate()
  const footer = footerTemplate({unSubscribeURL, showEnvironment: process.env.NODE_ENV !== 'prod', environment:process.env.NODE_ENV || ''})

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
                                                      style="background-color: #ffffff; padding-bottom: 10px; padding-left: 20px; padding-right: 20px; padding-top: 25px; text-align: left;">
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
                                                                                  <p style="text-align: left;">
                                                                                  You have been invited
                                                                                        to join the <span style="font-weight: bold;">${orgName}</span> organization and you are assigned the role of ${role}
                                                                                  </p>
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
  
                                  <tr>
                                      <td class="r12-c" align="center">
                                          <table cellspacing="0" cellpadding="0" border="0" role="presentation"
                                              width="100%" class="r9-o" style="table-layout: fixed; width: 100%;"><!-- -->
                                              <tr>
                                                  <td class="r17-i"
                                                      style="background-color: #ffffff; padding-bottom: 10px; padding-left: 20px; padding-right: 20px; padding-top: 7px; text-align: left;">
                                                      <table width="100%" cellspacing="0" cellpadding="0" border="0"
                                                          role="presentation">
                                                          <tr>
                                                          <td
                                                            class="r10-i nl2go-default-textstyle"
                                                            align="left"
                                                            style="
                                                              color: #000000;
                                                              font-family: arial,
                                                              helvetica, sans-serif;
                                                              font-size: 16px;
                                                              line-height: 1.5;
                                                            "
                                                          >
                                                            <span>Username:</span>
                                                            <span style="font-weight: bold;">${email}</span>
                                                          </td>
                                                        </tr>
                                                        <tr>
                                                          <td
                                                            class="r10-i nl2go-default-textstyle"
                                                            align="left"
                                                            style="
                                                              color: #000000;
                                                              font-family: arial,
                                                              helvetica, sans-serif;
                                                              font-size: 16px;
                                                              line-height: 1.5;
                                                            "
                                                          >
                                                            <span>Password:</span>
                                                            <span style="font-weight: bold;">
                                                              ${password}</span>
                                                          </td>
                                                        </tr>
                                                        
                                                          <tr>
                                                              <th width="100%" valign="top" class="r6-c"
                                                                  style="font-weight: normal;">
                                                                  <table cellspacing="0" cellpadding="0" border="0"
                                                                      role="presentation" width="100%" class="r1-o"
                                                                      style="table-layout: fixed; width: 100%;"><!-- -->
                                                              
                                                                      
                                                                  <tr>
                                                                    
                                                                  <td style = "padding-top: 20px;" align="center">
                                                                  <div>
                                                                   <!--[if mso]>
                                                                     <v:roundrect xmlns:v="urn:schemas-microsoft-com:vml" xmlns:w="urn:schemas-microsoft-com:office:word" href="${loginURL}" target="__blank" style="height:36px; v-text-anchor:middle; width:300px; line-height:1.5; cursor: pointer; margin: 0; padding-left: 4px; padding-right: 4px; padding-top: 7px; padding-bottom: 7px; font-weight: 400;" arcsize="50%" strokecolor="#EB7035" fillcolor="#000000">
                                                                       <w:anchorlock/>
                                                                         <center style="color:#ffffff; font-family:arial,helvetica,sans-serif; font-size:16px;">&nbsp;&nbsp;&nbsp;&nbsp;    Click here to Register &nbsp;&nbsp;&nbsp;&nbsp;</center>
                                                                     </v:roundrect>
                                                                   <![endif]-->
                                                                   <a href="${loginURL}" target="__blank"  style="background: #000000; border-radius:50px; color:#ffffff; display:inline-block; font-family:arial,helvetica,sans-serif; font-size:16px; line-height:1.5; text-align:center; text-decoration:none; width:250px; -webkit-text-size-adjust:none; mso-hide:all; cursor: pointer; margin: 0; padding-left: 4px; padding-right: 4px; padding-top: 7px; padding-bottom: 7px; font-weight: 400;">&nbsp;&nbsp;&nbsp;&nbsp;   Click here to Register &nbsp;&nbsp;&nbsp;&nbsp;</a>
                                                                  </div>
                                                               </td>
                                                                        
                                                                  </tr>
                                              
                                                                  <tr>
                                                                      <td 
                                                                          style="padding-top: 15px; height: 1px;">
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
                                                                      <tr
                                                                      class="nl2go-responsive-hide"
                                                                    >
                                                                      <td
                                                                        height="15"
                                                                        style="
                                                                          font-size: 15px;
                                                                          line-height: 15px;
                                                                        "
                                                                      >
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