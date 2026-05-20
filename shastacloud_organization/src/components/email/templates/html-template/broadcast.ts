import { getBroadcastImgSample } from "./broadcast-mini-sample"
import { styleTemplate } from "./style"

// export function generateBroadcastEmailTemplate1(data: any){
//     const userName:string = Util.titleCaseString(data.userName || '')
//     const timeline:{date:string, startTime: string, endTime: string,timeZone: string} = data.timeline || {}
    
//     const stylewithHeader = styleTemplate()

//     return `<!DOCTYPE html PUBLIC "-//W3C//DTD XHTML 1.0 Strict//EN" "http://www.w3.org/TR/xhtml1/DTD/xhtml1-strict.dtd">
//     <html xmlns="http://www.w3.org/1999/xhtml" xmlns:v="urn:schemas-microsoft-com:vml"
//         xmlns:o="urn:schemas-microsoft-com:office:office">
    
//     ${stylewithHeader}
//     <body bgcolor="#ffffff" text="#3b3f44" link="#4D65A4" yahoo="fix" style="background-color: #ffffff;">
//         <table cellspacing="0" cellpadding="0" border="0" role="presentation" class="nl2go-body-table" width="100%"
//             style="background-color: #ffffff; width: 100%;">
    
//             <tr>
//                 <td align="center" class="r3-c">
//                     <table cellspacing="0" cellpadding="0" border="0" role="presentation" width="600" class="r4-o"
//                         style="table-layout: fixed; width: 600px;">
//                         <tr>
//                             <td valign="top" class="r11-i" style="background-color: #ffffff;">
//                                 <table width="100%" cellspacing="0" cellpadding="0" border="0" role="presentation">
                                    
    
//                                     <tr>
//                                         <td class="r12-c" align="center">
//                                             <table cellspacing="0" cellpadding="0" border="0" role="presentation"
//                                                 width="100%" class="r9-o" style="table-layout: fixed; width: 100%;"><!-- -->
//                                                 <tr>
//                                                     <td class="r17-i"
//                                                         style="background-color: #ffffff; padding-bottom: 55px; padding-left: 20px; padding-right: 20px; padding-top: 50px; text-align: left;">
//                                                         <table width="100%" cellspacing="0" cellpadding="0" border="0"
//                                                             role="presentation">
//                                                             <tr>
//                                                                 <th width="100%" valign="top" class="r6-c"
//                                                                     style="font-weight: normal;">
//                                                                     <table cellspacing="0" cellpadding="0" border="0"
//                                                                         role="presentation" width="100%" class="r1-o"
//                                                                         style="table-layout: fixed; width: 100%;"><!-- -->
//                                                                         <tr>
//                                                                             <td valign="top" class="r7-i">
//                                                                                 <table width="100%" cellspacing="0"
//                                                                                     cellpadding="0" border="0"
//                                                                                     role="presentation">
                                                                                    
//                                                                                 <tr>
//                                                                                     <td class="r12-c" align="center">
//                                                                                         <table cellspacing="0"
//                                                                                             cellpadding="0" border="0"
//                                                                                             role="presentation"
//                                                                                             width="100%" class="r9-o"
//                                                                                             style="table-layout: fixed; width: 100%; margin: 0;
//                                                                                             font-family: arial,
//                                                                                             helvetica, sans-serif;  
//                                                                                             text-align: left;">
//                                                                                             <tr>
//                                                                                                 <td class=""
//                                                                                                     style="font-size: 0px; line-height: 0px; padding-bottom: 25px;">
//                                                                                                     <img
//                                                                                                         src="https://${process.env.PUBLIC_BUCKET}.s3.${process.env.REGION}.amazonaws.com/email-templates/R2.5.1-Staging.png"
//                                                                                                         border="0"
//                                                                                                         class=""
//                                                                                                         style="
//                                                                                                         display: block;
//                                                                                                         width: 100%;
//                                                                                                         width: 100% !important;  
//                                                                                                         "
//                                                                                                     />
//                                                                                                 </td>
//                                                                                             </tr>
//                                                                                         </table>
//                                                                                     </td>
//                                                                                 </tr>
//                                                                                     <tr>
//                                                                                         <td class="r12-c" align="center">
//                                                                                             <table cellspacing="0"
//                                                                                                 cellpadding="0" border="0"
//                                                                                                 role="presentation"
//                                                                                                 width="100%" class="r9-o"
//                                                                                                 style="table-layout: fixed; width: 100%; margin: 0;
//                                                                                                 font-family: arial,
//                                                                                                 helvetica, sans-serif;  
//                                                                                                 text-align: left;">
//                                                                                                 <tr>
//                                                                                                     <td class="r19-i nl2go-default-textstyle"
//                                                                                                         align="center"
//                                                                                                         style="color: #3b3f44;  font-family: arial,
//                                                                                                         helvetica, sans-serif; font-size: 16px; font-weight: 300; line-height: 1.5; padding-left: 0px; padding-right: 0px; padding-top: 25px; text-align: left;">
                                                                                                        
                                                                                                        
//                                                                                                       <h4 class="default-heading4"
//                                                                                                             style="
//                                                                                                                     margin: 0;
//                                                                                                                     color: #1f2d3d;
//                                                                                                                     font-family: arial,
//                                                                                                                     helvetica, sans-serif;
//                                                                                                                     font-size: 18px;
//                                                                                                                     text-align: left;
//                                                                                                                 ">
//                                                                                                             ${userName},
//                                                                                                         </h4>
                                                                                                        
//                                                                                                       <br/>
//                                                                                                       <p style="text-align: left;">
//                                                                                                       We will be updating the Shasta Staging cloud to Release 2.5.1 on <strong>${timeline.date}</strong> between <strong>${timeline.startTime}</strong> and <strong>${timeline.endTime}</strong> <strong>${timeline.timeZone}</strong>.
//                                                                                                        </p>
//                                                                                                        <br/>
//                                                                                                        <h3 style="text-align: left;">Release highlights </h3>
                                                                                                       
// <ul style="text-align: left;" align="left">
//     <li>Switching
//     <li>Switching
//         <ul style="text-align: left;" align="left">
//             <li>
//             Per port statistics and port friendly name
//             </li>
//             <li>
//             Ability to override Switch profile VLAN settings directly on switch port
//             </li>
//             <li>
//             Switch profile - added LLDP-MED configuration (requires new SW firmware)
//             </li>
//         </ul>
//   </li>
//   <li>Wi-Fi - advance settings (PMF, ATF, re-key interval, client timeout)
    
//   </li>
//   <li>New Hardware:  support for EAP-111 WiFi6 2x2, MediaTek based (requires new AP firmware)
    
//   </li>
//   <li> NMS Integration: MQTT streaming of switch port and Access Point port statistics
//   </li>
//   <li>Mobile App (iOS) - create a simple passphrase network directly from the mobile app
//   </li>
//   <li>Web UI - bulk move infrastructure between organizations</li>
//   <li>Platform - Introduced PATCH API support </li>
// </ul>  

//                                                                                                        <br/>
                                                                                                        
                                                                                                        

//                                                                                                         <p style="text-align: left;">
//                                                                                                         Please reach out to <a  style="
//                                                                                                         cursor: pointer;
//                                                                                                         display: inline;
//                                                                                                         color: #b2b2b2;
//                                                                                                         text-decoration: underline;
//                                                                                                         " href="mailto:support@shasta.cloud">support@shasta.cloud</a> if you have any questions.
//                                                                                                       </p>
//                                                                                                       <br/>
//                                                                                                       <p style="text-align: left;">
//                                                                                                             Thanks,
//                                                                                                         </p>
//                                                                                                         <p style="text-align: left;">
//                                                                                                             Team Shasta
//                                                                                                         </p>
                                                                                                        

//                                                                                                     </td>
//                                                                                                 </tr>
                                                                                                
                                                                                             
                                                                                                
//                                                                                             </table>
//                                                                                         </td>
//                                                                                     </tr>
//                                                                                 </table>
//                                                                             </td>
//                                                                         </tr>
//                                                                     </table>
//                                                                 </th>
//                                                             </tr>
//                                                         </table>
//                                                     </td>
//                                                 </tr>
//                                             </table>
//                                         </td>
//                                     </tr>
    
                                    
                                        
//                                     </tr>
    
//                                 </table>
//                             </td>
//                         </tr>
//                     </table>
//                 </td>
//             </tr>
//         </table>
//     </body>
    
//     </html>`
// }
export function generateShastaBroadcastEmailTemplate(data: any){
    const userName:string = Util.titleCaseString(data.userName || '')
    
    const stylewithHeader = styleTemplate()
    const imgContent = getBroadcastImgSample(data?.img);
    return `<!DOCTYPE html PUBLIC "-//W3C//DTD XHTML 1.0 Strict//EN" "http://www.w3.org/TR/xhtml1/DTD/xhtml1-strict.dtd">
    <html xmlns="http://www.w3.org/1999/xhtml" xmlns:v="urn:schemas-microsoft-com:vml"
        xmlns:o="urn:schemas-microsoft-com:office:office">
    
    ${stylewithHeader}
    <body bgcolor="#ffffff" text="#3b3f44" link="#4D65A4" yahoo="fix" style="background-color: #ffffff;">
        <table cellspacing="0" cellpadding="0" border="0" role="presentation" class="nl2go-body-table" width="100%"
            style="background-color: #ffffff; width: 100%;">
    
            <tr>
                <td align="center" class="r3-c">
                    <table cellspacing="0" cellpadding="0" border="0" role="presentation" width="600" class="r4-o"
                        style="table-layout: fixed; width: 600px;">
                        <tr>
                            <td valign="top" class="r11-i" style="background-color: #ffffff;">
                                <table width="100%" cellspacing="0" cellpadding="0" border="0" role="presentation">
                                    
    
                                    <tr>
                                        <td class="r12-c" align="center">
                                            <table cellspacing="0" cellpadding="0" border="0" role="presentation"
                                                width="100%" class="r9-o" style="table-layout: fixed; width: 100%;"><!-- -->
                                                <tr>
                                                    <td class="r17-i"
                                                        style="background-color: #ffffff; padding-bottom: 55px; padding-left: 20px; padding-right: 20px; padding-top: 50px; text-align: left;">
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
                                                                                    
                                                                                ${imgContent}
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
                                                                                                        style="color: #3b3f44;  font-family: arial,
                                                                                                        helvetica, sans-serif; font-size: 16px; font-weight: 300; line-height: 1.5; padding-left: 0px; padding-right: 0px; padding-top: 25px; text-align: left;">
                                                                                                        
                                                                                                        
                                                                                                      <h4 class="default-heading4"
                                                                                                            style="
                                                                                                                    margin: 0;
                                                                                                                    color: #1f2d3d;
                                                                                                                    font-family: arial,
                                                                                                                    helvetica, sans-serif;
                                                                                                                    font-size: 18px;
                                                                                                                    text-align: left;
                                                                                                                ">
                                                                                                            ${userName},
                                                                                                        </h4>
                                                                                                        
                                                                                                      <br/>
                                                                                                      ${data?.htmlContent}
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
    
                                    
                                        
                                    </tr>
    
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

export function generateMspBroadcastEmailTemplate(data: any){
    const userName:string = Util.titleCaseString(data.userName || '')
    
    const stylewithHeader = styleTemplate()
    const imgContent = getBroadcastImgSample(data?.img);
    return `<!DOCTYPE html PUBLIC "-//W3C//DTD XHTML 1.0 Strict//EN" "http://www.w3.org/TR/xhtml1/DTD/xhtml1-strict.dtd">
    <html xmlns="http://www.w3.org/1999/xhtml" xmlns:v="urn:schemas-microsoft-com:vml"
        xmlns:o="urn:schemas-microsoft-com:office:office">
    
    ${stylewithHeader}
    <body bgcolor="#ffffff" text="#3b3f44" link="#4D65A4" yahoo="fix" style="background-color: #ffffff;">
        <table cellspacing="0" cellpadding="0" border="0" role="presentation" class="nl2go-body-table" width="100%"
            style="background-color: #ffffff; width: 100%;">
    
            <tr>
                <td align="center" class="r3-c">
                    <table cellspacing="0" cellpadding="0" border="0" role="presentation" width="600" class="r4-o"
                        style="table-layout: fixed; width: 600px;">
                        <tr>
                            <td valign="top" class="r11-i" style="background-color: #ffffff;">
                                <table width="100%" cellspacing="0" cellpadding="0" border="0" role="presentation">
                                    
    
                                    <tr>
                                        <td class="r12-c" align="center">
                                            <table cellspacing="0" cellpadding="0" border="0" role="presentation"
                                                width="100%" class="r9-o" style="table-layout: fixed; width: 100%;"><!-- -->
                                                <tr>
                                                    <td class="r17-i"
                                                        style="background-color: #ffffff; padding-bottom: 55px; padding-left: 20px; padding-right: 20px; padding-top: 50px; text-align: left;">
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
                                                                                    
                                                                                ${imgContent}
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
                                                                                                        style="color: #3b3f44;  font-family: arial,
                                                                                                        helvetica, sans-serif; font-size: 16px; font-weight: 300; line-height: 1.5; padding-left: 0px; padding-right: 0px; padding-top: 25px; text-align: left;">
                                                                                                        
                                                                                                        
                                                                                                      <h4 class="default-heading4"
                                                                                                            style="
                                                                                                                    margin: 0;
                                                                                                                    color: #1f2d3d;
                                                                                                                    font-family: arial,
                                                                                                                    helvetica, sans-serif;
                                                                                                                    font-size: 18px;
                                                                                                                    text-align: left;
                                                                                                                ">
                                                                                                            ${userName},
                                                                                                        </h4>
                                                                                                        
                                                                                                      <br/>
                                                                                                      ${data?.htmlContent}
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
    
                                    
                                        
                                    </tr>
    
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
